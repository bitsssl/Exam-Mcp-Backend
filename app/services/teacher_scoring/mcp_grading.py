"""教师评分工作台 MCP 评分执行（拆分自 app/api/teacher_scoring.py，纯搬运）。

包含：评分 prompt 注入、评分图片路径解析、多模态兼容补丁、
evaluate_paper 定位与调用、评分标准条目/版本元数据加载、
评分载荷响应组装。
"""
import importlib.util
import inspect
import json
import os
import re
import shutil
from pathlib import Path
from uuid import uuid4

from sqlalchemy import select

from app.core.config import settings
from app.models.exam.biz_models import BizExamGradingStandardItem, BizExamGradingStandard
from app.models.modules.mcp_modules import McpModule
from app.models.modules.mcp_services import McpService
from app.services.grading_context import create_legacy_answer_workspace
from app.services.mcp_service.service_manager import service_manager
from app.services.teacher_scoring.access import _record_access_condition
from app.services.teacher_scoring.common import (
    _ensure_list_payload,
    _parse_json_dict,
    _to_int_or_none,
)
from app.services.teacher_scoring.result_processing import (
    _clamp_score_result,
    _normalize_handoff_scoring_result,
    _normalize_result_question_no,
)
from app.services.teacher_scoring.standards_service import _load_standard_items
from app.utils.logging import mcp_logger


def _validate_service_configuration(module, service):
    """校验新版服务表声明的必填配置，不把密钥值写入错误信息。"""
    schema = _parse_json_dict(getattr(module, "config_schema", None))
    configured = _parse_json_dict(getattr(service, "config_params", None)) if service else {}
    missing = []
    # module:<id> 形式表示直接使用内置模块。此类模块可能通过运行环境
    # 提供密钥，不能因为没有 McpService 行就误判为缺少服务配置。
    if isinstance(schema, dict) and service is not None:
        for key, definition in schema.items():
            if isinstance(definition, dict) and definition.get("required"):
                if configured.get(key) in (None, ""):
                    missing.append(str(key))
    if missing:
        raise ValueError(f"评分服务缺少配置：{', '.join(missing)}")
    if isinstance(schema, dict):
        for key, definition in schema.items():
            if configured.get(key) in (None, "") and isinstance(definition, dict) and "default" in definition:
                configured[key] = definition.get("default")
    return configured


def _resolve_grading_service(db, service_uuid):
    service = None
    if service_uuid:
        service = db.execute(
            select(McpService).where(McpService.service_uuid == str(service_uuid))
        ).scalar_one_or_none()

    if not service:
        try:
            service_id = int(service_uuid)
        except (TypeError, ValueError):
            service_id = None
        if service_id:
            service = db.execute(
                select(McpService).where(McpService.id == service_id)
            ).scalar_one_or_none()

    if service:
        module = db.execute(
            select(McpModule).where(McpModule.id == service.module_id)
        ).scalar_one_or_none()
        return service, module

    if isinstance(service_uuid, str) and service_uuid.startswith("module:"):
        module_id = service_uuid.split(":", 1)[1]
    else:
        module_id = service_uuid

    try:
        module_id = int(module_id)
    except (TypeError, ValueError):
        return None, None

    module = db.execute(
        select(McpModule).where(McpModule.id == module_id)
    ).scalar_one_or_none()
    return None, module


def _append_major_question_return_rule(question_text, sub_questions):
    if not sub_questions:
        return question_text
    question_nos = [
        _normalize_result_question_no(item.get("question_no"))
        for item in sub_questions
        if isinstance(item, dict) and item.get("question_no")
    ]
    question_nos = [item for item in question_nos if item]
    if not question_nos:
        return question_text
    example_items = ", ".join(
        f'"{question_no}": {{"score": 分数, "comment": "评语"}}'
        for question_no in question_nos
    )
    return (
        f"{question_text}\n\n"
        "返回要求：本次提交的是同一道大题下的多道小题。"
        "请分别依据每道小题给出的参考答案、评分标准和满分评分，"
        "并按小题题号返回 JSON 对象，不要只返回大题总分。"
        f"\n返回格式示例：{{{example_items}}}"
    )
def _sanitize_prompt_text(value):
    return str(value or "").replace('"""', "'''").strip()


def _inject_max_score_prompt(code, question_text, answer_text, max_score, multi_service=False):
    if max_score is None:
        return code

    if multi_service:
        # 多服务分工评阅：评分标准文本（已包含在题目内容里）标注了
        # 各部分的满分，让模型只对自己负责的部分按标准中的满分评分。
        extra_prompt = (
            "\n本次评阅由多个评分服务分工完成，题目内容中附带的评分标准"
            "标注了各部分的满分。请只针对你负责的部分作答评分，"
            "严格按照评分标准中该部分的满分打分，total_score 不得超过该部分满分。"
            f"\n题目内容：{_sanitize_prompt_text(question_text)}"
            f"\n学生作答：{_sanitize_prompt_text(answer_text)}"
        )
    else:
        extra_prompt = (
            f"\n本次只评分当前题目，满分为 {max_score} 分。"
            f"\n题目内容：{_sanitize_prompt_text(question_text)}"
            f"\n学生作答：{_sanitize_prompt_text(answer_text)}"
            f"\n请严格按照当前题目满分评分，total_score 必须在 0 到 {max_score} 之间，不能超过满分。"
        )
    marker = "你是一个严谨的专业阅卷智能体。请对这张试卷图片进行自动评分。"
    if marker in code:
        return code.replace(marker, marker + extra_prompt, 1)
    return code


def _select_grading_base_folder(absolute_base_folder, student_answer_folder, student_no, image_name):
    """选择评分模块使用的 base_media_folder。

    优先考生答案目录：数字媒体等文件作答类题目的考生成果（.sesx/.prproj/.fla/.max/
    Unity 工程/站点文件夹/海报文件等）都落在答案目录中；媒体目录里只有题干截图，
    若作为扫描根，服务会把 png 当作答案文件误解析。

    仅当答案目录为空（如纯截图作答题）时才回退到媒体目录，供基于上传截图的评分服务使用。
    """
    media_posix = (
        absolute_base_folder.as_posix()
        if hasattr(absolute_base_folder, "as_posix")
        else str(absolute_base_folder or "")
    )
    if student_answer_folder:
        try:
            with os.scandir(student_answer_folder) as entries:
                if any(True for _ in entries):
                    # 评分模块统一按 {base}/{学号}/KS/... 或 {base}/{学号}_KS/... 定位，
                    # base 必须是包含学号目录的父目录（全班根），不能是考生自己的 KS，
                    # 否则会拼出 KS/{学号}/KS/... 而找不到任何作答文件。
                    answer_path = Path(student_answer_folder)
                    class_root = answer_path.parent.parent
                    if class_root.is_dir():
                        return class_root.as_posix()
                    return student_answer_folder
        except OSError:
            pass
    try:
        if image_name and _resolve_grading_image_path(student_no, image_name, media_posix):
            return media_posix
    except Exception:
        pass
    return media_posix


def _resolve_grading_image_path(student_no, media_path, base_media_folder):
    """Resolve the local image path used by a grading request."""
    if not media_path or not base_media_folder:
        return None

    image_name = Path(str(media_path)).name
    candidates = (
        Path(base_media_folder) / f"{student_no}_KS" / image_name,
        Path(base_media_folder) / student_no / "KS" / image_name,
        Path(base_media_folder) / student_no / image_name,
        Path(base_media_folder) / image_name,
    )
    for candidate in candidates:
        try:
            resolved = candidate.resolve()
        except OSError:
            continue
        if resolved.is_file():
            return resolved
    return None


def _rewrite_multimodal_content(content, local_image_path):
    """Convert unsupported image data URLs to a local image path.

    DashScope's multimodal SDK can upload a local path itself, while the
    LangChain adapter does not accept a data:image URL for this request.
    """
    if isinstance(content, list):
        return [
            _rewrite_multimodal_content(item, local_image_path)
            for item in content
        ]
    if not isinstance(content, dict):
        return content

    rewritten = dict(content)
    image_url = rewritten.get("image_url")
    if isinstance(image_url, dict):
        image_url_value = image_url.get("url")
        if isinstance(image_url_value, str) and image_url_value.startswith("data:image/"):
            return {
                "type": "image",
                "image": str(local_image_path),
            }
    elif isinstance(image_url, str) and image_url.startswith("data:image/"):
        return {
            "type": "image",
            "image": str(local_image_path),
        }

    image_value = rewritten.get("image")
    if isinstance(image_value, str) and image_value.startswith("data:image/"):
        rewritten["image"] = str(local_image_path)

    for key, value in tuple(rewritten.items()):
        if isinstance(value, (dict, list)):
            rewritten[key] = _rewrite_multimodal_content(
                value,
                local_image_path,
            )
    return rewritten


def _install_multimodal_image_compatibility(module_obj, local_image_path):
    """Patch one dynamically loaded MCP module's Tongyi class only."""
    original_chat_tongyi = getattr(module_obj, "ChatTongyi", None)
    if original_chat_tongyi is None or local_image_path is None:
        return

    class CompatibleChatTongyi(original_chat_tongyi):
        def invoke(self, input, config=None, *, stop=None, **kwargs):
            if isinstance(input, list):
                rewritten_messages = []
                for message in input:
                    if hasattr(message, "content"):
                        message.content = _rewrite_multimodal_content(
                            message.content,
                            local_image_path,
                        )
                    elif isinstance(message, dict):
                        message = dict(message)
                        message["content"] = _rewrite_multimodal_content(
                            message.get("content"),
                            local_image_path,
                        )
                    rewritten_messages.append(message)
                input = rewritten_messages
            elif hasattr(input, "content"):
                input.content = _rewrite_multimodal_content(
                    input.content,
                    local_image_path,
                )
            elif isinstance(input, dict):
                input = dict(input)
                input["content"] = _rewrite_multimodal_content(
                    input.get("content"),
                    local_image_path,
                )
            return super().invoke(
                input,
                config,
                stop=stop,
                **kwargs,
            )

    module_obj.ChatTongyi = CompatibleChatTongyi


def _execute_evaluate_paper(
    module,
    service,
    student_no,
    media_path,
    base_media_folder,
    question_text="",
    answer_text="",
    max_score=None,
    multi_service=False,
    answer_folder=None,
    answer_images=None,
    setup_sql=None,
    adaptation_rules=None,
    grading_context=None,
    mcp_params=None,
):
    if not module or not module.code:
        raise ValueError("所选MCP没有可执行代码")

    code = module.code
    config_params = _validate_service_configuration(module, service)
    if "${" in code and config_params:
        code = service_manager.replace_config_params(code, config_params)
    if re.search(r"(?<!\\)\$\{[A-Za-z_][A-Za-z0-9_]*\}", code):
        raise ValueError("评分服务配置未完整生效，请先补齐服务配置")
    # 模块内 ChatTongyi 等模型依赖 DASHSCOPE_API_KEY 环境变量，
    # 服务配置里 api/api_key/DASHSCOPE_API_KEY 任一字段都视为模型 key，
    # 且配置值优先于进程已有变量，避免其他服务遗留的失效 key 污染本次评阅
    configured_api_key = str(
        (config_params or {}).get("api")
        or (config_params or {}).get("api_key")
        or (config_params or {}).get("DASHSCOPE_API_KEY")
        or ""
    ).strip()
    grading_context = dict(grading_context or {})
    if module.id in {30, 32, 36, 37}:
        grading_context["handoff_module_id"] = module.id
        # 模块36 v2.0.30 起移除固定主题，评分完全依赖平台下发的题面与评分标准；
        # 不再设置 handoff_combined_creative（旧清空逻辑只适配 v2.0.29 及更早版本）。
        grading_context.pop("handoff_combined_creative", None)
    if configured_api_key:
        os.environ["DASHSCOPE_API_KEY"] = configured_api_key
    code = _inject_max_score_prompt(code, question_text, answer_text, max_score, multi_service=multi_service)

    temp_dir = Path(settings.MCP_BASE_DIR) / "data" / "script" / "teacher_scoring_mcp"
    temp_dir.mkdir(parents=True, exist_ok=True)
    module_name = f"teacher_scoring_mcp_{module.id}_{uuid4().hex}"
    module_path = temp_dir / f"{module_name}.py"
    module_path.write_text(code, encoding="utf-8")

    try:
        spec = importlib.util.spec_from_file_location(module_name, module_path)
        if not spec or not spec.loader:
            raise ValueError("无法加载所选MCP模块")
        module_obj = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module_obj)
        local_image_path = _resolve_grading_image_path(
            student_no,
            media_path,
            base_media_folder,
        )
        _install_multimodal_image_compatibility(
            module_obj,
            local_image_path,
        )
        grading_func_name = _find_grading_function(module_obj)
        if not grading_func_name:
            raise ValueError(
                "所选MCP中没有可用于评分的函数，请提供 evaluate_paper、"
                "evaluate_short_answer 或其他 evaluate/grade 开头的函数"
            )
        grading_func = getattr(module_obj, grading_func_name)
        grading_prompt = question_text
        if multi_service:
            grading_prompt = (
                f"{question_text}\n\n"
                "评分要求：本题由多个评分服务分工评阅，请只针对你负责的部分，"
                "严格按照评分标准中该部分的满分评分，total_score 不得超过该部分满分。"
            )
        elif max_score is not None:
            grading_prompt = (
                f"{question_text}\n\n"
                f"评分要求：本题满分为 {max_score} 分。请严格按该满分评分，"
                f"最终 total_score 必须在 0 到 {max_score} 之间，不能超过满分。"
            )
        grading_prompt += (
            "\n评语要求：comment 必须填写面向教师的文字评语，说明得分依据和主要扣分原因；"
            "不要只填写得分/满分比例或分数。若证据不足以形成评语，写明证据不足及需复核的原因。"
        )
        result = _call_grading_function(
            grading_func,
            student_no=student_no,
            media_path=media_path,
            base_media_folder=base_media_folder,
            question_text=grading_prompt,
            answer_text=answer_text,
            max_score=max_score,
            answer_folder=answer_folder,
            answer_images=answer_images,
            setup_sql=setup_sql,
            adaptation_rules=adaptation_rules,
            grading_context=grading_context,
            mcp_params=mcp_params,
        )
        if module.id in {30, 32, 36, 37}:
            result = _normalize_handoff_scoring_result(result)
        return _clamp_score_result(result, max_score, multi_service=multi_service)
    finally:
        try:
            module_path.unlink(missing_ok=True)
        except TypeError:
            if module_path.exists():
                module_path.unlink()


GRADING_FUNCTION_PRIORITY = (
    # 数字媒体第二大题（视频/网页制作）唯一入口，优先于字母序兜底，
    # 避免误选到 grade_dw_exam 等分支函数
    "grade_exam_folder",
    "evaluate_paper",
    "evaluate_short_answer",
    "evaluate_short_answer_v2",
    "evaluate_sql_mcp_tool",
    "evaluate_project_mcp_tool",
    "evaluate_project_v2",
    "evaluate_fourth_question",
    "evaluate_fourth_question_v1",
    "evaluate_fourth_question_default",
)


def _find_grading_function(module_obj):
    functions = {
        name: func
        for name, func in inspect.getmembers(module_obj, inspect.isfunction)
        if not name.startswith("_")
        and getattr(func, "__module__", None) == getattr(module_obj, "__name__", None)
    }
    for name in GRADING_FUNCTION_PRIORITY:
        if name in functions:
            return name
    for name in sorted(functions):
        lowered = name.lower()
        if lowered.startswith(("evaluate", "grade", "score", "review")):
            return name
    return None


def _call_grading_function(
    grading_func,
    *,
    student_no,
    media_path,
    base_media_folder,
    question_text,
    answer_text,
    max_score,
    answer_folder=None,
    answer_images=None,
    setup_sql=None,
    adaptation_rules=None,
    grading_context=None,
    mcp_params=None,
):
    """按评分函数签名映射统一评分上下文，兼容文本、SQL和图片评分模板。"""
    question_content, reference_answer, scoring_rubric = _split_grading_context(question_text)
    context = dict(grading_context) if isinstance(grading_context, dict) else {}
    handoff_module_id = context.get("handoff_module_id")
    # 旧版创意设计服务（模块36 v2.0.29 及更早）内置固定主题，合并评 4.1+4.2 时
    # 需要清空题面/评分标准避免旧题文本干扰；新版 v2.0.30 已移除固定主题，
    # 依赖平台下发题面与评分标准生成视觉观察提示——旧清空逻辑已废弃（不再设置
    # handoff_combined_creative，下面 values 里的清空分支仅为兼容旧调用保留）。
    combined_creative = bool(context.get("handoff_combined_creative"))
    configured_params = dict(mcp_params) if isinstance(mcp_params, dict) else {}
    reference_answer = str(context.get("reference_answer") or reference_answer)
    scoring_rubric = str(context.get("scoring_rubric") or scoring_rubric)
    if combined_creative:
        scoring_rubric = ""
    # 题目级文件是新版服务的唯一文件输入。兼容旧字段时也只传主文件，
    # 绝不把整个考生目录作为 student_answer_path/folder_path 传入。
    primary_answer_file = str(context.get("primary_answer_file") or "")
    answer_file_paths = context.get("answer_file_paths") or []
    signature = inspect.signature(grading_func)
    directory_parameter_names = {"student_answer_path", "answer_folder_path", "folder_path"}
    needs_directory_workspace = (
        handoff_module_id == 36
        or (
            handoff_module_id not in {30, 32, 36, 37}
            and bool(directory_parameter_names.intersection(signature.parameters))
        )
    )
    legacy_workspace = None
    if needs_directory_workspace:
        legacy_workspace = create_legacy_answer_workspace(
            context,
            settings.MCP_BASE_DIR,
            student_no=student_no,
        )
    if handoff_module_id == 36 and legacy_workspace:
        directory_answer_path = str(legacy_workspace / str(student_no).strip() / "KS")
    elif handoff_module_id in {30, 36, 37}:
        directory_answer_path = str(context.get("legacy_answer_folder") or primary_answer_file)
    else:
        directory_answer_path = str(legacy_workspace or primary_answer_file)
    if handoff_module_id in {30, 36, 37} and directory_answer_path:
        if not os.path.isdir(directory_answer_path):
            directory_answer_path = str(Path(directory_answer_path).parent)
    if handoff_module_id in {30, 36, 37} and not directory_answer_path:
        directory_answer_path = str(answer_folder or "")
    if handoff_module_id in {30, 36, 37} and not directory_answer_path:
        directory_answer_path = str(base_media_folder or "")
    if handoff_module_id == 36 and legacy_workspace:
        answer_base_media_folder = str(legacy_workspace)
    elif handoff_module_id == 36 and os.path.isdir(directory_answer_path):
        answer_base_media_folder = directory_answer_path
    else:
        answer_base_media_folder = base_media_folder
    answer_images_list = context.get("answer_images") or []
    if not answer_images_list and isinstance(answer_images, dict):
        answer_images_list = [
            image
            for images in answer_images.values()
            if isinstance(images, list)
            for image in images
        ]
    effective_media_path = media_path or (answer_images_list[0] if answer_images_list else "")
    if handoff_module_id == 30 and directory_answer_path:
        effective_media_path = directory_answer_path
    if handoff_module_id == 36 and directory_answer_path:
        effective_media_path = directory_answer_path
    if handoff_module_id == 32:
        # 归属档案（exam_folder_parser）已确认本题 1.2 没有任何归属文件时，
        # 绝不回退传整个考生 KS 目录——否则模块 32 会把 2.2 的 DWA01.png 或
        # 4.2 的创意海报捞出来当 1.2 宽松评阅，导致未交题误得 10/25。
        if (
            context.get("candidate_assignment_source") == "exam_folder_parser"
            and not primary_answer_file
            and not (context.get("answer_files") or [])
        ):
            if legacy_workspace is not None:
                shutil.rmtree(legacy_workspace, ignore_errors=True)
            return {
                "status": "success",
                "score": 0.0,
                "total_score": 0.0,
                "max_score": max_score if max_score is not None else 25.0,
                "grading_desc": "未提交本题答案文件，记0分",
                "comment": "未提交本题答案文件，记0分",
                "needs_review": 0,
                "review_summary": "",
            }
        effective_media_path = str(
            primary_answer_file or context.get("legacy_answer_folder")
            or effective_media_path
        )
        if not os.path.exists(effective_media_path):
            effective_media_path = str(
                context.get("legacy_answer_folder") or base_media_folder or ""
            )
    # 创意设计服务（模块36）按题面里的子题标记区分 4.1/4.2。合并评阅时
    # 题面在切掉【本题评阅标准】块后只剩第一道子题（4.2 的题干在第一个
    # 标准块之后被切走），按子题前缀识别会误判成只评 4.1、漏掉海报，
    # 因此给该服务传完整题面（含全部小题标记与返回要求）。
    module_question_text = question_text if handoff_module_id == 36 else question_content
    # 数据库 2.1：后端已把“Answer.mdf 文件名”替换成 2.3/Answer.doc 的建表脚本，
    # 这里必须让 context 的增强文本优先，否则又被派发时的短 answer_text 覆盖。
    context_answer_text = str(context.get("answer_text") or "")
    if context.get("prefer_context_answer_text") and context_answer_text:
        effective_answer_text = context_answer_text
    else:
        effective_answer_text = answer_text or context_answer_text
    values = {
        "student_id": student_no,
        "student_no": student_no,
        "question_no": "" if combined_creative else context.get("question_no") or "",
        "question_text": module_question_text,
        "question_content": question_content,
        "question_stem": question_content,
        "stem": question_content,
        "question": question_content,
        # 评阅派发显式携带的答案（前端按题绑定的抽取字段文本）优先；
        # context["answer_text"] 是解析出的答卷文档原文（表格为管道符格式，
        # 纯文本 AI 评分服务的标签解析只认"字段："格式），仅作无显式答案时的兜底。
        "answer_text": effective_answer_text or "",
        "student_answer": effective_answer_text or context.get("student_answer") or "",
        # 空作答兜底为 SQL 注释占位：模块 9 的 student_sql 是必填参数，自动
        # 映射会把空字符串当成缺失参数直接报错；占位注释让服务正常给出
        # “未作答 0 分”的评分结果
        "student_sql": effective_answer_text or context.get("student_sql") or context.get("answer_text") or "-- 考生未作答",
        "student_code": effective_answer_text,
        "student_text": effective_answer_text,
        "reference_answer": context.get("reference_answer") or reference_answer,
        "key_concept": reference_answer,
        "key_concepts": reference_answer,
        "expected_answer": reference_answer,
        "standard_answer": reference_answer,
        "reference_sql": context.get("reference_sql") or context.get("reference_answer") or reference_answer,
        "reference_code": context.get("reference_code") or context.get("reference_answer") or reference_answer,
        "scoring_rubric": "" if combined_creative else context.get("scoring_rubric") or scoring_rubric,
        "scoring_rubrics": context.get("scoring_rubrics") or context.get("scoring_rubric") or scoring_rubric,
        "rubric": context.get("rubric") or context.get("scoring_rubric") or scoring_rubric,
        "rubrics": context.get("rubrics") or context.get("scoring_rubric") or scoring_rubric,
        "grading_criteria": context.get("grading_criteria") or context.get("scoring_rubric") or scoring_rubric,
        "criteria": context.get("criteria") or context.get("scoring_rubric") or scoring_rubric,
        "setup_sql": setup_sql or configured_params.get("setup_sql") or "",
        "adaptation_rules": adaptation_rules or configured_params.get("adaptation_rules") or "",
        "max_score": max_score,
        "full_score": max_score,
        "total_score": max_score,
        "media_path": effective_media_path,
        "base_media_folder": answer_base_media_folder,
        "student_answer_path": directory_answer_path,
        "answer_folder_path": directory_answer_path,
        "folder_path": directory_answer_path,
        # 目录扫描型编排服务（模块29等）用 answer_folder 接收考生答案目录：
        # 必须传入真实存在的考生目录（legacy_answer_folder / answer_folder），
        # 不能传单文件路径（如 Answer.accdb / uav.xlsx）或空串（无附件小题
        # 时会触发服务回退按 base_media_folder + 学号_KS 拼出不存在的路径）。
        "answer_folder": str(
            context.get("legacy_answer_folder")
            or (answer_folder if answer_folder and os.path.isdir(str(answer_folder)) else "")
            or (directory_answer_path if directory_answer_path and os.path.isdir(directory_answer_path) else "")
        ),
        # 大题各小题的作答截图（题号 -> 绝对路径列表），供图片取证/存在性评分模块使用
        "answer_images_json": (
            context.get("answer_images_json")
            or (json.dumps(answer_images, ensure_ascii=False)
                if isinstance(answer_images, dict) and answer_images
                else "{}")
        ),
        "answer_files_json": context.get("answer_files_json") or "[]",
        "answer_file_paths_json": context.get("answer_file_paths_json") or json.dumps(answer_file_paths, ensure_ascii=False),
        "answer_file_types_json": context.get("answer_file_types_json") or "[]",
        "actual_ir_json": context.get("actual_ir_json") or "",
        "sub_question_config": context.get("sub_question_config") or "{}",
        "visual_rubric": context.get("visual_rubric") or scoring_rubric,
        "api_key": (
            configured_params.get("api_key")
            or configured_params.get("api")
            or configured_params.get("DASHSCOPE_API_KEY")
            or ""
        ),
        "primary_answer_file": primary_answer_file,
        "answer_files": context.get("answer_files") or [],
        "answer_file_paths": answer_file_paths,
        # 考试素材文件夹的期望素材名单（JSON 数组）：音频等服务用它跟考生
        # 工程/会话文件内的素材引用做证据比对，缺素材进复核评语
        "expected_sources_json": context.get("expected_sources_json") or "",
    }
    # mcp_params 中的教师配置按同名函数参数注入；运行时身份、文件和
    # 考生作答字段由平台生成，不能被标准配置覆盖。
    protected_runtime_keys = {
        "student_id", "student_no", "answer_text", "student_answer", "student_sql",
        "student_code", "student_text", "media_path", "base_media_folder",
        "student_answer_path", "answer_folder_path", "folder_path", "answer_files",
        "answer_files_json", "answer_file_paths", "answer_file_paths_json",
        "answer_file_types_json", "actual_ir_json", "primary_answer_file",
        "answer_images", "answer_images_json", "sub_question_config", "visual_rubric",
    }
    values.update({
        key: value
        for key, value in configured_params.items()
        if value is not None and key not in protected_runtime_keys
    })
    if combined_creative:
        values["question_no"] = ""
        values["scoring_rubric"] = ""
        values["max_score"] = None
        values["sub_question_config"] = {}
        values["question_text"] = ""
    call_kwargs = {}
    missing = []
    accepts_kwargs = any(
        parameter.kind == inspect.Parameter.VAR_KEYWORD
        for parameter in signature.parameters.values()
    )
    for name, parameter in signature.parameters.items():
        if parameter.kind in (
            inspect.Parameter.VAR_POSITIONAL,
            inspect.Parameter.VAR_KEYWORD,
        ):
            continue
        if name in values and values[name] not in (None, ""):
            call_kwargs[name] = values[name]
        elif parameter.default is inspect.Parameter.empty:
            missing.append(name)

    if missing:
        if legacy_workspace is not None:
            shutil.rmtree(legacy_workspace, ignore_errors=True)
        raise ValueError(
            f"评分函数 {getattr(grading_func, '__name__', 'unknown')} "
            f"缺少无法自动映射的参数: {', '.join(missing)}"
        )

    if accepts_kwargs:
        for name, value in values.items():
            call_kwargs.setdefault(name, value)
    try:
        return grading_func(**call_kwargs)
    finally:
        if legacy_workspace is not None:
            shutil.rmtree(legacy_workspace, ignore_errors=True)


def _split_grading_context(question_text):
    """从统一题目文本中提取题目、参考答案和评分标准。"""
    text = str(question_text or "").strip()
    # 页面组装的单题标准标题前可能只有一个换行；批量合并的大题还可能
    # 包含多个标准块。解析时按标题块切分，不依赖固定的空行数。
    marker_pattern = re.compile(r"(?:^|\r?\n)【[^】]+】\r?\n")
    marker_matches = list(marker_pattern.finditer(text))
    if not marker_matches:
        return text, "", ""

    question_content = text[:marker_matches[0].start()].strip()
    references = []
    rubrics = []
    for index, marker in enumerate(marker_matches):
        block_end = marker_matches[index + 1].start() if index + 1 < len(marker_matches) else len(text)
        block = text[marker.end():block_end].strip()
        reference_match = re.search(
            r"(?:^|\r?\n)参考答案：(?P<reference>.*?)(?=(?:\r?\n)评分标准：|$)",
            block,
            flags=re.DOTALL,
        )
        rubric_match = re.search(r"(?:^|\r?\n)评分标准：(?P<rubric>.*)$", block, flags=re.DOTALL)
        reference = reference_match.group("reference").strip() if reference_match else ""
        rubric = rubric_match.group("rubric").strip() if rubric_match else ""
        if reference:
            references.append(reference)
        if rubric:
            rubrics.append(rubric)
    return question_content, "\n\n".join(references), "\n\n".join(rubrics)


def _load_standard_item(db, standard_id, question_no, question_version_no=None):
    """加载指定题号和版本的评阅标准项。

    先精确匹配题号；匹配不到时按大题号/首小题别名再试一次。
    """
    if not standard_id:
        return None
    normalized = _normalize_result_question_no(question_no)
    if not normalized:
        return None
    candidates = [normalized]
    if "." in normalized:
        candidates.append(normalized.split(".", 1)[0])
    else:
        candidates.append(f"{normalized}.1")
    for candidate in candidates:
        try:
            rows = db.execute(
                select(BizExamGradingStandardItem).where(
                    BizExamGradingStandardItem.standard_id == int(standard_id),
                    BizExamGradingStandardItem.question_no == candidate,
                )
            ).scalars().all()
        except Exception as exc:
            mcp_logger.error(f"查询评分标准项失败: standard_id={standard_id}, question_no={candidate}, error={str(exc)}")
            return None
        if not rows:
            continue
        if question_version_no:
            matched = [row for row in rows if int(row.question_version_no or 0) == int(question_version_no)]
            rows = matched or rows
        return sorted(rows, key=lambda item: int(item.question_version_no or 0))[-1]
    return None


def _load_standard_item_for_exam(db, subject_id, exam_id, standard_id, question_no, question_version_no=None):
    """按 standard_id 加载评阅标准项；该标准缺这道题时回退同科目/考试。

    阅卷标准随教师修订产生新版本，批量评阅请求携带的 standard_id 可能
    尚未包含当前小题的条目（如 V4 只录了部分题号）。不回退时评分服务
    拿不到该小题的评分标准/参考答案文本——创意设计等服务靠评分标准
    区分子题，缺失会导致漏评。
    """
    item = _load_standard_item(db, standard_id, question_no, question_version_no)
    if item is not None:
        return item
    normalized = _normalize_result_question_no(question_no)
    try:
        subject_value = int(subject_id)
        exam_value = int(exam_id)
    except (TypeError, ValueError):
        return None
    if not normalized:
        return None
    try:
        rows = db.execute(
            select(BizExamGradingStandardItem).where(
                BizExamGradingStandardItem.subject_id == subject_value,
                BizExamGradingStandardItem.exam_id == exam_value,
                BizExamGradingStandardItem.question_no == normalized,
            ).order_by(
                BizExamGradingStandardItem.question_version_no.desc(),
                BizExamGradingStandardItem.item_id.desc(),
            )
        ).scalars().all()
    except Exception as exc:
        mcp_logger.error(
            f"跨版本回退查询评分标准项失败: subject_id={subject_value}, "
            f"exam_id={exam_value}, question_no={normalized}, error={str(exc)}"
        )
        return None
    return rows[0] if rows else None


def _resolve_grading_version_metadata(db, user_id, subject_id, exam_id, standard_id, question_no):
    """Resolve the selected standard snapshot and question version server-side.

    The browser sends these fields for display, but the standard ID is the
    authoritative reference. This prevents stale or ambiguous client version
    values from being written to grading results.
    """
    standard_id = _to_int_or_none(standard_id)
    subject_id = _to_int_or_none(subject_id)
    exam_id = _to_int_or_none(exam_id)
    if not standard_id or not subject_id or not exam_id:
        return None

    standard = db.execute(
        select(BizExamGradingStandard).where(
            BizExamGradingStandard.standard_id == standard_id,
            BizExamGradingStandard.subject_id == subject_id,
            BizExamGradingStandard.exam_id == exam_id,
            _record_access_condition(BizExamGradingStandard, user_id),
        )
    ).scalar_one_or_none()
    if not standard:
        return None

    item_map = _load_standard_items(db, [standard])
    items = item_map.get(standard_id) or _ensure_list_payload(standard.standard_items)
    normalized_question_no = _normalize_result_question_no(question_no)
    item = next(
        (
            candidate for candidate in items
            if isinstance(candidate, dict)
            and _normalize_result_question_no(candidate.get("question_no")) == normalized_question_no
        ),
        None,
    )
    if item is None and "." in normalized_question_no:
        parent_question_no = normalized_question_no.split(".", 1)[0]
        item = next(
            (
                candidate for candidate in items
                if isinstance(candidate, dict)
                and _normalize_result_question_no(candidate.get("question_no")) == parent_question_no
            ),
            None,
        )
    return (
        _to_int_or_none(standard.version_no),
        _to_int_or_none(item.get("question_version_no")) if item else None,
    )


def _resolved_standard_label(question_no, standard_version_no, question_version_no, fallback=""):
    if standard_version_no and question_version_no:
        return (
            f"题号 {_normalize_result_question_no(question_no)} / "
            f"阅卷标准 V{standard_version_no} / 本题 V{question_version_no}"
        )
    return fallback


def _load_standard_item_mcp_params(db, standard_id, question_no, question_version_no=None):
    """按评阅标准项读取 MCP 参数（如 SQL 评分的 setup_sql）。"""
    item = _load_standard_item(db, standard_id, question_no, question_version_no)
    return item.mcp_params if item and isinstance(item.mcp_params, dict) else {}


def _load_standard_item_mcp_params_for_exam(db, subject_id, exam_id, standard_id, question_no, question_version_no=None):
    """当前标准缺这道题时，跨版本回退读取 MCP 参数。"""
    item = _load_standard_item_for_exam(db, subject_id, exam_id, standard_id, question_no, question_version_no)
    return item.mcp_params if item and isinstance(item.mcp_params, dict) else {}


def _extract_setup_sql(question_text, mcp_params=None):
    """组装 SQL 评分的沙盒建表语句。

    优先取评分标准项 mcp_params.setup_sql（教师配置的标准建库脚本）；
    未配置时退化为从参考答案里提取 CREATE TABLE / INSERT 语句。
    """
    if isinstance(mcp_params, dict):
        configured = str(mcp_params.get("setup_sql") or "").strip()
        if configured:
            return configured
    _, reference, _ = _split_grading_context(question_text)
    statements = []
    for statement in re.split(r";\s*\n*", str(reference or "")):
        cleaned = statement.strip()
        if re.match(r"(?i)^(create\s+table|insert\s+into)\b", cleaned):
            statements.append(cleaned)
    return ";\n".join(statements)


# _detect_upload_type / _is_student_answer_document / _is_answer_supporting_document /
# _is_blank_supporting_document 及其辅助函数已收敛至 file_role_recognition
# （第二步改造），经顶部 import 以原名称继续暴露，调用点无需改动。


# IDE/构建工具的产物目录：全是编译临时文件（如 VS 的 obj\Debug\Temporary
# GeneratedFile_*.cs），既不是考生作答，层级又深——解压它们会触发 Windows
# 260 字符路径限制导致整包解析失败，解压时直接跳过。
# .venv/site-packages/__pycache__/.gradle 等运行时依赖目录同样跳过：低代码
# 工程里的虚拟环境有数千个深层文件（超 260 字符路径），评分模块扫描全班
# 目录时会碰到它们导致整卷评分失败。


def _build_grading_payload_response(
    *,
    key,
    question_label,
    student_no,
    service_uuid,
    image_name,
    question_text,
    answer_text,
    max_score,
    result,
    status="success",
    error=None,
):
    payload = {
        "key": key,
        "question_label": question_label,
        "status": status,
        "student_no": student_no,
        "service_uuid": str(service_uuid),
        "image_name": image_name,
        "question_text": question_text,
        "answer_text": answer_text,
        "max_score": max_score,
        "result": result,
    }
    if error:
        payload["error"] = error
    return payload
