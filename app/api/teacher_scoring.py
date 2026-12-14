"""教师评分工作台 API。"""
from datetime import datetime
from typing import Any
from pathlib import Path
from uuid import uuid4
import hashlib
import importlib.util
import inspect
import io
import json
import os
import subprocess
import re
import shutil
import threading
import time
import asyncio
import tempfile
import zipfile
from urllib.parse import quote
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, wait as futures_wait
from concurrent.futures.process import BrokenProcessPool

from sqlalchemy import delete, func, inspect as sqlalchemy_inspect, or_, select, text, update
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import defer
from sqlalchemy.orm.attributes import flag_modified
from starlette.responses import FileResponse, JSONResponse, StreamingResponse
from starlette.requests import Request
from starlette.routing import Route
from starlette.concurrency import run_in_threadpool

from app.core.config import settings
from app.models.engine import engine, get_db
from app.models.exam.biz_models import BizAnswerFile, BizAnswerSheet, BizCandidateAssignment, BizExam, BizExamGradingStandard, BizExamGradingStandardItem, BizExamGradingTemplate, BizExamGradingTask, BizExamPackage, BizLocalExamPackage, BizLocalGradingRecord, BizSubject, BizSubjectTeacher, BizPackageUpload
from app.models.modules.users import User
from app.models.modules.mcp_modules import McpModule
from app.models.modules.mcp_services import McpService
from app.services.mcp_service.service_manager import service_manager
from app.utils.sql_functions import mysql_group_concat
# 导入即建 biz_package_student 表并注册 flush 同步监听：parsed_students
# 任何变更（注册登记、评分写回总分）都会自动同步到考生中间表
from app.services.package_student_store import (  # noqa: F401
    get_student_answer_json,
    list_student_nos,
    register_package_student_listener,
)
from app.services.file_role_recognition import (
    ANSWER_SUPPORTING_KEYWORDS,
    BLANK_SUPPORTING_KEYWORDS,
    EXCEL_ANSWER_SUFFIXES,
    STUDENT_ID_PATTERN as STUDENT_DOCUMENT_ID_PATTERN,
    detect_upload_type as _detect_upload_type,
    is_answer_supporting_document as _is_answer_supporting_document,
    is_blank_supporting_document as _is_blank_supporting_document,
    is_student_answer_document as _is_student_answer_document,
    path_contains_student_id as _path_contains_student_id,
)
from app.services.paper_structure_builder import (
    enrich_reference_answers_with_max_score,
    parse_blank_paper,
)
from app.services.structure_serializer import serialize_package
from app.services.package_structure_recognition import extract_student_id, infer_paper_prefix, recognize_package_structure
from app.services.teacher_scoring_document_parser import (
    IMAGE_SUFFIXES as DOCUMENT_IMAGE_SUFFIXES,
    WORD_SUFFIXES as DOCUMENT_WORD_SUFFIXES,
    is_temporary_word_file,
    process_package_documents,
    process_reference_document,
)
from app.services.grading_context import build_grading_context, create_legacy_answer_workspace
from app.services.candidate_assignment_pipeline import (
    load_candidate_assignments_artifact,
    parse_candidate_assignments,
    persist_candidate_assignments,
)
from app.services.assignment_strategies import (
    LEGACY_STRATEGY,
    MCP_STRATEGY,
    normalize_strategy,
    resolve_exam_strategy,
)
from app.services.candidate_assignment_store import (
    assignment_to_dict,
    delete_candidate_assignments,
    list_candidate_assignments,
)
from app.utils.logging import mcp_logger
from app.utils.response import error_response, success_response

from app.services.teacher_scoring.common import (
    _build_image_ref_lookup,
    _copy_stream_in_chunks,
    _decode_json_bytes,
    _display_parsed_package_name,
    _ensure_list_payload,
    _extract_needs_review,
    _extract_result_comment,
    _extract_result_score,
    _get_form_text,
    _iter_batches,
    _normalize_image_ref,
    _normalize_local_package_id,
    _normalize_max_score,
    _parsed_package_name,
    _parent_question_no,
    _parse_exam_time,
    _parse_json_dict,
    _parse_result_json,
    _question_no_from_label,
    _safe_upload_name,
    _sanitize_storage_segment,
    _save_upload_file_stream,
    _success_response_with_data,
    _to_decimal_or_none,
    _to_int_or_none,
    _to_result_score,
)

from app.services.teacher_scoring.schema_patches import (
    _ensure_exam_blank_paper_column,
    _ensure_exam_material_column,
    _ensure_grading_record_schema,
    _ensure_grading_standard_item_table,
    _ensure_grading_standard_structure_column,
    _ensure_grading_task_list_indexes,
    _ensure_grading_task_schema,
    _ensure_local_package_schema,
)

from app.services.teacher_scoring.access import (
    _current_teacher,
    _get_answer_id,
    _get_exam_id,
    _get_owned_exam,
    _get_owned_exam_sync,
    _get_owned_local_package,
    _get_owned_package,
    _get_package_id,
    _get_subject_id,
    _record_access_condition,
    _resolve_owned_local_package_for_grading,
    _subject_access_condition,
)

from app.services.teacher_scoring.serializers import (
    _answer_file_to_dict,
    _answer_sheet_to_dict,
    _exam_to_dict,
    _grading_record_to_dict,
    _grading_standard_item_to_dict,
    _grading_standard_to_dict,
    _grading_template_to_dict,
    _local_package_to_dict,
    _package_to_dict,
    _resolve_local_package_storage_root,
    _subject_to_dict,
)

from app.services.teacher_scoring.storage import (
    _build_local_package_final_dir,
    _remove_exam_file,
    _safe_extract_zip,
    _save_exam_file,
    _save_package_file,
    _student_no_from_file,
    _windows_long_path,
    _ZIP_SKIP_DIR_SEGMENTS,
    _zip_member_parts,
)

from app.services.teacher_scoring.exam_materials import (
    _bound_exam_blank_paper_json,
    _build_expected_sources_json,
    _expected_reference_questions_from_package,
    _find_supporting_word_document,
    _remove_exam_material_folder,
    _safe_material_relative_name,
    _save_exam_blank_paper_cache,
    _save_exam_material_files,
)

from app.services.teacher_scoring.package_parsing import (
    _is_likely_student_object,
    _student_no_from_json_entry,
    _extract_student_entries,
    _find_answer_json_in_zip,
    _build_package_image_files,
    _zip_member_matches_image_refs,
    _extract_zip_media_files,
    _image_matches_student,
    _collect_json_image_refs,
    _image_matches_refs,
    _parse_json_package,
    _student_no_from_zip_parts,
    _index_zip_answer_sheets,
    _parse_package_answers_background,
    _resolve_student_answer_folder,
    _resolve_student_answer_images,
)

from app.services.teacher_scoring.parse_pipeline import (
    _collect_candidate_folder_paths,
    _get_parse_pipeline_pool,
    _reset_parse_pipeline_pool,
    run_parse_pipeline,
)

from app.services.teacher_scoring.standards_service import (
    _effective_local_package_student_count,
    _normalize_standard_item_payload,
    _standard_item_matches_payload,
    _standard_item_content_signature,
    _assign_question_versions,
    _standard_items_equivalent,
    _load_standard_items,
    _migrate_standard_items_if_needed,
    _resolve_standards_for_response,
    _resolve_all_standard_items_for_versions,
    _standard_item_key,
    _standard_items_for_standard,
    _build_standard_item_index,
    _standard_item_version_signature,
    _build_question_version_lookup,
    _apply_question_version_lookup,
    _merge_standard_item_payload,
    _fill_template_question_versions,
)

from app.services.teacher_scoring.result_processing import (
    _clamp_score_result,
    _normalize_handoff_scoring_result,
    _normalize_result_question_no,
    _result_key_matches_question,
    _is_fraction_only_comment,
    _filter_review_items_for_question,
    _filter_comment_for_question,
    _attach_parent_comment,
    _part3_subject_matches,
    _part3_unselected_result,
    _apply_part3_subject_selection,
    _extract_sub_question_result,
    _extract_score_point_for_question,
    _set_formal_score_on_student_json,
    _latest_standard_for_exam,
    _save_local_grading_record,
    _database_q4_route_zero_comment,
    _apply_database_q4_route_selection,
    _patch_q4_route_results,
    _RESULT_KEY_QUESTION_ALIASES,
    _SUB_REVIEW_ITEM_PREFIX_RE,
)

from app.services.teacher_scoring.mcp_grading import (
    _validate_service_configuration,
    _resolve_grading_service,
    _append_major_question_return_rule,
    _sanitize_prompt_text,
    _inject_max_score_prompt,
    _select_grading_base_folder,
    _resolve_grading_image_path,
    _rewrite_multimodal_content,
    _install_multimodal_image_compatibility,
    _execute_evaluate_paper,
    _find_grading_function,
    _call_grading_function,
    _split_grading_context,
    _load_standard_item,
    _load_standard_item_for_exam,
    _resolve_grading_version_metadata,
    _resolved_standard_label,
    _load_standard_item_mcp_params,
    _load_standard_item_mcp_params_for_exam,
    _extract_setup_sql,
    _build_grading_payload_response,
    GRADING_FUNCTION_PRIORITY,
)

from app.services.teacher_scoring.grading_jobs import (
    _parse_grade_batch_form,
    _process_batch_grading_target,
    _purge_stale_grading_jobs,
    _run_grading_batch_job,
    _GRADING_JOB_TTL_SECONDS,
    _GRADING_JOBS,
    _GRADING_JOBS_LOCK,
)


IMAGE_SUFFIXES = {".jpg", ".jpeg", ".png", ".bmp", ".gif", ".webp", ".svg"}
STUDENT_ID_KEYS = ("id", "studentId", "student_id", "student_no", "studentNo", "studentIdNo")
UPLOAD_FILE_CHUNK_SIZE = 1024 * 1024
ZIP_MEMBER_BATCH_SIZE = 100
DB_INSERT_BATCH_SIZE = 100
LOCAL_PACKAGE_STAGE_DIR = Path(settings.MCP_BASE_DIR) / "data" / "teacher_scoring" / "local-package-staging"
LOCAL_PACKAGE_DATA_DIR = Path(settings.MCP_BASE_DIR) / "data" / "teacher_scoring" / "local-packages"

# 答卷包解析在独立进程执行：解压、文档转换、报告序列化里大量 C 扩展
# （zipfile 校验、lxml、JSON 编码）会长时间持有 GIL，线程池挡不住，
# 只有跨进程才能真正隔离，保证解析期间 API 服务零卡顿。
# 答案卷/空白卷关键词与学号正则已收敛至 file_role_recognition（第二步改造），
# 经顶部 import 以原名称继续暴露。

# 阅卷任务列表批量聚合查询依赖的覆盖索引：(表, 索引名, 列)


def _parse_subject_payload(data):
    subject_no = (data.get("subject_no") or "").strip()
    subject_name = (data.get("subject_name") or "").strip()
    created_at = (data.get("created_at") or "").strip()
    remark = (data.get("remark") or "").strip() or None

    if not subject_no:
        return None, error_response("科目号不能为空")
    if not subject_name:
        return None, error_response("科目名不能为空")
    if not created_at:
        return None, error_response("创建日期不能为空")

    try:
        created_date = datetime.strptime(created_at, "%Y-%m-%d")
    except ValueError:
        return None, error_response("创建日期格式不正确")

    return {
        "subject_no": subject_no,
        "subject_name": subject_name,
        "created_at": created_date,
        "remark": remark,
    }, None


# 部分大题级评分模块（如“数据库第四大题评分”）按“得分点名称”返回各小题分数，
# 这里维护得分点名称 -> 小题题号的映射，供小题结果提取时匹配。


# 三选一路由（模块37）识别出的子题 -> 小题题面关键词。
# 平台按小题独立调用路由服务，同一考生的每道小题都会路由到考生实际
# 作答的那个子题；用关键词判断当前小题是否就是被选中的子题。
_PART3_SUBJECT_KEYWORDS = {
    "animate": ("animate", "二维动画", "flash", "fla"),
    "max3d": ("3dsmax", "3ds max", "3dmax", "max3d", "三维动画"),
    "unity": ("unity",),
}


# _detect_upload_type / _is_student_answer_document / _is_answer_supporting_document /
# _is_blank_supporting_document 及其辅助函数已收敛至 file_role_recognition
# （第二步改造），经顶部 import 以原名称继续暴露，调用点无需改动。


# IDE/构建工具的产物目录：全是编译临时文件（如 VS 的 obj\Debug\Temporary
# GeneratedFile_*.cs），既不是考生作答，层级又深——解压它们会触发 Windows
# 260 字符路径限制导致整包解析失败，解压时直接跳过。
# .venv/site-packages/__pycache__/.gradle 等运行时依赖目录同样跳过：低代码
# 工程里的虚拟环境有数千个深层文件（超 260 字符路径），评分模块扫描全班
# 目录时会碰到它们导致整卷评分失败。

# ==================== 数据库第四大题“二选一”收口 ====================
# 数据库试卷第四大题要求“任选一种应用程序开发工具”：常规工具（4.1-4.4）
# 与 KES Plus 低代码（4.5-4.8）只能计一套。平台按小题独立评分，两套记录
# 都会落库；正式评阅完成后按考生实际得分收口：取两套中得分较高的一套，
# 另一套记 0 并写明“未选择本路线”，避免同一道题两套分数相加。
_DB_Q4_ROUTE_QUESTIONS = {
    "standard": ("4.1", "4.2", "4.3", "4.4"),
    "kesplus": ("4.5", "4.6", "4.7", "4.8"),
}
_DB_Q4_ROUTE_LABELS = {
    "standard": "常规开发工具",
    "kesplus": "KES Plus 低代码开发工具",
}

async def manage_subject_assignments(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error
    if not user.get("is_admin"):
        return error_response("仅管理员可分配科目", code=403, http_status_code=403)

    if request.method == "GET":
        user_id = _to_int_or_none(request.query_params.get("user_id"))
        if not user_id:
            return error_response("用户ID无效", code=400, http_status_code=400)
        with get_db() as db:
            rows = db.execute(
                select(BizSubjectTeacher.subject_id).where(BizSubjectTeacher.teacher_id == user_id)
            ).scalars().all()
        return success_response([int(subject_id) for subject_id in rows])

    try:
        payload = await request.json()
        user_id = int(payload.get("user_id"))
        subject_ids = sorted({int(value) for value in payload.get("subject_ids", [])})
    except (TypeError, ValueError, AttributeError):
        return error_response("用户或科目列表格式不正确", code=400, http_status_code=400)

    with get_db() as db:
        teacher = db.get(User, user_id)
        if not teacher or teacher.is_admin:
            return error_response("请选择有效的普通教师账号", code=400, http_status_code=400)
        found_ids = set(db.execute(select(BizSubject.subject_id).where(BizSubject.subject_id.in_(subject_ids))).scalars()) if subject_ids else set()
        if found_ids != set(subject_ids):
            return error_response("包含不存在的科目", code=400, http_status_code=400)
        db.query(BizSubjectTeacher).filter(BizSubjectTeacher.teacher_id == user_id).delete(synchronize_session=False)
        db.add_all(BizSubjectTeacher(subject_id=subject_id, teacher_id=user_id) for subject_id in subject_ids)
        db.commit()
    return success_response(subject_ids, "教师科目权限已更新", code=0)


async def list_subjects(request: Request):
    """获取当前教师创建的科目。"""
    user, error = _current_teacher(request)
    if error:
        return error

    keyword = (request.query_params.get("keyword") or "").strip()

    with get_db() as db:
        query = select(BizSubject).where(_subject_access_condition(user["user_id"]))
        if keyword:
            pattern = f"%{keyword}%"
            query = query.where(
                or_(
                    BizSubject.subject_no.like(pattern),
                    BizSubject.subject_name.like(pattern),
                )
            )
        query = query.order_by(BizSubject.created_at.desc(), BizSubject.subject_id.desc())
        subjects = db.execute(query).scalars().all()

    return success_response([_subject_to_dict(subject) for subject in subjects])


async def get_subject(request: Request):
    """获取当前教师创建的单个科目。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error

    with get_db() as db:
        subject = db.execute(
            select(BizSubject).where(
                BizSubject.subject_id == subject_id,
                _subject_access_condition(user["user_id"]),
            )
        ).scalar_one_or_none()

    if not subject:
        return error_response("科目不存在或无权访问", code=404, http_status_code=404)

    return success_response(_subject_to_dict(subject))


async def subject_detail(request: Request):
    if request.method == "GET":
        return await get_subject(request)
    if request.method == "PUT":
        return await update_subject(request)
    if request.method == "DELETE":
        return await delete_subject(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)


async def create_subject(request: Request):
    """创建科目。"""
    user, error = _current_teacher(request)
    if error:
        return error

    data = await request.json()
    payload, payload_error = _parse_subject_payload(data)
    if payload_error:
        return payload_error

    try:
        with get_db() as db:
            existing = db.execute(
                select(BizSubject).where(
                    _subject_access_condition(user["user_id"]),
                    BizSubject.subject_no == payload["subject_no"],
                )
            ).scalar_one_or_none()
            if existing:
                return error_response("当前教师已创建相同科目号")

            subject = BizSubject(
                subject_no=payload["subject_no"],
                subject_name=payload["subject_name"],
                creator_id=int(user["user_id"]),
                created_at=payload["created_at"],
                remark=payload["remark"],
            )
            db.add(subject)
            # 科目与创建者授权必须在同一事务中写入，避免出现“科目已创建但
            # 创建者没有权限看到”的半成功状态。
            db.flush()
            db.add(BizSubjectTeacher(subject_id=subject.subject_id, teacher_id=int(user["user_id"])))
            db.commit()
            db.refresh(subject)
            result = _subject_to_dict(subject)
    except SQLAlchemyError as e:
        mcp_logger.error(f"创建科目数据库错误: {str(e)}")
        return error_response(
            f"创建科目数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(result, "科目创建成功", code=0)


async def update_subject(request: Request):
    """修改当前教师创建的科目。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    data = await request.json()
    payload, payload_error = _parse_subject_payload(data)
    if payload_error:
        return payload_error

    try:
        with get_db() as db:
            subject = db.execute(
                select(BizSubject).where(
                    BizSubject.subject_id == subject_id,
                    _subject_access_condition(user["user_id"]),
                )
            ).scalar_one_or_none()
            if not subject:
                return error_response("科目不存在或无权修改", code=404, http_status_code=404)

            existing = db.execute(
                select(BizSubject).where(
                    _subject_access_condition(user["user_id"]),
                    BizSubject.subject_no == payload["subject_no"],
                    BizSubject.subject_id != subject_id,
                )
            ).scalar_one_or_none()
            if existing:
                return error_response("当前教师已创建相同科目号")

            subject.subject_no = payload["subject_no"]
            subject.subject_name = payload["subject_name"]
            subject.created_at = payload["created_at"]
            subject.remark = payload["remark"]
            db.commit()
            db.refresh(subject)
            result = _subject_to_dict(subject)
    except SQLAlchemyError as e:
        mcp_logger.error(f"修改科目数据库错误: {str(e)}")
        return error_response(
            f"修改科目数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(result, "科目修改成功", code=0)


async def delete_subject(request: Request):
    """删除当前教师创建的科目。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error

    try:
        with get_db() as db:
            subject = db.execute(
                select(BizSubject).where(
                    BizSubject.subject_id == subject_id,
                    _subject_access_condition(user["user_id"]),
                )
            ).scalar_one_or_none()
            if not subject:
                return error_response("科目不存在或无权删除", code=404, http_status_code=404)

            local_package_count = db.execute(
                select(func.count(BizLocalExamPackage.local_package_id)).where(
                    BizLocalExamPackage.subject_id == subject_id,
                    _record_access_condition(BizLocalExamPackage, user["user_id"]),
                )
            ).scalar() or 0
            package_count = db.execute(
                select(func.count(BizExamPackage.package_id))
                .select_from(BizExamPackage)
                .join(BizExam, BizExamPackage.exam_id == BizExam.id)
                .where(
                    BizExam.subject_id == subject_id,
                    _record_access_condition(BizExam, user["user_id"]),
                )
            ).scalar() or 0
            grading_standard_count = db.execute(
                select(func.count(BizExamGradingStandard.standard_id)).where(
                    BizExamGradingStandard.subject_id == subject_id,
                    _record_access_condition(BizExamGradingStandard, user["user_id"]),
                )
            ).scalar() or 0
            grading_template_count = db.execute(
                select(func.count(BizExamGradingTemplate.template_id)).where(
                    BizExamGradingTemplate.subject_id == subject_id,
                    _record_access_condition(BizExamGradingTemplate, user["user_id"]),
                )
            ).scalar() or 0
            local_grading_record_count = db.execute(
                select(func.count(BizLocalGradingRecord.record_id)).where(
                    BizLocalGradingRecord.subject_id == subject_id,
                    _record_access_condition(BizLocalGradingRecord, user["user_id"]),
                )
            ).scalar() or 0
            if (
                local_package_count > 0
                or package_count > 0
                or grading_standard_count > 0
                or grading_template_count > 0
                or local_grading_record_count > 0
            ):
                return error_response(
                    "当前科目已关联试卷包，不能删除。请先删除该科目下的试卷包。",
                    code=400,
                    http_status_code=400,
                )

            exam_count = db.execute(
                select(func.count(BizExam.id)).where(
                    BizExam.subject_id == subject_id,
                    _record_access_condition(BizExam, user["user_id"]),
                )
            ).scalar() or 0
            if exam_count > 0:
                return error_response(
                    "当前科目已关联考试，不能删除。请先删除该科目下的考试。",
                    code=400,
                    http_status_code=400,
                )

            db.delete(subject)
            db.commit()
    except IntegrityError as e:
        mcp_logger.error(f"删除科目存在关联数据: {str(e)}")
        return error_response(
            "当前科目仍有关联数据，不能删除。请先删除关联考试或试卷包。",
            code=400,
            http_status_code=400,
        )
    except SQLAlchemyError as e:
        mcp_logger.error(f"删除科目数据库错误: {str(e)}")
        return error_response(
            f"删除科目数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(None, "科目删除成功", code=0)


async def list_exams(request: Request):
    """获取当前教师在指定科目下创建的考试。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    keyword = (request.query_params.get("keyword") or "").strip()

    with get_db() as db:
        subject = db.execute(
            select(BizSubject).where(
                BizSubject.subject_id == subject_id,
                _subject_access_condition(user["user_id"]),
            )
        ).scalar_one_or_none()
        if not subject:
            return error_response("科目不存在或无权访问", code=404, http_status_code=404)

        query = select(BizExam).where(
            BizExam.subject_id == subject_id,
            _record_access_condition(BizExam, user["user_id"]),
        )
        if keyword:
            query = query.where(BizExam.exam_name.like(f"%{keyword}%"))
        query = query.order_by(BizExam.exam_time.desc(), BizExam.id.desc())
        exams = db.execute(query).scalars().all()

    return success_response([_exam_to_dict(exam) for exam in exams])


async def list_all_exams(request: Request):
    """获取当前教师创建的全部考试，并附带所属科目信息。"""
    user, error = _current_teacher(request)
    if error:
        return error

    keyword = (request.query_params.get("keyword") or "").strip()
    with get_db() as db:
        query = (
            select(BizExam, BizSubject.subject_no, BizSubject.subject_name)
            .join(BizSubject, BizSubject.subject_id == BizExam.subject_id)
            .where(
                _record_access_condition(BizExam, user["user_id"]),
                _subject_access_condition(user["user_id"]),
            )
        )
        if keyword:
            query = query.where(BizExam.exam_name.like(f"%{keyword}%"))
        query = query.order_by(BizExam.exam_time.desc(), BizExam.id.desc())
        rows = db.execute(query).all()

    exams = []
    for exam, subject_no, subject_name in rows:
        item = _exam_to_dict(exam)
        item["subject_no"] = subject_no
        item["subject_name"] = subject_name
        exams.append(item)
    return success_response(exams)


async def create_exam(request: Request):
    """在指定科目下创建考试。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    form = await request.form()
    exam_name = (form.get("exam_name") or "").strip()
    exam_time, time_error = _parse_exam_time(form.get("exam_time") or "")
    blank_paper = form.get("blank_paper")
    answer_key = form.get("answer_key")
    assignment_strategy = normalize_strategy(form.get("assignment_strategy"))

    if not exam_name:
        return error_response("考试名称不能为空")
    if time_error:
        return time_error

    try:
        with get_db() as db:
            subject = db.execute(
                select(BizSubject).where(
                    BizSubject.subject_id == subject_id,
                    _subject_access_condition(user["user_id"]),
                )
            ).scalar_one_or_none()
            if not subject:
                return error_response("科目不存在或无权访问", code=404, http_status_code=404)

            blank_paper_path = await _save_exam_file(
                blank_paper,
                user["user_id"],
                subject_id,
                "blank_paper",
            )
            answer_key_path = await _save_exam_file(
                answer_key,
                user["user_id"],
                subject_id,
                "answer_key",
            )
            material_path = await _save_exam_material_files(form, user["user_id"], subject_id)

            exam = BizExam(
                subject_id=subject_id,
                exam_name=exam_name,
                exam_time=exam_time,
                answer_key_path=answer_key_path,
                blank_paper_path=blank_paper_path,
                material_path=material_path,
                assignment_strategy=assignment_strategy,
                creator_id=int(user["user_id"]),
            )
            db.add(exam)
            db.commit()
            db.refresh(exam)
            result = _exam_to_dict(exam)
    except SQLAlchemyError as e:
        mcp_logger.error(f"创建考试数据库错误: {str(e)}")
        return error_response(
            f"创建考试数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(result, "考试创建成功", code=0)


async def get_exam(request: Request):
    """获取当前教师创建的单个考试。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)

    if not exam:
        return error_response("考试不存在或无权访问", code=404, http_status_code=404)

    result = _exam_to_dict(exam)
    # 阅卷标准只依赖考试绑定的空白试卷，答卷包是否解析完成不应影响标准配置。
    result["blank_paper_json"] = _bound_exam_blank_paper_json(exam)
    return success_response(result)


async def update_exam(request: Request):
    """修改当前教师创建的考试。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    form = await request.form()
    exam_name = (form.get("exam_name") or "").strip()
    exam_time, time_error = _parse_exam_time(form.get("exam_time") or "")
    blank_paper = form.get("blank_paper")
    answer_key = form.get("answer_key")
    assignment_strategy_value = form.get("assignment_strategy")
    remove_blank_paper = str(form.get("remove_blank_paper") or "").strip().lower() in {"1", "true", "yes"}
    remove_material_folder = str(form.get("remove_material_folder") or "").strip().lower() in {"1", "true", "yes"}

    if not exam_name:
        return error_response("考试名称不能为空")
    if time_error:
        return time_error

    try:
        with get_db() as db:
            exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
            if not exam:
                return error_response("考试不存在或无权修改", code=404, http_status_code=404)
            old_blank_paper_path = exam.blank_paper_path
            if assignment_strategy_value is not None:
                assignment_strategy = normalize_strategy(assignment_strategy_value)
            else:
                assignment_strategy = normalize_strategy(
                    getattr(exam, "assignment_strategy", None),
                    paper_code=None,
                )

            blank_paper_path = await _save_exam_file(
                blank_paper,
                user["user_id"],
                subject_id,
                "blank_paper",
            )
            answer_key_path = await _save_exam_file(
                answer_key,
                user["user_id"],
                subject_id,
                "answer_key",
            )

            exam.exam_name = exam_name
            exam.exam_time = exam_time
            if blank_paper_path:
                exam.blank_paper_path = blank_paper_path
                # 保存名带 uuid，替换必然产生新路径；旧结构缓存随之失效
                exam.blank_paper_json = None
                if old_blank_paper_path and old_blank_paper_path != blank_paper_path:
                    _remove_exam_file(old_blank_paper_path)
            elif remove_blank_paper:
                exam.blank_paper_path = None
                exam.blank_paper_json = None
                _remove_exam_file(old_blank_paper_path)
            if answer_key_path:
                exam.answer_key_path = answer_key_path
            # 素材文件夹：表单携带 material_files 时整体替换（旧目录删除）；
            # 带 remove_material_folder 标志时移除已保存素材；都未携带时保持不变
            material_path = await _save_exam_material_files(form, user["user_id"], subject_id)
            if material_path:
                old_material_path = getattr(exam, "material_path", None)
                exam.material_path = material_path
                if old_material_path and old_material_path != material_path:
                    _remove_exam_material_folder(old_material_path)
            elif remove_material_folder:
                old_material_path = getattr(exam, "material_path", None)
                exam.material_path = None
                _remove_exam_material_folder(old_material_path)
            exam.assignment_strategy = assignment_strategy

            db.commit()
            db.refresh(exam)
            result = _exam_to_dict(exam)
    except SQLAlchemyError as e:
        mcp_logger.error(f"修改考试数据库错误: {str(e)}")
        return error_response(
            f"修改考试数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(result, "考试修改成功", code=0)


async def delete_exam(request: Request):
    """删除当前教师创建的考试。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    try:
        with get_db() as db:
            exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
            if not exam:
                return error_response("考试不存在或无权删除", code=404, http_status_code=404)

            answer_count = db.execute(
                select(func.count(BizAnswerSheet.answer_id)).where(
                    BizAnswerSheet.exam_id == exam_id,
                )
            ).scalar() or 0
            answer_file_count = db.execute(
                select(func.count(BizAnswerFile.id)).where(
                    BizAnswerFile.exam_id == exam_id,
                )
            ).scalar() or 0
            if answer_count > 0 or answer_file_count > 0:
                return error_response(
                    "当前考试已关联答卷，不能删除。请先删除该考试下的试卷包或答卷。",
                    code=400,
                    http_status_code=400,
                )

            package_count = db.execute(
                select(func.count(BizExamPackage.package_id)).where(
                    BizExamPackage.exam_id == exam_id,
                )
            ).scalar() or 0
            local_package_count = db.execute(
                select(func.count(BizLocalExamPackage.local_package_id)).where(
                    BizLocalExamPackage.subject_id == subject_id,
                    BizLocalExamPackage.exam_id == exam_id,
                    _record_access_condition(BizLocalExamPackage, user["user_id"]),
                )
            ).scalar() or 0
            if package_count > 0 or local_package_count > 0:
                return error_response(
                    "当前考试已关联试卷包，不能删除。请先删除该考试下的试卷包。",
                    code=400,
                    http_status_code=400,
                )

            grading_standard_count = db.execute(
                select(func.count(BizExamGradingStandard.standard_id)).where(
                    BizExamGradingStandard.subject_id == subject_id,
                    BizExamGradingStandard.exam_id == exam_id,
                    _record_access_condition(BizExamGradingStandard, user["user_id"]),
                )
            ).scalar() or 0
            local_grading_record_count = db.execute(
                select(func.count(BizLocalGradingRecord.record_id)).where(
                    BizLocalGradingRecord.subject_id == subject_id,
                    BizLocalGradingRecord.exam_id == exam_id,
                    _record_access_condition(BizLocalGradingRecord, user["user_id"]),
                )
            ).scalar() or 0
            grading_template_count = db.execute(
                select(func.count(BizExamGradingTemplate.template_id)).where(
                    BizExamGradingTemplate.subject_id == subject_id,
                    BizExamGradingTemplate.exam_id == exam_id,
                    _record_access_condition(BizExamGradingTemplate, user["user_id"]),
                )
            ).scalar() or 0
            if grading_standard_count > 0 or local_grading_record_count > 0 or grading_template_count > 0:
                return error_response(
                    "当前考试已关联评分数据，不能删除。请先删除该考试下的试卷包或评分记录。",
                    code=400,
                    http_status_code=400,
                )

            db.delete(exam)
            db.commit()
    except IntegrityError as e:
        mcp_logger.error(f"删除考试存在关联数据: {str(e)}")
        return error_response(
            "当前考试仍有关联数据，不能删除。请先删除关联答卷、试卷包或评分数据。",
            code=400,
            http_status_code=400,
        )
    except SQLAlchemyError as e:
        mcp_logger.error(f"删除考试数据库错误: {str(e)}")
        return error_response(
            f"删除考试数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(None, "考试删除成功", code=0)


async def exam_detail(request: Request):
    if request.method == "GET":
        return await get_exam(request)
    if request.method == "PUT":
        return await update_exam(request)
    if request.method == "DELETE":
        return await delete_exam(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)


async def get_latest_grading_standard(request: Request):
    """获取当前考试最新阅卷标准版本。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        standard = db.execute(
            select(BizExamGradingStandard)
            .where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            )
            .order_by(BizExamGradingStandard.version_no.desc(), BizExamGradingStandard.standard_id.desc())
            .limit(1)
        ).scalars().first()
        if standard:
            # 题目版本号与“阅卷标准管理-查看”同一口径：按该考试全部标准版本
            # 链计算每道题的版本号，编辑页不再显示标准行里遗留的旧版本号。
            all_standards = db.execute(
                select(BizExamGradingStandard)
                .where(
                    BizExamGradingStandard.subject_id == subject_id,
                    BizExamGradingStandard.exam_id == exam_id,
                    _record_access_condition(BizExamGradingStandard, user["user_id"]),
                )
                .order_by(BizExamGradingStandard.version_no.asc(), BizExamGradingStandard.standard_id.asc())
            ).scalars().all()
            _resolve_all_standard_items_for_versions(db, all_standards, subject_id, exam_id, user["user_id"])

    return _success_response_with_data(_grading_standard_to_dict(standard) if standard else None)


async def create_grading_standard(request: Request):
    """Create a new exam grading standard snapshot."""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    try:
        data = await request.json()
    except Exception:
        return error_response("invalid grading standard payload", code=400, http_status_code=400)

    standard_items = data.get("standard_items")
    draft = bool(data.get("draft"))
    remark = (data.get("remark") or "").strip() or None
    if not isinstance(standard_items, list) or not standard_items:
        return error_response("at least one grading standard item is required", code=400, http_status_code=400)

    normalized_items = []
    try:
        for index, item in enumerate(standard_items, start=1):
            normalized_items.append(_normalize_standard_item_payload(item, index, allow_incomplete=draft))
    except ValueError as exc:
        return error_response(str(exc), code=400, http_status_code=400)

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("exam not found", code=404, http_status_code=404)

        existing_standards = db.execute(
            select(BizExamGradingStandard).where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            )
        ).scalars().all()
        _migrate_standard_items_if_needed(db, existing_standards)

        # 若内容与最新版本完全一致，则不再生成重复版本，直接沿用最新版本
        latest_existing = max(
            existing_standards,
            key=lambda standard: (int(standard.version_no or 0), int(standard.standard_id or 0)),
            default=None,
        )
        latest_items = []
        if latest_existing is not None:
            # 全版本链解析：题目版本号按考试内全部标准版本链计算。若只解析
            # 最新版本，lookup 会把题目版本号重置为 1，导致内容变化的题目
            # 递增基数错误（永远从 2 开始）。
            all_standards = db.execute(
                select(BizExamGradingStandard)
                .where(
                    BizExamGradingStandard.subject_id == subject_id,
                    BizExamGradingStandard.exam_id == exam_id,
                    _record_access_condition(BizExamGradingStandard, user["user_id"]),
                )
                .order_by(BizExamGradingStandard.version_no.asc(), BizExamGradingStandard.standard_id.asc())
            ).scalars().all()
            _resolve_all_standard_items_for_versions(db, all_standards, subject_id, exam_id, user["user_id"])
            latest_items = getattr(latest_existing, "_resolved_standard_items", None) or []
        _assign_question_versions(normalized_items, latest_items)

        # 结构快照：新增阅卷标准时把空白试卷模板的整套结构完整复制一份
        # 绑定到本标准，之后冻结不再修改（前端增/删/排序只改题目内容层）。
        # 优先级：前端显式传入 > 上一版本的快照（版本迭代沿用）> 当前考试
        # 空白卷结构复制。
        _ensure_grading_standard_structure_column()
        snapshot = data.get("paper_structure_json") if isinstance(data.get("paper_structure_json"), dict) else None
        if snapshot is None and latest_existing is not None:
            inherited = getattr(latest_existing, "paper_structure_json", None)
            if isinstance(inherited, dict) and inherited.get("大题"):
                snapshot = inherited
        if snapshot is None:
            copied = _bound_exam_blank_paper_json(exam)
            if isinstance(copied, dict) and copied.get("大题"):
                snapshot = copied

        if latest_existing is not None and (remark or None) == (latest_existing.remark or None):
            if _standard_items_equivalent(latest_items, normalized_items):
                # 旧版本标准没有结构快照时补一份（沿用当前版本也要绑定结构）
                if snapshot is not None and not getattr(latest_existing, "paper_structure_json", None):
                    latest_existing.paper_structure_json = snapshot
                    db.commit()
                return success_response(_grading_standard_to_dict(latest_existing), message="内容无变化，沿用当前版本")

        max_version = max([int(standard.version_no or 0) for standard in existing_standards] or [0])
        next_version_no = int(max_version) + 1
        for item in normalized_items:
            if not item.get("source_standard_version_no"):
                item["source_standard_version_no"] = next_version_no

        standard = BizExamGradingStandard(
            subject_id=subject_id,
            exam_id=exam_id,
            creator_id=int(user["user_id"]),
            version_no=next_version_no,
            standard_items=[],
            paper_structure_json=snapshot,
            remark=remark,
        )
        db.add(standard)
        db.flush()

        resolved_items = []
        summary_items = []
        for item in normalized_items:
            existing_item = None
            item_id = item.get("item_id")
            if item_id:
                existing_item = db.execute(
                    select(BizExamGradingStandardItem).where(
                        BizExamGradingStandardItem.item_id == item_id,
                        BizExamGradingStandardItem.subject_id == subject_id,
                        BizExamGradingStandardItem.exam_id == exam_id,
                        _record_access_condition(BizExamGradingStandardItem, user["user_id"]),
                        BizExamGradingStandardItem.question_no == item["question_no"],
                        BizExamGradingStandardItem.question_version_no == item["question_version_no"],
                    )
                ).scalar_one_or_none()
            if not existing_item:
                existing_item = db.execute(
                    select(BizExamGradingStandardItem)
                    .where(
                        BizExamGradingStandardItem.subject_id == subject_id,
                        BizExamGradingStandardItem.exam_id == exam_id,
                        _record_access_condition(BizExamGradingStandardItem, user["user_id"]),
                        BizExamGradingStandardItem.question_no == item["question_no"],
                        BizExamGradingStandardItem.question_version_no == item["question_version_no"],
                    )
                    .order_by(BizExamGradingStandardItem.item_id.desc())
                ).scalar_one_or_none()

            if existing_item and not _standard_item_matches_payload(existing_item, item):
                existing_item = None

            if existing_item:
                existing_item.max_score = item.get("max_score")
                existing_item.remark = item.get("remark")
                item_dict = _grading_standard_item_to_dict(existing_item)
            else:
                existing_item = BizExamGradingStandardItem(
                    standard_id=standard.standard_id,
                    subject_id=subject_id,
                    exam_id=exam_id,
                    creator_id=int(user["user_id"]),
                    question_no=item["question_no"],
                    question_type=item["question_type"],
                    mcp_service_id=item["mcp_service_id"],
                    mcp_service_name=item["mcp_service_name"],
                    question_text=item["question_text"],
                    reference_answer=item["reference_answer"],
                    grading_criteria=item["grading_criteria"],
                    question_version_no=item["question_version_no"],
                    source_standard_version_no=item["source_standard_version_no"],
                    mcp_params=item["mcp_params"],
                    max_score=item.get("max_score"),
                    remark=item.get("remark"),
                )
                db.add(existing_item)
                db.flush()
                item_dict = _grading_standard_item_to_dict(existing_item)

            item_dict["source_standard_version_no"] = item_dict.get("source_standard_version_no") or item["source_standard_version_no"]
            resolved_items.append(item_dict)
            summary_items.append({
                "question_no": item_dict["question_no"],
                "item_id": item_dict["item_id"],
                "question_version_no": item_dict["question_version_no"],
                "source_standard_version_no": item_dict.get("source_standard_version_no"),
            })

        standard.standard_items = summary_items
        standard._resolved_standard_items = resolved_items
        db.commit()
        db.refresh(standard)
        standard._resolved_standard_items = resolved_items
        result = _grading_standard_to_dict(standard)

    return success_response(result, message="grading standard saved")

async def list_grading_standard_versions(request: Request):
    """获取考试下所有阅卷标准版本，用于组装阅卷模板。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        standards = db.execute(
            select(BizExamGradingStandard)
            .where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            )
            .order_by(BizExamGradingStandard.version_no.desc(), BizExamGradingStandard.standard_id.desc())
        ).scalars().all()
        _resolve_all_standard_items_for_versions(db, standards, subject_id, exam_id, user["user_id"])

    payload = [_grading_standard_to_dict(standard) for standard in standards]
    # 列表页摘要模式（?summary=1）：剥离题干/参考答案/评分细则长文本与结构
    # 快照，仅保留题号、题型、分值等轻量字段；默认（不带 summary）仍返回
    # 全量字段，标准编辑器与详情弹窗不受影响，详情由前端按需重新拉取。
    if str(request.query_params.get("summary") or "").strip().lower() in {"1", "true", "yes"}:
        summary_text_fields = {"question_text", "reference_answer", "grading_criteria"}
        for standard_payload in payload:
            standard_payload.pop("paper_structure_json", None)
            standard_payload["standard_items"] = [
                {key: value for key, value in item.items() if key not in summary_text_fields}
                for item in standard_payload.get("standard_items") or []
            ]
    return success_response(payload)


async def update_grading_standard(request: Request):
    """Update one complete grading-standard version without creating a new version."""
    user, error = _current_teacher(request)
    if error:
        return error
    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    try:
        standard_id = int(request.path_params["standard_id"])
        data = await request.json()
    except (KeyError, TypeError, ValueError):
        return error_response("阅卷标准ID不正确", code=400, http_status_code=400)
    except Exception:
        return error_response("阅卷标准内容格式不正确", code=400, http_status_code=400)

    standard_items = data.get("standard_items")
    if not isinstance(standard_items, list) or not standard_items:
        return error_response("至少需要一道阅卷标准题目", code=400, http_status_code=400)
    try:
        normalized_items = [_normalize_standard_item_payload(item, index) for index, item in enumerate(standard_items, 1)]
    except ValueError as exc:
        return error_response(str(exc), code=400, http_status_code=400)

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)
        standard = db.execute(select(BizExamGradingStandard).where(
            BizExamGradingStandard.standard_id == standard_id,
            BizExamGradingStandard.subject_id == subject_id,
            BizExamGradingStandard.exam_id == exam_id,
            _record_access_condition(BizExamGradingStandard, user["user_id"]),
        )).scalar_one_or_none()
        if not standard:
            return error_response("阅卷标准不存在或无权修改", code=404, http_status_code=404)

        # 覆盖保存（版本不变）时同样吸收教师修改后的结构快照：
        # 加题/改题干要同步进快照，答案抽取/试阅/评阅等下游页面以快照为结构来源
        _ensure_grading_standard_structure_column()
        snapshot = data.get("paper_structure_json") if isinstance(data.get("paper_structure_json"), dict) else None
        if snapshot is not None and snapshot.get("大题"):
            standard.paper_structure_json = snapshot

        current_items = db.execute(select(BizExamGradingStandardItem).where(
            BizExamGradingStandardItem.standard_id == standard_id,
            BizExamGradingStandardItem.subject_id == subject_id,
            BizExamGradingStandardItem.exam_id == exam_id,
            _record_access_condition(BizExamGradingStandardItem, user["user_id"]),
        )).scalars().all()
        current_by_id = {item.item_id: item for item in current_items}
        current_by_question = {item.question_no: item for item in current_items}
        keep_ids = set()
        summaries = []
        resolved = []
        for item in normalized_items:
            row = current_by_id.get(item.get("item_id")) or current_by_question.get(item["question_no"])
            if row:
                row.question_no = item["question_no"]
                row.question_type = item["question_type"]
                row.mcp_service_id = item["mcp_service_id"]
                row.mcp_service_name = item["mcp_service_name"]
                row.question_text = item["question_text"]
                row.reference_answer = item["reference_answer"]
                row.grading_criteria = item["grading_criteria"]
                row.question_version_no = item["question_version_no"]
                row.source_standard_version_no = standard.version_no
                row.mcp_params = item["mcp_params"]
                row.max_score = item["max_score"]
                row.remark = item["remark"]
            else:
                row = BizExamGradingStandardItem(
                    standard_id=standard_id, subject_id=subject_id, exam_id=exam_id,
                    creator_id=int(user["user_id"]), question_no=item["question_no"],
                    question_type=item["question_type"], mcp_service_id=item["mcp_service_id"],
                    mcp_service_name=item["mcp_service_name"], question_text=item["question_text"],
                    reference_answer=item["reference_answer"], grading_criteria=item["grading_criteria"],
                    question_version_no=item["question_version_no"], source_standard_version_no=standard.version_no,
                    mcp_params=item["mcp_params"], max_score=item["max_score"], remark=item["remark"],
                )
                db.add(row)
                db.flush()
            keep_ids.add(row.item_id)
            item_data = _grading_standard_item_to_dict(row)
            summaries.append({"question_no": row.question_no, "item_id": row.item_id,
                              "question_version_no": row.question_version_no,
                              "source_standard_version_no": row.source_standard_version_no})
            resolved.append(item_data)
        for item in current_items:
            if item.item_id not in keep_ids:
                db.delete(item)
        standard.standard_items = summaries
        standard._resolved_standard_items = resolved
        db.commit()
        db.refresh(standard)
        standard._resolved_standard_items = resolved
        result = _grading_standard_to_dict(standard)
    return success_response(result, message="阅卷标准已更新", code=0)


async def delete_grading_standard(request: Request):
    """Delete one complete standard version when no grading data depends on it.

    ?cascade=true：按考试级联删除全部标准版本。各版本的题目行是独立存储的，
    “复用”只是 item_id 值层面的共享——单版本删除会因共享 item 被拒，而版本链
    互相复用时谁也删不掉（死锁）。级联模式跳过该校验并清理该考试下的全部版本，
    但仍受两道保护：
    1. 任一待删版本存在阅卷记录 → 拒绝并列出版本（阅卷数据不静默清除）；
    2. 教师自建模板引用待删版本 → 拒绝并列出模板；系统模板
       （__system_standard_*，创建任务时的内部兼容数据，按需自动重建）
       随标准一并清理——单版本删除遇到系统模板引用时同样自动清理，
       避免“请先删除相关模板”对教师成为死胡同。
    """
    user, error = _current_teacher(request)
    if error:
        return error
    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    try:
        standard_id = int(request.path_params["standard_id"])
    except (KeyError, TypeError, ValueError):
        return error_response("阅卷标准ID不正确", code=400, http_status_code=400)
    cascade = str(request.query_params.get("cascade") or "").strip().lower() in {"1", "true", "yes"}

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)
        standard = db.execute(select(BizExamGradingStandard).where(
            BizExamGradingStandard.standard_id == standard_id,
            BizExamGradingStandard.subject_id == subject_id,
            BizExamGradingStandard.exam_id == exam_id,
            _record_access_condition(BizExamGradingStandard, user["user_id"]),
        )).scalar_one_or_none()
        if not standard:
            return error_response("阅卷标准不存在或无权删除", code=404, http_status_code=404)

        # 级联模式：待删集合 = 该考试下全部标准版本；否则仅目标版本
        targets = [standard]
        if cascade:
            targets = db.execute(select(BizExamGradingStandard).where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            ).order_by(BizExamGradingStandard.version_no.desc())).scalars().all()

        # 阅卷记录检查：任何待删版本有记录都拒绝，阅卷数据不做静默清除
        blocked_records = []
        for target in targets:
            if db.execute(select(BizLocalGradingRecord.record_id).where(
                BizLocalGradingRecord.standard_id == target.standard_id
            ).limit(1)).first():
                blocked_records.append(target)
        if blocked_records:
            detail = "、".join(f"V{int(target.version_no or 0)}(ID {target.standard_id})" for target in blocked_records)
            return error_response(f"以下标准版本已有阅卷记录，不能删除：{detail}", code=409, http_status_code=409)

        # 模板检查：系统模板（__system_standard_*）随标准自动清理；
        # 教师自建模板引用待删版本时拒绝并列出模板名
        templates = db.execute(select(BizExamGradingTemplate).where(
            BizExamGradingTemplate.subject_id == subject_id,
            BizExamGradingTemplate.exam_id == exam_id,
            _record_access_condition(BizExamGradingTemplate, user["user_id"]),
        )).scalars().all()
        target_ids = {int(target.standard_id) for target in targets}
        system_templates = []
        blocked_templates = []
        for template in templates:
            referenced = any(int(item.get("standard_id") or 0) in target_ids
                             for item in _ensure_list_payload(template.template_items) if isinstance(item, dict))
            if not referenced:
                continue
            if str(template.template_name or "").startswith("__system_standard_"):
                system_templates.append(template)
            else:
                blocked_templates.append(template)
        if blocked_templates:
            detail = "、".join(str(template.template_name) for template in blocked_templates)
            return error_response(f"以下阅卷模板引用了待删标准，请先删除相关模板：{detail}", code=409, http_status_code=409)

        # item 复用校验：仅单版本删除保留。级联模式连全部版本一起删，不存在复用问题
        if not cascade:
            item_ids = {int(item.get("item_id")) for item in _ensure_list_payload(standard.standard_items)
                        if isinstance(item, dict) and item.get("item_id")}
            other_standards = db.execute(select(BizExamGradingStandard).where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
                BizExamGradingStandard.standard_id != standard_id,
            )).scalars().all()
            if any(any(int(item.get("item_id") or 0) in item_ids for item in _ensure_list_payload(other.standard_items) if isinstance(item, dict)) for other in other_standards):
                return error_response("该标准题目已被其他版本复用，不能删除此版本", code=409, http_status_code=409)

        # 题目行必须先于标准行删除：两个模型之间没有 relationship 声明，
        # SQLAlchemy 不会按外键拓扑排序，直接 db.delete 会先发标准行的
        # DELETE 触发外键 1451（题目表引用 standard_id）。这里用批量
        # DELETE 语句立即执行题目行删除，再删标准行；系统模板一并清理。
        # 响应值在 commit 前捕获（commit 会过期 ORM 实例）。
        deleted_template_ids = [int(template.template_id) for template in system_templates]
        for template in system_templates:
            db.delete(template)
        deleted_standard_ids = []
        for target in targets:
            db.execute(delete(BizExamGradingStandardItem).where(
                BizExamGradingStandardItem.standard_id == target.standard_id,
                BizExamGradingStandardItem.subject_id == subject_id,
                BizExamGradingStandardItem.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandardItem, user["user_id"]),
            ))
            db.delete(target)
            deleted_standard_ids.append(int(target.standard_id))
        db.commit()
    message = f"阅卷标准已级联删除（共 {len(deleted_standard_ids)} 个版本）" if cascade else "阅卷标准已删除"
    return success_response({
        "standard_id": standard_id,
        "cascade": cascade,
        "deleted_standard_ids": deleted_standard_ids,
        "deleted_template_ids": deleted_template_ids,
    }, message=message, code=0)


async def list_grading_templates(request: Request):
    """获取当前考试已组装的阅卷模板。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        templates = db.execute(
            select(BizExamGradingTemplate)
            .where(
                BizExamGradingTemplate.subject_id == subject_id,
                BizExamGradingTemplate.exam_id == exam_id,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )
            .order_by(BizExamGradingTemplate.created_at.desc(), BizExamGradingTemplate.template_id.desc())
        ).scalars().all()
        standards = db.execute(
            select(BizExamGradingStandard)
            .where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            )
        ).scalars().all()
        _resolve_all_standard_items_for_versions(db, standards, subject_id, exam_id, user["user_id"])

    return success_response(_fill_template_question_versions(templates, standards))

async def create_grading_template(request: Request):
    """选择各题阅卷标准版本并组装成考试阅卷模板。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    try:
        data = await request.json()
    except Exception:
        return error_response("阅卷模板数据格式不正确", code=400, http_status_code=400)

    template_name = str(data.get("template_name") or "科目考试阅卷模板").strip() or "科目考试阅卷模板"
    description = str(data.get("description") or "").strip() or None
    template_items = data.get("template_items")
    if not isinstance(template_items, list) or not template_items:
        return error_response("请至少选择一条题目评阅标准", code=400, http_status_code=400)

    normalized_requests = []
    seen_questions = set()
    standard_ids = set()
    for index, item in enumerate(template_items, start=1):
        if not isinstance(item, dict):
            return error_response(f"第 {index} 条模板明细格式不正确", code=400, http_status_code=400)
        question_no = str(item.get("question_no") or "").strip()
        standard_id = _to_int_or_none(item.get("standard_id"))
        item_id = _to_int_or_none(item.get("item_id"))
        if not question_no:
            return error_response(f"第 {index} 条模板明细缺少试题号", code=400, http_status_code=400)
        if not standard_id:
            return error_response(f"第 {index} 条模板明细缺少阅卷标准版本", code=400, http_status_code=400)
        if question_no in seen_questions:
            return error_response(f"试题 {question_no} 重复选择", code=400, http_status_code=400)
        seen_questions.add(question_no)
        standard_ids.add(standard_id)
        normalized_requests.append({"question_no": question_no, "standard_id": standard_id, "item_id": item_id})

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        standards = db.execute(
            select(BizExamGradingStandard).where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
                BizExamGradingStandard.standard_id.in_(standard_ids),
            )
        ).scalars().all()
        _resolve_all_standard_items_for_versions(db, standards, subject_id, exam_id, user["user_id"])
        if len(standards) != len(standard_ids):
            return error_response("存在无效的阅卷标准版本", code=400, http_status_code=400)

        standard_map = {standard.standard_id: standard for standard in standards}
        item_index = _build_standard_item_index(standards)
        normalized_items = []
        for request_item in normalized_requests:
            standard_id = request_item["standard_id"]
            question_no = request_item["question_no"]
            item_id = request_item.get("item_id")
            standard = standard_map[standard_id]
            standard_item = None
            if item_id:
                standard_item = next(
                    (
                        item for item in _standard_items_for_standard(standard)
                        if _to_int_or_none(item.get("item_id")) == item_id
                    ),
                    None,
                )
            if not standard_item:
                standard_item = item_index.get((standard_id, question_no))
            if not standard_item:
                return error_response(
                    f"V{standard.version_no} 中未找到试题 {question_no} 的评阅标准",
                    code=400,
                    http_status_code=400,
                )
            normalized_items.append({
                "question_no": question_no,
                "standard_id": standard.standard_id,
                "standard_version_no": standard.version_no,
                "question_version_no": standard_item.get("question_version_no") or 1,
                "standard_item": standard_item,
            })

        template = BizExamGradingTemplate(
            subject_id=subject_id,
            exam_id=exam_id,
            creator_id=int(user["user_id"]),
            template_name=template_name,
            description=description,
            template_items=normalized_items,
        )
        db.add(template)
        db.commit()
        db.refresh(template)
        result = _grading_template_to_dict(template)

    return success_response(result, message="科目考试阅卷模板保存成功", code=0)


async def update_grading_template(request: Request):
    """更新教师已组装的阅卷模板，不创建新的模板记录。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    try:
        template_id = int(request.path_params["template_id"])
        data = await request.json()
    except (KeyError, TypeError, ValueError):
        return error_response("阅卷模板ID或数据格式不正确", code=400, http_status_code=400)
    except Exception:
        return error_response("阅卷模板数据格式不正确", code=400, http_status_code=400)

    template_name = str(data.get("template_name") or "科目考试阅卷模板").strip() or "科目考试阅卷模板"
    description = str(data.get("description") or "").strip() or None
    template_items = data.get("template_items")
    if not isinstance(template_items, list) or not template_items:
        return error_response("请至少选择一条题目评阅标准", code=400, http_status_code=400)

    normalized_requests = []
    seen_questions = set()
    standard_ids = set()
    for index, item in enumerate(template_items, start=1):
        if not isinstance(item, dict):
            return error_response(f"第 {index} 条模板明细格式不正确", code=400, http_status_code=400)
        question_no = str(item.get("question_no") or "").strip()
        standard_id = _to_int_or_none(item.get("standard_id"))
        item_id = _to_int_or_none(item.get("item_id"))
        if not question_no:
            return error_response(f"第 {index} 条模板明细缺少试题号", code=400, http_status_code=400)
        if not standard_id:
            return error_response(f"第 {index} 条模板明细缺少阅卷标准版本", code=400, http_status_code=400)
        if question_no in seen_questions:
            return error_response(f"试题 {question_no} 重复选择", code=400, http_status_code=400)
        seen_questions.add(question_no)
        standard_ids.add(standard_id)
        normalized_requests.append({"question_no": question_no, "standard_id": standard_id, "item_id": item_id})

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        template = db.execute(
            select(BizExamGradingTemplate).where(
                BizExamGradingTemplate.template_id == template_id,
                BizExamGradingTemplate.subject_id == subject_id,
                BizExamGradingTemplate.exam_id == exam_id,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )
        ).scalar_one_or_none()
        if not template:
            return error_response("阅卷模板不存在或无权编辑", code=404, http_status_code=404)

        standards = db.execute(
            select(BizExamGradingStandard).where(
                BizExamGradingStandard.subject_id == subject_id,
                BizExamGradingStandard.exam_id == exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
                BizExamGradingStandard.standard_id.in_(standard_ids),
            )
        ).scalars().all()
        _resolve_all_standard_items_for_versions(db, standards, subject_id, exam_id, user["user_id"])
        if len(standards) != len(standard_ids):
            return error_response("存在无效的阅卷标准版本", code=400, http_status_code=400)

        standard_map = {standard.standard_id: standard for standard in standards}
        item_index = _build_standard_item_index(standards)
        normalized_items = []
        for request_item in normalized_requests:
            standard_id = request_item["standard_id"]
            question_no = request_item["question_no"]
            item_id = request_item.get("item_id")
            standard = standard_map[standard_id]
            standard_item = None
            if item_id:
                standard_item = next(
                    (
                        item for item in _standard_items_for_standard(standard)
                        if _to_int_or_none(item.get("item_id")) == item_id
                    ),
                    None,
                )
            if not standard_item:
                standard_item = item_index.get((standard_id, question_no))
            if not standard_item:
                return error_response(
                    f"V{standard.version_no} 中未找到试题 {question_no} 的评阅标准",
                    code=400,
                    http_status_code=400,
                )
            normalized_items.append({
                "question_no": question_no,
                "standard_id": standard.standard_id,
                "standard_version_no": standard.version_no,
                "question_version_no": standard_item.get("question_version_no") or 1,
                "standard_item": standard_item,
            })

        template.template_name = template_name
        template.description = description
        template.template_items = normalized_items
        db.commit()
        db.refresh(template)
        result = _grading_template_to_dict(template)

    return success_response(result, message="科目考试阅卷模板更新成功", code=0)


async def delete_grading_template(request: Request):
    """删除教师已组装的阅卷模板。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    try:
        template_id = int(request.path_params["template_id"])
    except (KeyError, TypeError, ValueError):
        return error_response("阅卷模板ID不正确", code=400, http_status_code=400)

    try:
        with get_db() as db:
            exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
            if not exam:
                return error_response("考试不存在或无权访问", code=404, http_status_code=404)

            template = db.execute(
                select(BizExamGradingTemplate).where(
                    BizExamGradingTemplate.template_id == template_id,
                    BizExamGradingTemplate.subject_id == subject_id,
                    BizExamGradingTemplate.exam_id == exam_id,
                    _record_access_condition(BizExamGradingTemplate, user["user_id"]),
                )
            ).scalar_one_or_none()
            if not template:
                return error_response("阅卷模板不存在或无权删除", code=404, http_status_code=404)

            db.delete(template)
            db.commit()
    except SQLAlchemyError as exc:
        mcp_logger.error(f"删除阅卷模板失败: {str(exc)}")
        return error_response(f"删除阅卷模板失败: {str(exc)}", code=500, http_status_code=500)

    return success_response({"template_id": template_id}, message="阅卷模板已删除", code=0)


async def copy_grading_template(request: Request):
    """将一场考试的阅卷模板复制到同科目下另一场考试。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    try:
        template_id = int(request.path_params["template_id"])
    except (KeyError, TypeError, ValueError):
        return error_response("阅卷模板ID不正确", code=400, http_status_code=400)

    try:
        data = await request.json()
    except Exception:
        return error_response("请求体格式不正确", code=400, http_status_code=400)

    target_exam_id = _to_int_or_none(data.get("target_exam_id"))
    if not target_exam_id:
        return error_response("目标考试ID不能为空", code=400, http_status_code=400)
    if target_exam_id == exam_id:
        return error_response("目标考试与源考试相同", code=400, http_status_code=400)

    template_name = str(data.get("template_name") or "").strip() or None

    try:
        with get_db() as db:
            source_exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
            if not source_exam:
                return error_response("源考试不存在或无权访问", code=404, http_status_code=404)

            source_template = db.execute(
                select(BizExamGradingTemplate).where(
                    BizExamGradingTemplate.template_id == template_id,
                    BizExamGradingTemplate.subject_id == subject_id,
                    BizExamGradingTemplate.exam_id == exam_id,
                    _record_access_condition(BizExamGradingTemplate, user["user_id"]),
                )
            ).scalar_one_or_none()
            if not source_template:
                return error_response("源阅卷模板不存在或无权访问", code=404, http_status_code=404)

            target_exam = await _get_owned_exam(db, user["user_id"], subject_id, target_exam_id)
            if not target_exam:
                return error_response("目标考试不存在或无权访问", code=404, http_status_code=404)

            # 加载目标考试下的所有标准，按 question_no 分组，每组取最新版本
            target_standards = db.execute(
                select(BizExamGradingStandard).where(
                    BizExamGradingStandard.subject_id == subject_id,
                    BizExamGradingStandard.exam_id == target_exam_id,
                    _record_access_condition(BizExamGradingStandard, user["user_id"]),
                )
            ).scalars().all()
            _resolve_all_standard_items_for_versions(
                db, target_standards, subject_id, target_exam_id, user["user_id"]
            )

            latest_by_question = {}
            for std in target_standards:
                items = _standard_items_for_standard(std)
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    qno = str(item.get("question_no") or "").strip()
                    if not qno:
                        continue
                    current = latest_by_question.get(qno)
                    if current is None or int(std.version_no or 0) > int(current[0] or 0):
                        latest_by_question[qno] = (int(std.version_no or 0), std, item)

            source_items = source_template.template_items or []
            if isinstance(source_items, str):
                try:
                    source_items = json.loads(source_items)
                except Exception:
                    source_items = []

            missing = []
            new_items = []
            for item in source_items:
                if not isinstance(item, dict):
                    continue
                qno = str(item.get("question_no") or "").strip()
                if not qno:
                    continue
                mapped = latest_by_question.get(qno)
                if not mapped:
                    missing.append(qno)
                    continue
                _, std, std_item = mapped
                new_items.append({
                    "question_no": qno,
                    "standard_id": std.standard_id,
                    "standard_version_no": std.version_no,
                    "question_version_no": std_item.get("question_version_no") or 1,
                    "standard_item": std_item,
                })

            if missing:
                return error_response(
                    f"目标考试缺少题号 {', '.join(missing)} 的评分标准，请先为目标考试配置阅卷标准",
                    code=400,
                    http_status_code=400,
                )

            final_name = template_name or f"{source_template.template_name}（副本）"
            new_template = BizExamGradingTemplate(
                subject_id=subject_id,
                exam_id=target_exam_id,
                creator_id=int(user["user_id"]),
                template_name=final_name,
                description=source_template.description,
                template_items=new_items,
            )
            db.add(new_template)
            db.commit()
            db.refresh(new_template)
            result = _grading_template_to_dict(new_template)
    except SQLAlchemyError as exc:
        mcp_logger.error(f"复制阅卷模板失败: {str(exc)}")
        return error_response(f"复制阅卷模板失败: {str(exc)}", code=500, http_status_code=500)

    return success_response(result, message="阅卷模板已复制", code=0)


async def grading_tasks(request: Request):
    """读取或创建阅卷任务；评分结果仍写入既有本地阅卷记录。"""
    user, error = _current_teacher(request)
    if error:
        return error

    _ensure_local_package_schema()
    _ensure_grading_task_schema()

    if request.method == "GET":
        with get_db() as db:
            rows = db.execute(
                # 列表只需要轻量摘要字段。不能直接 select
                # BizLocalExamPackage：其中包含 parsed_students、file_manifest
                # 等大 JSON，配合排序会触发 MySQL 1038 Out of sort memory。
                select(
                    BizExamGradingTask,
                    BizLocalExamPackage.local_package_id,
                    BizLocalExamPackage.package_name,
                    BizLocalExamPackage.student_count,
                    BizLocalExamPackage.package_fingerprint,
                    BizExam.id,
                    BizExam.exam_name,
                    BizSubject.subject_id,
                    BizSubject.subject_no,
                    BizSubject.subject_name,
                    BizExamGradingTemplate.template_id,
                    BizExamGradingTemplate.template_name,
                    BizExamGradingTemplate.template_items,
                    BizExamGradingStandard.version_no,
                )
                .join(BizLocalExamPackage, BizLocalExamPackage.local_package_id == BizExamGradingTask.local_package_id)
                .join(BizExam, BizExam.id == BizExamGradingTask.exam_id)
                .join(BizSubject, BizSubject.subject_id == BizExamGradingTask.subject_id)
                .join(BizExamGradingTemplate, BizExamGradingTemplate.template_id == BizExamGradingTask.template_id)
                .outerjoin(BizExamGradingStandard, BizExamGradingStandard.standard_id == BizExamGradingTask.standard_id)
                .where(_record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id))
                .order_by(BizExamGradingTask.created_at.desc(), BizExamGradingTask.task_id.desc())
            ).all()
            _ensure_grading_task_list_indexes()
            # 批量聚合预取：原先每个任务在循环内各发 2~3 条查询（评分记录
            # GROUP BY 计数、DISTINCT 全量拉取、考生归属计数），任务多时单
            # 请求纯 SQL 就要秒级。这里合并为 3 条按包聚合的查询一次取回，
            # 循环内的覆盖匹配逻辑保持不变。
            package_ids = sorted({row[1] for row in rows if row[1] is not None})
            result_counts_by_package: dict = {}
            formal_record_rows_by_package: dict = {}
            assignment_counts_by_package: dict = {}
            if package_ids:
                counts_rows = db.execute(
                    select(
                        BizLocalGradingRecord.local_package_id,
                        BizLocalGradingRecord.is_trial,
                        func.count(BizLocalGradingRecord.record_id),
                    ).where(
                        BizLocalGradingRecord.local_package_id.in_(package_ids),
                    ).group_by(
                        BizLocalGradingRecord.local_package_id,
                        BizLocalGradingRecord.is_trial,
                    )
                ).all()
                for record_package_id, record_is_trial, record_count in counts_rows:
                    result_counts_by_package.setdefault(record_package_id, {})[record_is_trial] = int(record_count)
                # 正式评分记录 (学号, 题号)：聚合为每包一条 GROUP_CONCAT 串，
                # 把约 3 万行的行级传输压缩为每包一个字符串；\x1e 分隔条目、
                # \x1f 分隔学号与题号（两个控制字符不会出现在学号/题号中）。
                # student_no/question_no 均为非空列，CONCAT_WS 不会丢对。
                # 32MB 上限约为 200 万对记录，远超当前规模（约 3 万对）。
                db.execute(text("SET SESSION group_concat_max_len = 33554432"))
                pair_rows = db.execute(
                    select(
                        BizLocalGradingRecord.local_package_id,
                        mysql_group_concat(
                            func.concat_ws("\x1f", BizLocalGradingRecord.student_no, BizLocalGradingRecord.question_no),
                            separator="\x1e",
                        ),
                    ).where(
                        BizLocalGradingRecord.local_package_id.in_(package_ids),
                        _record_access_condition(BizLocalGradingRecord, user["user_id"]),
                        BizLocalGradingRecord.is_trial.is_(False),
                    ).group_by(BizLocalGradingRecord.local_package_id)
                ).all()
                for record_package_id, pairs_blob in pair_rows:
                    pairs = []
                    if pairs_blob:
                        for chunk in str(pairs_blob).split("\x1e"):
                            if chunk:
                                pairs.append(tuple(chunk.split("\x1f", 1)))
                    formal_record_rows_by_package[record_package_id] = pairs
                assignment_rows = db.execute(
                    select(
                        BizCandidateAssignment.local_package_id,
                        func.count(BizCandidateAssignment.assignment_id),
                    ).where(
                        BizCandidateAssignment.local_package_id.in_(package_ids),
                        BizCandidateAssignment.status.in_(("success", "partial")),
                    ).group_by(BizCandidateAssignment.local_package_id)
                ).all()
                for assignment_package_id, assignment_count_value in assignment_rows:
                    assignment_counts_by_package[assignment_package_id] = int(assignment_count_value)
            result = []
            for (
                task,
                package_id,
                package_name,
                student_count,
                package_fingerprint,
                exam_id,
                exam_name,
                subject_id,
                subject_no,
                subject_name,
                template_id,
                template_name,
                template_items_value,
                standard_version_no,
            ) in rows:
                template_items = _ensure_list_payload(template_items_value)
                # 考生归属计数与有效考生数：取批量聚合结果（语义与
                # _effective_local_package_student_count 一致，该函数仍供其他接口使用）
                assignment_count = assignment_counts_by_package.get(package_id, 0)
                try:
                    stored_student_count = max(0, int(student_count or 0))
                except (TypeError, ValueError):
                    stored_student_count = 0
                effective_student_count = assignment_count if assignment_count > 0 else stored_student_count
                question_nos = sorted({
                    str(item.get("question_no") or "").strip()
                    for item in template_items
                    if isinstance(item, dict) and str(item.get("question_no") or "").strip()
                })
                completed_student_nos = []
                graded_question_count = 0
                result_counts = result_counts_by_package.get(package_id, {})
                if question_nos:
                    # 进度只看考生是否评完，不按阅卷标准过滤：切换标准后，
                    # 重评的题覆盖原记录、未重评的保留原进度。"必须完成"的
                    # 题号只统计已经产生过评分记录的
                    # 题目——背景资料等永远无记录的子题不阻塞考生完成判定。
                    # 有评分记录但分数为空的题（评分失败待人工录入）计入进度。
                    # 题号口径兼容：同一道题在评分记录里可能存成标准项的
                    # 题号本身、大题号 N（整题记录）或历史小题号 N.1
                    # （标准项 1 ← 记录 1.1），按覆盖规则归一后再判断——
                    # 只要每位考生对所有"有评分记录"的题都有记录即算完成。
                    formal_record_rows = formal_record_rows_by_package.get(package_id, [])

                    def _record_covers_standard_question(record_no: str, standard_no: str) -> bool:
                        record_no = (record_no or "").strip()
                        standard_no = (standard_no or "").strip()
                        if not record_no or not standard_no:
                            return False
                        if record_no == standard_no:
                            return True
                        # 大题级整题记录覆盖其下小题（标准项 4.1/4.2 ← 记录 4）
                        if standard_no.startswith(f"{record_no}."):
                            return True
                        # 历史口径：无小题大题的记录按 N.1 保存（标准项 1 ← 记录 1.1）
                        return record_no.startswith(f"{standard_no}.")

                    students_with_records = {row[0] for row in formal_record_rows}
                    covered_students_by_question = {
                        standard_no: {
                            student_no for student_no, record_no in formal_record_rows
                            if _record_covers_standard_question(record_no, standard_no)
                        }
                        for standard_no in question_nos
                    }
                    required_question_nos = [
                        standard_no for standard_no in question_nos
                        if covered_students_by_question[standard_no]
                    ]
                    graded_question_count = sum(
                        len(covered_students_by_question[standard_no])
                        for standard_no in required_question_nos
                    )
                    completed_student_nos = [
                        student_no for student_no in sorted(students_with_records)
                        if required_question_nos and all(
                            student_no in covered_students_by_question[standard_no]
                            for standard_no in required_question_nos
                        )
                    ]
                result.append({
                    "task_id": task.task_id,
                    "subject_id": subject_id,
                    "subject_no": subject_no,
                    "subject_name": subject_name,
                    "exam_id": exam_id,
                    "exam_name": exam_name,
                    "local_package_id": package_id,
                    "package_name": _display_parsed_package_name(package_name, getattr(task, "created_at", None)),
                    "student_count": effective_student_count,
                    "package_fingerprint": package_fingerprint,
                    "standard_id": task.standard_id,
                    "standard_version_no": standard_version_no,
                    "template_id": task.template_id or template_id,
                    "template_name": template_name,
                    "template_items": template_items,
                    "completed_count": min(effective_student_count, len(completed_student_nos)),
                    "completed_student_nos": completed_student_nos,
                    "graded_question_count": graded_question_count,
                    "trial_result_count": int(result_counts.get(True, 0)),
                    "formal_result_count": int(result_counts.get(False, 0)),
                    "total_question_count": effective_student_count * len(question_nos),
                    "created_at": task.created_at.strftime("%Y-%m-%d %H:%M:%S") if task.created_at else None,
                })
        return success_response(result)

    if request.method == "DELETE":
        try:
            task_id = int(request.path_params.get("task_id"))
        except (TypeError, ValueError):
            return error_response("阅卷任务ID不正确", code=400, http_status_code=400)
        try:
            with get_db() as db:
                task = db.execute(
                    select(BizExamGradingTask).where(
                        BizExamGradingTask.task_id == task_id,
                        _record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id),
                    )
                ).scalar_one_or_none()
                if not task:
                    return error_response("阅卷任务不存在或无权删除", code=404, http_status_code=404)
                # 试阅和正式评阅结果都按本地试卷包归属，删除任务时一并清理。
                db.execute(
                    BizLocalGradingRecord.__table__.delete().where(
                        BizLocalGradingRecord.local_package_id == task.local_package_id,
                        BizLocalGradingRecord.subject_id == task.subject_id,
                        BizLocalGradingRecord.exam_id == task.exam_id,
                        BizLocalGradingRecord.standard_id == task.standard_id,
                    )
                )
                db.delete(task)
                db.commit()
        except SQLAlchemyError as exc:
            mcp_logger.error(f"删除阅卷任务失败: {str(exc)}")
            return error_response(f"删除阅卷任务失败: {str(exc)}", code=500, http_status_code=500)
        return success_response(None, message="阅卷任务及其试阅、正式评阅结果已删除", code=0)

    if request.method == "PUT":
        # 切换任务绑定的阅卷标准：后续评分按新标准执行。已产生的评阅记录
        # 保留在原标准下（不静默清除），任务进度改为按新标准统计。
        try:
            task_id = int(request.path_params.get("task_id"))
        except (TypeError, ValueError):
            return error_response("阅卷任务ID不正确", code=400, http_status_code=400)
        try:
            data = await request.json()
            new_standard_id = int(data.get("standard_id"))
        except (TypeError, ValueError, AttributeError):
            return error_response("请选择要切换的阅卷标准", code=400, http_status_code=400)

        with get_db() as db:
            task = db.execute(select(BizExamGradingTask).where(
                BizExamGradingTask.task_id == task_id,
                _record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id),
            )).scalar_one_or_none()
            if not task:
                return error_response("阅卷任务不存在或无权访问", code=404, http_status_code=404)
            if int(task.standard_id or 0) == new_standard_id:
                return success_response({"task_id": task.task_id, "standard_id": task.standard_id}, message="阅卷任务已使用该标准", code=0)
            standard = db.execute(select(BizExamGradingStandard).where(
                BizExamGradingStandard.standard_id == new_standard_id,
                BizExamGradingStandard.subject_id == task.subject_id,
                BizExamGradingStandard.exam_id == task.exam_id,
                _record_access_condition(BizExamGradingStandard, user["user_id"]),
            )).scalar_one_or_none()
            if not standard:
                return error_response("阅卷标准不存在或无权访问", code=404, http_status_code=404)
            # 同一试卷包 + 同一标准只允许一个任务（见任务表唯一索引）：
            # 若已存在使用目标标准的任务，切换会造成重复，直接拒绝。
            duplicate_task = db.execute(select(BizExamGradingTask.task_id).where(
                _record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id),
                BizExamGradingTask.local_package_id == task.local_package_id,
                BizExamGradingTask.standard_id == new_standard_id,
                BizExamGradingTask.task_id != task.task_id,
            )).scalar_one_or_none()
            if duplicate_task:
                return error_response("该试卷包已存在使用此阅卷标准的任务，不能重复切换", code=409, http_status_code=409)
            # 换绑任务内部兼容的系统模板（__system_standard_*，与创建任务同一套
            # 生成/复用逻辑），模板明细携带每题绑定的标准条目。
            system_template_name = f"__system_standard_{standard.standard_id}"
            template = db.execute(select(BizExamGradingTemplate).where(
                BizExamGradingTemplate.subject_id == task.subject_id,
                BizExamGradingTemplate.exam_id == task.exam_id,
                BizExamGradingTemplate.template_name == system_template_name,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )).scalar_one_or_none()
            standard_items = _standard_items_for_standard(standard)
            template_items = []
            for item in standard_items:
                if not isinstance(item, dict):
                    continue
                question_no = str(item.get("question_no") or "").strip()
                if not question_no:
                    continue
                template_items.append({
                    "question_no": question_no,
                    "standard_id": standard.standard_id,
                    "standard_version_no": standard.version_no,
                    "question_version_no": item.get("question_version_no") or 1,
                    "standard_item": item,
                })
            if not template_items:
                return error_response("当前阅卷标准没有可评阅的题目", code=400, http_status_code=400)
            if template is None:
                template = BizExamGradingTemplate(
                    subject_id=task.subject_id,
                    exam_id=task.exam_id,
                    creator_id=int(user["user_id"]),
                    template_name=system_template_name,
                    description="系统根据当前阅卷标准自动生成",
                    template_items=template_items,
                )
                db.add(template)
                db.flush()
            else:
                template.template_items = template_items
            previous_standard_id = int(task.standard_id or 0)
            task.standard_id = standard.standard_id
            task.template_id = template.template_id
            # 响应值必须在 commit 前捕获：commit 会过期 ORM 实例，
            # 会话关闭后再读属性会抛 DetachedInstanceError。
            new_standard_id = int(standard.standard_id)
            new_standard_version_no = int(standard.version_no or 0)
            new_template_id = int(template.template_id)
            db.commit()
        return success_response({
            "task_id": task_id,
            "previous_standard_id": previous_standard_id,
            "standard_id": new_standard_id,
            "standard_version_no": new_standard_version_no,
            "template_id": new_template_id,
        }, message="阅卷任务已切换阅卷标准", code=0)

    if request.method != "POST":
        return error_response("请求方法不支持", code=405, http_status_code=405)

    try:
        data = await request.json()
        subject_id = int(data.get("subject_id"))
        exam_id = int(data.get("exam_id"))
        local_package_id = int(data.get("local_package_id"))
        standard_id = int(data.get("standard_id"))
    except (TypeError, ValueError, AttributeError):
        return error_response("科目、考试、试卷和阅卷标准均为必选项", code=400, http_status_code=400)
    template_id = _to_int_or_none(data.get("template_id"))

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("试卷包不存在或无权访问", code=404, http_status_code=404)
        standard = db.execute(select(BizExamGradingStandard).where(
            BizExamGradingStandard.standard_id == standard_id,
            BizExamGradingStandard.subject_id == subject_id,
            BizExamGradingStandard.exam_id == exam_id,
            _record_access_condition(BizExamGradingStandard, user["user_id"]),
        )).scalar_one_or_none()
        if not standard:
            return error_response("阅卷标准不存在或无权访问", code=404, http_status_code=404)
        existing_task = db.execute(select(BizExamGradingTask.task_id).where(
            _record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id),
            BizExamGradingTask.local_package_id == local_package_id,
            BizExamGradingTask.standard_id == standard_id,
        )).scalar_one_or_none()
        if existing_task:
            return error_response("该试卷包已使用此阅卷标准创建任务，请在阅卷管理列表中查看", code=409, http_status_code=409)
        if template_id:
            template = db.execute(select(BizExamGradingTemplate).where(
                BizExamGradingTemplate.template_id == template_id,
                BizExamGradingTemplate.subject_id == subject_id,
                BizExamGradingTemplate.exam_id == exam_id,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )).scalar_one_or_none()
            if not template:
                return error_response("阅卷模板不存在或无权访问", code=404, http_status_code=404)
        else:
            # 模板已从教师操作中移除，但旧任务表仍以 template_id 作为内部
            # 兼容字段。根据当前阅卷标准自动生成/复用系统模板，不向教师暴露。
            system_template_name = f"__system_standard_{standard.standard_id}"
            template = db.execute(select(BizExamGradingTemplate).where(
                BizExamGradingTemplate.subject_id == subject_id,
                BizExamGradingTemplate.exam_id == exam_id,
                BizExamGradingTemplate.template_name == system_template_name,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )).scalar_one_or_none()
            standard_items = _standard_items_for_standard(standard)
            template_items = []
            for item in standard_items:
                if not isinstance(item, dict):
                    continue
                question_no = str(item.get("question_no") or "").strip()
                if not question_no:
                    continue
                template_items.append({
                    "question_no": question_no,
                    "standard_id": standard.standard_id,
                    "standard_version_no": standard.version_no,
                    "question_version_no": item.get("question_version_no") or 1,
                    "standard_item": item,
                })
            if not template_items:
                return error_response("当前阅卷标准没有可评阅的题目", code=400, http_status_code=400)
            if template is None:
                template = BizExamGradingTemplate(
                    subject_id=subject_id,
                    exam_id=exam_id,
                    creator_id=int(user["user_id"]),
                    template_name=system_template_name,
                    description="系统根据当前阅卷标准自动生成",
                    template_items=template_items,
                )
                db.add(template)
                db.flush()
            else:
                template.template_items = template_items
            template_id = template.template_id

        task = BizExamGradingTask(
            subject_id=subject_id,
            exam_id=exam_id,
            local_package_id=local_package_id,
            standard_id=standard_id,
            template_id=template_id,
            creator_id=int(user["user_id"]),
        )
        db.add(task)
        db.commit()
        db.refresh(task)
        result = {
            "task_id": task.task_id,
            "subject_id": subject_id,
            "exam_id": exam_id,
            "local_package_id": local_package_id,
            "standard_id": standard_id,
            "standard_version_no": standard.version_no,
            "template_id": template_id,
            "package_name": package.package_name,
            "template_name": template.template_name,
            "created_at": task.created_at.strftime("%Y-%m-%d %H:%M:%S") if task.created_at else None,
        }

    return success_response(result, message="阅卷任务已创建", code=0)


async def exam_grading_templates(request: Request):
    if request.method == "GET":
        return await list_grading_templates(request)
    if request.method == "POST":
        return await create_grading_template(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)

async def exam_grading_standards(request: Request):
    if request.method == "GET":
        return await get_latest_grading_standard(request)
    if request.method == "POST":
        return await create_grading_standard(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)


async def register_local_package(request: Request):
    """登记或匹配浏览器本地试卷包，不上传大文件。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    try:
        data = await request.json()
    except Exception:
        return error_response("本地试卷包数据格式不正确", code=400, http_status_code=400)

    package_name = str(data.get("package_name") or "").strip()
    package_fingerprint = str(data.get("package_fingerprint") or "").strip()
    source_token = str(data.get("source_token") or "").strip()
    if not package_name:
        return error_response("试卷包名称不能为空")
    if not package_fingerprint:
        return error_response("试卷包指纹不能为空")

    structure_summary = data.get("structure_summary") if isinstance(data.get("structure_summary"), dict) else {}
    answer_index = data.get("answer_index") if isinstance(data.get("answer_index"), list) else []
    file_manifest = data.get("file_manifest") if isinstance(data.get("file_manifest"), list) else []

    def _pick_best_package_id(candidates):
        """从 (local_package_id, updated_at) 行中选最优记录 ID。

        匹配阶段只查主键和更新时间两个小字段，避免把 parsed_students 等
        几十 MB 的 JSON 大字段拉进 MySQL 排序缓冲区（Out of sort memory）。
        优先选历史评分记录最多的试卷包，其次按更新时间。
        """
        candidate_list = [
            (int(row[0]), row[1].timestamp() if row[1] else 0)
            for row in (candidates or [])
            if row[0] is not None
        ]
        if not candidate_list:
            return None
        record_count_map = {}
        ids = [item[0] for item in candidate_list]
        count_rows = db.execute(
            select(
                BizLocalGradingRecord.local_package_id,
                func.count(BizLocalGradingRecord.record_id),
            )
            .where(
                _record_access_condition(BizLocalGradingRecord, user["user_id"]),
                BizLocalGradingRecord.local_package_id.in_(ids),
            )
            .group_by(BizLocalGradingRecord.local_package_id)
        ).all()
        record_count_map = {row[0]: int(row[1] or 0) for row in count_rows}
        return sorted(
            candidate_list,
            key=lambda item: (record_count_map.get(item[0], 0), item[1], item[0]),
            reverse=True,
        )[0][0]

    def _package_has_real_students(package) -> bool:
        # 只有解析出真实题目（非 is_blank 且 result 非空）的试卷包才可复用；
        # 历史“考生数量对、题目全空”的坏缓存不允许再被指纹匹配命中。
        students = package.parsed_students
        if not isinstance(students, list):
            return False
        return any(
            isinstance(student, dict)
            and not student.get("is_blank")
            and isinstance(student.get("result"), list)
            and student["result"]
            for student in students
        )

    def _find_matching_package(db):
        # 四级匹配：完整指纹 -> 快速指纹 -> 学号哈希 -> 文件指纹。
        # 文件指纹只依赖原始文件（路径+大小+内容哈希），可以在
        # Word 全量转换之前计算，用于“重复上传同一试卷包”秒级复用。
        for condition in (
            [BizLocalExamPackage.package_fingerprint == package_fingerprint],
            [BizLocalExamPackage.quick_fingerprint == quick_fingerprint] if quick_fingerprint else None,
            [BizLocalExamPackage.student_no_hash == student_no_hash] if student_no_hash else None,
            [BizLocalExamPackage.file_fingerprint == file_fingerprint] if file_fingerprint else None,
        ):
            if not condition:
                continue
            rows = db.execute(
                select(
                    BizLocalExamPackage.local_package_id,
                    BizLocalExamPackage.updated_at,
                ).where(
                    *base_package_filters,
                    *condition,
                )
            ).all()
            best_id = _pick_best_package_id(rows)
            if best_id is None:
                continue
            candidate = db.execute(
                select(BizLocalExamPackage).where(
                    BizLocalExamPackage.local_package_id == best_id
                )
            ).scalar_one_or_none()
            if candidate is not None and _package_has_real_students(candidate):
                return candidate
        return None

    _ensure_local_package_schema()
    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        base_package_filters = [
            BizLocalExamPackage.subject_id == subject_id,
            BizLocalExamPackage.exam_id == exam_id,
            _record_access_condition(BizLocalExamPackage, user["user_id"]),
            BizLocalExamPackage.status == "active",
        ]
        quick_fingerprint = str(data.get("quick_fingerprint") or "").strip()
        student_no_hash = str(data.get("student_no_hash") or "").strip()
        file_fingerprint = str(data.get("file_fingerprint") or "").strip()
        probe = bool(data.get("probe"))
        package = _find_matching_package(db)
        matched = package is not None
        if matched and probe:
            # 探测模式：只查询是否已有同内容试卷包，不改动任何数据。
            return success_response(
                {"matched": True, "package": _local_package_to_dict(package)},
                message="已匹配历史试卷包",
                code=0,
            )
        if not package:
            if probe:
                # 探测未命中时不创建记录，等真正解析完成后再登记。
                return success_response({"matched": False, "package": None}, code=0)
            package = BizLocalExamPackage(
                subject_id=subject_id,
                exam_id=exam_id,
                creator_id=int(user["user_id"]),
                package_name=_parsed_package_name(package_name) if source_token else package_name,
                package_fingerprint=package_fingerprint,
            )
            db.add(package)

        if not matched and source_token:
            package_name = _parsed_package_name(package_name)
        package.package_name = package_name
        package.quick_fingerprint = quick_fingerprint or None
        package.file_fingerprint = file_fingerprint or None
        package.folder_name = str(data.get("folder_name") or "").strip() or None
        package.json_file_name = str(data.get("json_file_name") or "").strip() or None
        package.json_file_size = _to_int_or_none(data.get("json_file_size"))
        package.student_count = _to_int_or_none(data.get("student_count")) or len(answer_index)
        package.image_count = _to_int_or_none(data.get("image_count")) or len(file_manifest)
        package.word_document_count = _to_int_or_none(data.get("word_document_count")) or 0
        package.total_file_size = _to_int_or_none(data.get("total_file_size"))
        package.total_image_size = _to_int_or_none(data.get("total_image_size"))
        package.total_word_size = _to_int_or_none(data.get("total_word_size"))
        package.student_no_hash = student_no_hash or None
        package.structure_summary = structure_summary
        package.answer_index = answer_index
        package.file_manifest = file_manifest
        if isinstance(data.get("parsed_students"), list):
            package.parsed_students = data["parsed_students"]
        if isinstance(data.get("parsed_image_manifest"), list):
            package.parsed_image_manifest = data["parsed_image_manifest"]
        if source_token and structure_summary.get("answer_key_name"):
            package.reference_answers = None
            package.answer_key_json = None
        if source_token and structure_summary.get("blank_paper_name"):
            package.blank_paper_json = None
        if isinstance(data.get("reference_answers"), list):
            package.reference_answers = data["reference_answers"]
        if isinstance(data.get("blank_paper_json"), dict):
            package.blank_paper_json = data["blank_paper_json"]
        if isinstance(data.get("answer_key_json"), dict):
            package.answer_key_json = data["answer_key_json"]
        package.status = "active"
        db.commit()
        db.refresh(package)

    if source_token:
        stage_dir = LOCAL_PACKAGE_STAGE_DIR / str(user["user_id"]) / source_token
        with get_db() as db:
            final_dir = _build_local_package_final_dir(db, package.local_package_id)
        try:
            final_dir.parent.mkdir(parents=True, exist_ok=True)
            if final_dir.exists():
                shutil.rmtree(final_dir)
            if stage_dir.exists():
                shutil.move(str(stage_dir), str(final_dir))
                with get_db() as db:
                    stored = db.execute(
                        select(BizLocalExamPackage).where(
                            BizLocalExamPackage.local_package_id == package.local_package_id
                        )
                    ).scalar_one_or_none()
                    if stored:
                        stored.parsed_storage_path = final_dir.relative_to(settings.MCP_BASE_DIR).as_posix()
                        assignment_result = load_candidate_assignments_artifact(final_dir, stage_dir)
                        persist_candidate_assignments(
                            db,
                            local_package_id=stored.local_package_id,
                            subject_id=stored.subject_id,
                            exam_id=stored.exam_id,
                            creator_id=stored.creator_id,
                            assignment_result=assignment_result,
                        )
                        db.commit()
                        db.refresh(stored)
                        package = stored
        except Exception as exc:
            mcp_logger.error(f"移动本地试卷包持久化文件失败: {exc}")

    return success_response({
        "matched": matched,
        "package": _local_package_to_dict(package),
    }, message="本地试卷包匹配成功" if matched else "本地试卷包登记成功", code=0)


async def process_local_package(request: Request):
    """批量转换试卷包中的学生 Word，并保存参考答案原文件。"""
    user, error = _current_teacher(request)
    if error:
        return error
    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    # 试卷包文件夹可能包含上千个文件（考生文档 + 数据库备份等），
    # Starlette 默认限制 1000 个文件 part、1MB 字段，超限会直接返回 400，
    # 这里显式放宽，避免大试卷包上传被框架拦截。
    try:
        form = await request.form(
            max_files=20000,
            max_fields=10000,
            max_part_size=512 * 1024 * 1024,
        )
    except Exception as exc:
        mcp_logger.error(f"解析试卷包上传表单失败: {exc}")
        return error_response(
            f"上传数据解析失败：{exc}",
            code=400,
            http_status_code=400,
        )
    package_name = str(form.get("package_name") or "").strip()
    uploaded_files = form.getlist("files")
    try:
        relative_paths = json.loads(str(form.get("file_paths") or "[]"))
    except (TypeError, json.JSONDecodeError):
        relative_paths = []
    try:
        raw_folder_paths = json.loads(str(form.get("folder_paths") or "[]"))
    except (TypeError, json.JSONDecodeError):
        raw_folder_paths = []
    folder_paths = [
        str(item)
        for item in raw_folder_paths
        if isinstance(item, str) and item.strip()
    ] if isinstance(raw_folder_paths, list) else []
    if not package_name or (not uploaded_files and not folder_paths):
        return error_response("试卷包名称和试卷包文件不能为空", code=400, http_status_code=400)

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

    token = uuid4().hex
    stage_dir = LOCAL_PACKAGE_STAGE_DIR / str(user["user_id"]) / token
    input_dir = stage_dir / "input"
    input_dir.mkdir(parents=True, exist_ok=True)
    saved_inputs: list[Path] = []
    try:
        for index, upload in enumerate(uploaded_files):
            if not getattr(upload, "filename", None):
                continue
            raw_relative = str(relative_paths[index] if index < len(relative_paths) else upload.filename)
            if Path(upload.filename).suffix.lower() == ".zip":
                archive_path = Path(upload.filename).name
                try:
                    with zipfile.ZipFile(upload.file) as archive:
                        for member in archive.infolist():
                            raw_member_path = member.filename.replace("\\", "/")
                            member_path = Path(raw_member_path)
                            if member_path.is_absolute() or ".." in member_path.parts:
                                continue
                            safe_parts = [part for part in member_path.parts if part not in ("", ".")]
                            if not safe_parts:
                                continue
                            relative_member = Path(*safe_parts)
                            target = input_dir / relative_member
                            if member.is_dir():
                                target.mkdir(parents=True, exist_ok=True)
                                folder_paths.append(relative_member.as_posix())
                                continue
                            target.parent.mkdir(parents=True, exist_ok=True)
                            with archive.open(member) as source, target.open("wb") as destination:
                                _copy_stream_in_chunks(source, destination)
                            saved_inputs.append(target)
                            parent = relative_member.parent
                            while parent.parts:
                                folder_paths.append(parent.as_posix())
                                parent = parent.parent
                except zipfile.BadZipFile as exc:
                    raise ValueError(f"压缩包无法读取：{archive_path}") from exc
                continue
            relative = Path(raw_relative.replace("\\", "/"))
            if relative.is_absolute() or ".." in relative.parts:
                continue
            relative = Path(*[part for part in relative.parts if part not in ("", ".")])
            if not relative.parts:
                relative = Path(upload.filename)
            target = input_dir / relative
            # 单个文件保存失败（如超长路径触发 Windows MAX_PATH）只跳过，
            # 不让一个考生的异常提交拖垮整包上传
            try:
                target.parent.mkdir(parents=True, exist_ok=True)
                await _save_upload_file_stream(upload, target)
            except OSError as save_exc:
                mcp_logger.warning(
                    f"跳过无法保存的答案文件: relative={relative.as_posix()}, error={save_exc}"
                )
                continue
            saved_inputs.append(target)

        def save_supporting(field_name: str) -> Path | None:
            upload = form.get(field_name)
            if not upload or not getattr(upload, "filename", None):
                return None
            target = stage_dir / "supporting" / Path(upload.filename).name
            target.parent.mkdir(parents=True, exist_ok=True)
            return target

        answer_upload = form.get("answer_key")
        answer_path = save_supporting("answer_key")
        if answer_path:
            await _save_upload_file_stream(answer_upload, answer_path)

        # 试卷结构只来自考试管理中绑定的空白试卷。答卷解析请求不再接受
        # 空白试卷覆盖参数，也不从考生文件中反推模板。
        blank_path = None
        if exam.blank_paper_path:
            configured_blank = (Path(settings.MCP_BASE_DIR) / str(exam.blank_paper_path)).resolve()
            base_dir = Path(settings.MCP_BASE_DIR).resolve()
            try:
                configured_blank.relative_to(base_dir)
            except ValueError:
                configured_blank = None
            if configured_blank and configured_blank.is_file():
                blank_path = stage_dir / "supporting" / configured_blank.name
                blank_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(configured_blank, blank_path)
        if not blank_path or not blank_path.is_file():
            raise ValueError("当前考试尚未上传空白试卷，请先到考试管理中新增或编辑考试并上传空白试卷")

        # 空白试卷必须由教师在考试管理中明确上传；不再从考生作答文件反推，
        # 避免考生改动过的文件被误当成试卷结构模板。

        student_documents = [
            path for path in saved_inputs
            if _is_student_answer_document(path)
            and not _is_answer_supporting_document(path)
            and not _is_blank_supporting_document(path)
            and not (blank_path and path.name == blank_path.name)
            and not (answer_path and path.name == answer_path.name)
        ]
        json_candidates = [
            path for path in saved_inputs if path.suffix.lower() == ".json"
        ]
        existing_json = json_candidates[0] if json_candidates else None
        # 空白卷解析：试卷结构只允许来自考试绑定的空白试卷。
        blank_paper_document = None
        blank_paper_images: list = []
        if blank_path and blank_path.is_file():
            try:
                blank_parsed = parse_blank_paper(blank_path, stage_dir / "parsed")
                blank_paper_document = blank_parsed.get("blank_paper_json")
                # 空白卷参考图片并入包图片清单：只有进入 parsed_image_manifest，
                # 前端图片解析器才能按 media/blank_paper/... 引用显示
                blank_paper_images = blank_parsed.get("images") or []
            except Exception as blank_exc:
                mcp_logger.warning(f"空白试卷解析失败: {blank_exc}")
        # 试卷前缀从 input 目录推断（33A 包误用默认 32A 会导致考生 ID 带错误前缀）
        inferred_paper = infer_paper_prefix(input_dir)
        # 上传表单可能包含完整目录树；这里只把试卷目录下的直接考生目录
        # 传给文档解析器，避免工程内部目录被追加为空白考生。
        folder_paths = _collect_candidate_folder_paths(input_dir, inferred_paper)
        # 表单明确指定的答案卷/空白卷相对路径（显式指定优先于文件名关键词猜测）
        known_answer_key_rel = None
        known_blank_paper_rel = None
        try:
            if answer_path and answer_path.is_file():
                known_answer_key_rel = answer_path.relative_to(stage_dir).as_posix()
            if blank_path and blank_path.is_file():
                known_blank_paper_rel = blank_path.relative_to(stage_dir).as_posix()
        except ValueError:
            pass
        parsed = process_package_documents(
            student_documents=student_documents,
            existing_json=existing_json,
            input_files=saved_inputs,
            output_dir=stage_dir / "parsed",
            input_root=input_dir,
            folder_paths=folder_paths,
            blank_paper_document=blank_paper_document,
            paper=inferred_paper,
            llm_options={
                "enabled": (
                    bool(settings.REFERENCE_PARSER_LLM_ENABLED)
                    and bool(str(settings.REFERENCE_PARSER_LLM_API_KEY or "").strip())
                ),
                "provider": settings.REFERENCE_PARSER_LLM_PROVIDER,
                "model": settings.REFERENCE_PARSER_LLM_MODEL,
                "api_key": settings.REFERENCE_PARSER_LLM_API_KEY,
                "timeout": settings.REFERENCE_PARSER_LLM_TIMEOUT,
            },
        )
        image_manifest = []
        for item in [*parsed["images"], *blank_paper_images]:
            copied = dict(item)
            copied["storage_path"] = str(Path(copied["storage_path"]).relative_to(stage_dir)).replace("\\", "/")
            image_manifest.append(copied)

        parsed_students = parsed["students"]
        blank_student_count = sum(
            1
            for student in parsed_students
            if isinstance(student, dict) and student.get("is_blank")
        )
        if parsed_students and blank_student_count == len(parsed_students):
            mcp_logger.warning(
                f"试卷包未解析出任何考生答题文档，全部 {len(parsed_students)} 名考生为空白卷: "
                f"package_name={package_name}"
            )

        # 第五步改造：结构序列化双写（manifest/unified-paper/candidate-answers/
        # parse-report）。失败只记日志，不影响解析结果返回。
        serialized = serialize_package(
            stage_dir,
            paper=inferred_paper,
            known_answer_key=known_answer_key_rel,
            known_blank_paper=known_blank_paper_rel,
        )
        if serialized.get("status") != "success":
            mcp_logger.warning(f"结构序列化失败（不影响解析结果）: {serialized.get('error')}")

        assignment_strategy = resolve_exam_strategy(
            getattr(exam, "assignment_strategy", None),
            paper_code=inferred_paper,
            exam_name=getattr(exam, "exam_name", None),
        )
        candidate_assignment = parse_candidate_assignments(
            input_dir,
            stage_dir / "parsed" / "candidate-assignment",
            paper_code=inferred_paper,
            strategy=assignment_strategy,
            parsed_students=parsed_students,
            content_extract_suffix=Path(str(exam.blank_paper_path or "")).suffix.lower() or None,
        )

        return success_response({
            "source_token": token,
            "students": parsed_students,
            "blank_student_count": blank_student_count,
            "students_json": Path(parsed["students_json"]).relative_to(stage_dir).as_posix(),
            "images": image_manifest,
            "supporting_files": {
                "answer_key_name": answer_path.name if answer_path else None,
                "blank_paper_name": blank_path.name if blank_path else None,
            },
            "structure_serialized": serialized.get("status") == "success",
            "parse_report": (serialized.get("report") or {}).get("summary"),
            "candidate_assignment": (
                candidate_assignment.get("summary") if isinstance(candidate_assignment, dict) else None
            ),
        }, message="试卷包文档已批量转换并解析", code=0)
    except Exception as exc:
        shutil.rmtree(stage_dir, ignore_errors=True)
        mcp_logger.exception(f"批量转换试卷包文档失败: {exc}")
        if isinstance(exc, (ValueError, RuntimeError, zipfile.BadZipFile)):
            return error_response(
                f"试卷包文档转换失败: {exc}",
                code=400,
                http_status_code=400,
            )
        return error_response(f"试卷包文档转换失败: {exc}", code=500, http_status_code=500)


async def get_local_package(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    _ensure_local_package_schema()
    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)

    result = _local_package_to_dict(package)
    # 历史试卷包可能没有持久化空白卷 JSON。此时只能读取当前考试绑定的
    # 空白试卷，确保 package(subject_id, exam_id) 与题目结构严格对应。
    if not isinstance(result.get("blank_paper_json"), dict):
        result["blank_paper_json"] = _bound_exam_blank_paper_json(exam)
    # 大包按需加载：parsed_students 是响应的大头（851 名考生可达 12MB）。
    # 评阅页先取考生名册（students_meta=1，仅学号），当前评阅考生的完整
    # 解析树再按 student_no=学号 逐个获取，避免一次性下发整包作答数据。
    # 图片清单（答卷文档插图，可达数千条）同样按需裁剪：名册模式不携带，
    # 单考生模式只保留该考生答卷文档的插图条目。
    students_meta = str(request.query_params.get("students_meta") or "").strip().lower() in {"1", "true", "yes"}
    requested_student_no = str(request.query_params.get("student_no") or "").strip()
    parsed_students_value = result.get("parsed_students")
    if isinstance(parsed_students_value, list) and (students_meta or requested_student_no):
        image_manifest_value = result.get("parsed_image_manifest")
        if requested_student_no:
            result["parsed_students"] = [
                item for item in parsed_students_value
                if isinstance(item, dict) and str(item.get("id") or item.get("studentId") or item.get("student_no") or "").strip() == requested_student_no
            ]
            if isinstance(image_manifest_value, list):
                result["parsed_image_manifest"] = [
                    item for item in image_manifest_value
                    if isinstance(item, dict) and requested_student_no in json.dumps(item, ensure_ascii=False)
                ]
        else:
            result["parsed_students"] = [
                {"id": str(item.get("id") or item.get("studentId") or item.get("student_no") or "").strip()}
                for item in parsed_students_value
                if isinstance(item, dict)
            ]
            # 名册模式保留完整图片清单元数据（仅路径/URL，无二进制，大包约 1MB）：
            # 前端切断 IndexedDB 后，题干配图等共享图片只能来自服务端清单
    return success_response(result)


async def get_candidate_assignments(request: Request):
    """读取试卷包中按考生保存的统一题目归属解析报告。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    requested_student_no = str(request.query_params.get("student_no") or "").strip()
    _ensure_local_package_schema()
    with get_db() as db:
        package = await _get_owned_local_package(
            db,
            user["user_id"],
            subject_id,
            exam_id,
            local_package_id,
        )
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)

        records = list_candidate_assignments(db, local_package_id=package.local_package_id)
        if requested_student_no:
            records = [
                record for record in records
                if str(record.student_no or "").strip() == requested_student_no
            ]

    return success_response({
        "local_package_id": package.local_package_id,
        "package_id": f"local_{package.local_package_id}",
        "package_name": package.package_name,
        "paper_code": records[0].paper_code if records else None,
        "count": len(records),
        "assignments": [assignment_to_dict(record) for record in records],
    })


async def get_local_package_results_data(request: Request):
    """Return a compact, mode-scoped payload for the trial/formal results pages."""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)
    mode = (request.query_params.get("mode") or "").strip().lower()
    if mode not in {"trial", "formal"}:
        return error_response("结果类型不正确", code=400, http_status_code=400)
    requested_student_no = (request.query_params.get("student_no") or "").strip()
    requested_standard_id = _to_int_or_none(request.query_params.get("standard_id"))

    _ensure_local_package_schema()
    _ensure_grading_record_schema()
    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        # 名册与样例作答改读中间表（见下方），SELECT 不再整列加载
        # parsed_students 大 JSON（大包可达 8MB，本接口被结果页每 3 秒轮询）
        package_row = db.execute(
            select(
                BizLocalExamPackage.local_package_id,
                BizLocalExamPackage.package_name,
                BizLocalExamPackage.student_count,
                BizLocalExamPackage.parsed_storage_path,
            ).where(
                BizLocalExamPackage.local_package_id == int(local_package_id),
                BizLocalExamPackage.subject_id == subject_id,
                BizLocalExamPackage.exam_id == exam_id,
                _record_access_condition(BizLocalExamPackage, user["user_id"]),
                BizLocalExamPackage.status == "active",
            )
        ).one_or_none()
        if not package_row:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)

        effective_student_count = _effective_local_package_student_count(
            db, package_row.local_package_id, package_row.student_count
        )

        task_query = select(BizExamGradingTask).where(
                BizExamGradingTask.local_package_id == package_row.local_package_id,
                _record_access_condition(BizExamGradingTask, user["user_id"], BizExamGradingTask.subject_id),
            )
        if requested_standard_id:
            task_query = task_query.where(BizExamGradingTask.standard_id == requested_standard_id)
        task = db.execute(task_query.order_by(BizExamGradingTask.created_at.desc(), BizExamGradingTask.task_id.desc())).scalars().first()
        template_id = task.template_id if task else None
        selected_standard_id = task.standard_id if task else requested_standard_id
        template_row = db.execute(
            select(BizExamGradingTemplate.template_name, BizExamGradingTemplate.template_items).where(
                BizExamGradingTemplate.template_id == template_id,
                _record_access_condition(BizExamGradingTemplate, user["user_id"]),
            )
        ).first() if template_id else None

        students = []
        sample_student = None
        assignment_records = list_candidate_assignments(
            db, local_package_id=package_row.local_package_id
        )
        assignment_student_json = {
            str(record.student_no or "").strip(): (
                (record.assignment_json or {}).get("student")
                if isinstance(record.assignment_json, dict)
                else None
            )
            for record in assignment_records
            if str(record.student_no or "").strip()
        }
        # 名册与样例作答优先读中间表 biz_package_student（每考生一行，名册
        # 只查学号列、样例按需取单行）；中间表无数据时回退 parsed_students
        # 旧列（兼容异常场景）。语义与旧循环口径一致：
        # requested 命中时名册只保留到该考生（原循环 break）、未命中时样例
        # 置空交给下方归属档案兜底、无 requested 时样例取首考生。
        roster_student_nos = list_student_nos(db, package_row.local_package_id)
        parsed_students = None
        if roster_student_nos:
            if requested_student_no and requested_student_no in roster_student_nos:
                match_index = roster_student_nos.index(requested_student_no)
                students = [
                    {"student_no": student_no}
                    for student_no in roster_student_nos[:match_index + 1]
                ]
                sample_student = {
                    "student_no": requested_student_no,
                    "answer_json": get_student_answer_json(
                        db, package_row.local_package_id, requested_student_no
                    ) or {},
                }
            else:
                students = [{"student_no": student_no} for student_no in roster_student_nos]
                if not requested_student_no:
                    # The first parsed answer provides question labels/text for the page.
                    sample_student = {
                        "student_no": roster_student_nos[0],
                        "answer_json": get_student_answer_json(
                            db, package_row.local_package_id, roster_student_nos[0]
                        ) or {},
                    }
        else:
            parsed_students = db.scalar(
                select(BizLocalExamPackage.parsed_students).where(
                    BizLocalExamPackage.local_package_id == int(local_package_id)
                )
            ) or []
            for item in parsed_students if isinstance(parsed_students, list) else []:
                if not isinstance(item, dict):
                    continue
                student_no = str(
                    item.get("id")
                    or item.get("studentId")
                    or item.get("student_no")
                    or item.get("studentNo")
                    or ""
                ).strip()
                if not student_no:
                    continue
                students.append({"student_no": student_no})
                if requested_student_no and student_no == requested_student_no:
                    sample_student = {"student_no": student_no, "answer_json": item}
                    break
                if not requested_student_no and sample_student is None:
                    # The first parsed answer provides question labels/text for the page.
                    sample_student = {"student_no": student_no, "answer_json": item}

        # 33A 等 MCP 归属解析会识别出比 Word 内容解析更多的考生。结果页
        # 的试卷数量必须按完整归属集合展示，缺少可读答卷内容的考生仍保留
        # 一行，后续评分状态由评分记录决定。
        if not requested_student_no:
            known_student_nos = {item["student_no"] for item in students}
            for student_no in sorted(assignment_student_json):
                if student_no and student_no not in known_student_nos:
                    students.append({"student_no": student_no})
        elif not sample_student and requested_student_no in assignment_student_json:
            sample_student = {
                "student_no": requested_student_no,
                "answer_json": assignment_student_json.get(requested_student_no) or {},
            }
        elif requested_student_no:
            # 即使旧试卷包没有 parsed_students/归属报告，只要正式评分记录存在，
            # 详情页也必须能打开该考生并读取评分记录。
            mcp_logger.warning(
                f"[结果数据诊断] 考生 {requested_student_no} 未命中解析数据: "
                f"名册={len(students)} (数据源={'中间表' if parsed_students is None else '旧列'}), "
                f"归属记录={len(assignment_records)} 条, "
                f"归属档案命中={requested_student_no in assignment_student_json}"
            )
            sample_student = {"student_no": requested_student_no, "answer_json": {}}

        record_columns = [
            BizLocalGradingRecord.record_id,
            BizLocalGradingRecord.local_package_id,
            BizLocalGradingRecord.subject_id,
            BizLocalGradingRecord.exam_id,
            BizLocalGradingRecord.package_fingerprint,
            BizLocalGradingRecord.student_no,
            BizLocalGradingRecord.question_no,
            BizLocalGradingRecord.question_label,
            BizLocalGradingRecord.grading_mode,
            BizLocalGradingRecord.mcp_service_id,
            BizLocalGradingRecord.mcp_service_name,
            BizLocalGradingRecord.template_id,
            BizLocalGradingRecord.template_name,
            BizLocalGradingRecord.standard_label,
            BizLocalGradingRecord.standard_id,
            BizLocalGradingRecord.standard_version_no,
            BizLocalGradingRecord.question_version_no,
            BizLocalGradingRecord.score,
            BizLocalGradingRecord.max_score,
            BizLocalGradingRecord.grading_desc,
            BizLocalGradingRecord.question_text,
            BizLocalGradingRecord.answer_text,
            BizLocalGradingRecord.image_name,
            BizLocalGradingRecord.needs_manual,
            BizLocalGradingRecord.needs_review,
            BizLocalGradingRecord.review_summary,
            BizLocalGradingRecord.is_trial,
            BizLocalGradingRecord.round_note,
            BizLocalGradingRecord.round_starred,
            BizLocalGradingRecord.creator_id,
            BizLocalGradingRecord.graded_at,
            BizLocalGradingRecord.updated_at,
        ]
        # 旧评分记录可能只把分数和评语保存在 MCP 原始结果中。结果列表
        # 不需要读取大字段，考生详情请求则读取原始结果并按旧格式即时补齐。
        if requested_student_no:
            record_columns.append(BizLocalGradingRecord.mcp_raw_json)
        records_query = select(*record_columns).where(
            BizLocalGradingRecord.local_package_id == package_row.local_package_id,
            _record_access_condition(BizLocalGradingRecord, user["user_id"]),
            BizLocalGradingRecord.is_trial.is_(mode == "trial"),
            *([BizLocalGradingRecord.student_no == requested_student_no] if requested_student_no else []),
            # 切换阅卷标准后旧记录不清除：结果页展示全部记录，前端按
            # "每考生每题取最新一条"聚合，重新评阅会原地覆盖旧记录
        ).order_by(BizLocalGradingRecord.graded_at.desc(), BizLocalGradingRecord.record_id.desc())
        record_rows = db.execute(records_query).all()
        creator_ids = {row.creator_id for row in record_rows}
        creator_names = {}
        if creator_ids:
            user_rows = db.execute(
                select(User.id, User.fullname, User.username).where(User.id.in_(creator_ids))
            ).all()
            creator_names = {
                row[0]: (row[1] or row[2] or f"用户{row[0]}")
                for row in user_rows
            }

        records = []
        for row in record_rows:
            raw_result = getattr(row, "mcp_raw_json", None)
            score = (
                float(row.score)
                if row.score is not None
                else _extract_result_score(raw_result)
            )
            grading_desc = row.grading_desc or _extract_result_comment(raw_result)
            records.append({
                "record_id": row.record_id,
                "local_package_id": row.local_package_id,
                "package_id": f"local_{row.local_package_id}",
                "subject_id": row.subject_id,
                "exam_id": row.exam_id,
                "package_fingerprint": row.package_fingerprint,
                "student_no": row.student_no,
                "question_no": row.question_no,
                "question_label": row.question_label,
                "grading_mode": row.grading_mode,
                "mcp_service_id": row.mcp_service_id,
                "mcp_service_name": row.mcp_service_name,
                "template_id": row.template_id,
                "template_name": row.template_name,
                "standard_label": row.standard_label,
                "standard_id": row.standard_id,
                "standard_version_no": row.standard_version_no,
                "question_version_no": row.question_version_no,
                "score": score,
                "max_score": float(row.max_score) if row.max_score is not None else None,
                "grading_desc": grading_desc,
                "question_text": row.question_text,
                "answer_text": row.answer_text,
                "image_name": row.image_name,
                "needs_manual": int(row.needs_manual or 0),
                "needs_review": int(getattr(row, "needs_review", 0) or 0),
                "review_summary": str(getattr(row, "review_summary", "") or ""),
                "is_trial": bool(row.is_trial),
                "round_note": row.round_note,
                "round_starred": bool(row.round_starred),
                "creator_name": creator_names.get(row.creator_id, ""),
                "graded_at": row.graded_at.strftime("%Y-%m-%d %H:%M:%S") if row.graded_at else None,
                "updated_at": row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if row.updated_at else None,
            })

        if not requested_student_no:
            known_student_nos = {item["student_no"] for item in students}
            for student_no in sorted({str(item.get("student_no") or "").strip() for item in records} - known_student_nos):
                if student_no:
                    students.append({"student_no": student_no})

        # 明细请求附带考生答题结果文件夹的绝对路径，供教师端打开查看
        answer_folder_path = ""
        if requested_student_no:
            try:
                folder = _resolve_student_answer_folder(package_row, requested_student_no)
                if folder and Path(folder).is_dir():
                    answer_folder_path = str(Path(folder).resolve())
            except Exception as folder_exc:
                mcp_logger.warning(f"定位考生答题文件夹失败: {folder_exc}")

    if requested_student_no:
        students = [sample_student] if sample_student else []
    elif sample_student:
        students[0] = sample_student
    return success_response({
        "local_package_id": package_row.local_package_id,
        "package_id": f"local_{package_row.local_package_id}",
        "package_name": package_row.package_name,
        "student_count": effective_student_count,
        "template_id": template_id,
        "template_name": template_row[0] if template_row else "",
        "template_items": template_row[1] if template_row else [],
        "standard_id": selected_standard_id,
        # 明细请求只返回单个考生，不重复解析空白卷；首次结果页请求会携带结构，
        # 前端随后复用当前 package 的结构计算总分。
        # 详情请求也需要空白卷题干，用于补齐只有评分记录/文件归属而没有答卷文本的考生。
        "blank_paper_json": _bound_exam_blank_paper_json(exam),
        "answer_folder_path": answer_folder_path,
        "students": students,
        "records": records,
    })


async def import_local_package_reference_answers(request: Request):
    """按需解析本地试卷包已上传的参考答案和评分标准文件。"""
    user, error = _current_teacher(request)
    if error:
        return error
    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    _ensure_local_package_schema()
    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        if not package.parsed_storage_path:
            return error_response(
                "当前试卷包没有保存参考答案和评分标准原文件，请重新上传试卷包",
                code=400,
                http_status_code=400,
            )

        root = _resolve_local_package_storage_root(package)
        if root is None:
            return error_response("本地试卷包文件不存在", code=404, http_status_code=404)

        structure_summary = package.structure_summary or {}
        answer_path = _find_supporting_word_document(
            root,
            str(structure_summary.get("answer_key_name") or "").strip() or None,
        )
        if not answer_path:
            return error_response(
                "未找到参考答案和评分标准 Word 文件，请重新上传试卷包并选择该文件",
                code=400,
                http_status_code=400,
            )

        try:
            llm_options = {
                "enabled": (
                    bool(settings.REFERENCE_PARSER_LLM_ENABLED)
                    and bool(str(settings.REFERENCE_PARSER_LLM_API_KEY or "").strip())
                ),
                "provider": settings.REFERENCE_PARSER_LLM_PROVIDER,
                "model": settings.REFERENCE_PARSER_LLM_MODEL,
                "api_key": settings.REFERENCE_PARSER_LLM_API_KEY,
                "timeout": settings.REFERENCE_PARSER_LLM_TIMEOUT,
            }
            reference = process_reference_document(
                answer_path,
                root / "parsed",
                json_filename="answer-key.json",
                image_dir_name="answer-images",
                image_prefix="answer",
                llm_options=llm_options,
                expected_questions=_expected_reference_questions_from_package(package),
            )
        except Exception as exc:
            mcp_logger.error(f"导入参考答案和评分标准失败: {exc}")
            return error_response(
                f"导入参考答案和评分标准失败: {exc}",
                code=500,
                http_status_code=500,
            )

        # 第四步改造：从评分细则文本提取每题满分（补充 max_score 字段）；
        # 空白卷骨架（注册时随包解析产出）一并入库，供确认页/结构对齐使用。
        max_score_enriched = enrich_reference_answers_with_max_score(reference["reference_answers"])
        blank_paper_loaded = False
        blank_paper_json_path = root / "parsed" / "blank-paper.json"
        if blank_paper_json_path.is_file():
            try:
                package.blank_paper_json = json.loads(blank_paper_json_path.read_text(encoding="utf-8"))
                blank_paper_loaded = True
            except (OSError, json.JSONDecodeError) as blank_exc:
                mcp_logger.warning(f"空白试卷骨架读取失败: {blank_exc}")

        package.reference_answers = reference["reference_answers"]
        package.answer_key_json = reference["document"]
        db.commit()
        db.refresh(package)
        # 答案卷导入后刷新结构序列化（unified-paper 此时才有权威题目结构）
        import_summary = package.structure_summary or {}
        import_answer_name = str(import_summary.get("answer_key_name") or "").strip()
        import_blank_name = str(import_summary.get("blank_paper_name") or "").strip()
        serialized = serialize_package(
            root,
            paper="",
            known_answer_key=f"supporting/{import_answer_name}" if import_answer_name else None,
            known_blank_paper=f"supporting/{import_blank_name}" if import_blank_name else None,
        )
        if serialized.get("status") != "success":
            mcp_logger.warning(f"结构序列化失败（不影响答案导入结果）: {serialized.get('error')}")
        result = _local_package_to_dict(package)
        result["imported_reference_count"] = len(reference["reference_answers"])
        result["reference_parser_mode"] = reference.get("parser_mode")
        result["reference_parser_warnings"] = reference.get("warnings") or []
        result["reference_llm_error"] = reference.get("llm_error")
        result["max_score_enriched_count"] = max_score_enriched
        result["blank_paper_loaded"] = blank_paper_loaded
        result["structure_serialized"] = serialized.get("status") == "success"
        result["parse_report"] = (serialized.get("report") or {}).get("summary")

    return success_response(result, message="参考答案和评分标准已导入", code=0)


async def get_local_package_file(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error
    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)
    relative_path = str(request.query_params.get("path") or "").replace("\\", "/").lstrip("/")
    if not relative_path or ".." in Path(relative_path).parts:
        return error_response("文件路径不正确", code=400, http_status_code=400)

    _ensure_local_package_schema()
    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package or not package.parsed_storage_path:
            return error_response("本地试卷包文件不存在", code=404, http_status_code=404)
        root = _resolve_local_package_storage_root(package)
        if root is None:
            return error_response("本地试卷包文件不存在", code=404, http_status_code=404)
        target = (root / relative_path).resolve()
        try:
            target.relative_to(root)
        except ValueError:
            return error_response("文件路径不正确", code=400, http_status_code=400)
        if not target.is_file():
            return error_response("本地试卷包文件不存在", code=404, http_status_code=404)
    return FileResponse(target)



async def delete_local_package(request: Request):
    """删除一次解析记录及其产物，保留答卷上传原始包。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    try:
        _ensure_local_package_schema()
        with get_db() as db:
            package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
            if not package:
                return error_response("本地试卷包不存在或无权删除", code=404, http_status_code=404)

            storage_path = str(package.parsed_storage_path or "")
            # 解析记录删除后，上传记录退回“待解析”，这样教师可以重新解析，
            # 也明确区分“删除解析”和“删除试卷原包”。
            upload_rows = db.execute(
                select(BizPackageUpload).where(
                    BizPackageUpload.local_package_id == package.local_package_id,
                    BizPackageUpload.subject_id == subject_id,
                    BizPackageUpload.exam_id == exam_id,
                    _record_access_condition(BizPackageUpload, user["user_id"]),
                )
            ).scalars().all()
            for upload_row in upload_rows:
                upload_row.local_package_id = None
                upload_row.status = "uploaded"
                upload_row.parse_error = None

            db.execute(
                BizExamGradingTask.__table__.delete().where(
                    BizExamGradingTask.local_package_id == package.local_package_id,
                    BizExamGradingTask.subject_id == subject_id,
                    BizExamGradingTask.exam_id == exam_id,
                )
            )

            db.execute(
                BizLocalGradingRecord.__table__.delete().where(
                    BizLocalGradingRecord.local_package_id == package.local_package_id,
                    BizLocalGradingRecord.subject_id == subject_id,
                    BizLocalGradingRecord.exam_id == exam_id,
                )
            )
            delete_candidate_assignments(
                db,
                local_package_id=package.local_package_id,
            )
            db.delete(package)
            db.commit()
    except SQLAlchemyError as exc:
        mcp_logger.error(f"彻底删除本地试卷包失败: {str(exc)}")
        return error_response(f"彻底删除本地试卷包失败: {str(exc)}", code=500, http_status_code=500)

    if storage_path:
        stored_root = (Path(settings.MCP_BASE_DIR) / storage_path).resolve()
        base_root = Path(settings.MCP_BASE_DIR).resolve()
        try:
            stored_root.relative_to(base_root)
        except ValueError:
            stored_root = None
        if stored_root and stored_root.exists():
            shutil.rmtree(stored_root, ignore_errors=True)
    return success_response(None, message="解析记录已删除，原始答卷包仍保留", code=0)


async def get_local_package_structure(request: Request):
    """包结构预检（只读）：返回 Manifest 形态的定位结果。

    供教师确认页与排查使用：考生清单、命中的布局模式、答案卷/素材豁免定位；
    识别失败时返回人话报错与目录树预览。不改动任何包数据。
    """
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    _ensure_local_package_schema()
    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        if not getattr(package, "parsed_storage_path", None):
            return error_response("试卷包尚未完成解析，无结构可预检", code=400, http_status_code=400)
        root = _resolve_local_package_storage_root(package)
        if root is None:
            return error_response("试卷包尚未完成解析，无结构可预检", code=400, http_status_code=400)
        # paper 由 input 目录自动推断（如 33A），可用查询参数覆盖
        paper = (request.query_params.get("paper") or "").strip()
        # 包记录里上传时明确指定的答案卷/空白卷文件名（显式定位优先）
        structure_summary = package.structure_summary or {}
        known_answer_key = None
        known_blank_paper = None
        answer_key_name = str(structure_summary.get("answer_key_name") or "").strip()
        blank_paper_name = str(structure_summary.get("blank_paper_name") or "").strip()
        if answer_key_name:
            known_answer_key = f"supporting/{answer_key_name}"
        if blank_paper_name:
            known_blank_paper = f"supporting/{blank_paper_name}"
        # 解析阶段已生成教师可读报告快照。报告页只需要这份报告；再次调用
        # recognize_package_structure 会递归遍历整个上传目录，对大包尤其慢。
        # 旧包或快照损坏时仍走原识别逻辑，保证兼容。
        parse_report_path = root / "parsed" / "parse-report.json"
        result = None
        if parse_report_path.is_file():
            try:
                cached_report = json.loads(parse_report_path.read_text(encoding="utf-8"))
                if isinstance(cached_report, dict):
                    summary = cached_report.get("summary") or {}
                    files = cached_report.get("files") or {}
                    result = {
                        "status": "success",
                        "diagnostics": {
                            "matchedLayout": summary.get("matchedLayout"),
                            "candidateCount": summary.get("candidateCount", 0),
                            "blankCount": summary.get("blankCandidateCount", 0),
                            "answerKeyFound": bool(files.get("answerKey")),
                            "ignoredCount": len(files.get("ignored") or []),
                        },
                        "parse_report": cached_report,
                    }
            except (OSError, json.JSONDecodeError) as report_exc:
                mcp_logger.warning(f"解析报告快照读取失败，回退目录识别: {report_exc}")
        if result is None:
            result = recognize_package_structure(
                root, paper,
                known_answer_key=known_answer_key,
                known_blank_paper=known_blank_paper,
            )
        # 附带解析报告（结构序列化产物），供前端报告弹窗展示
        if parse_report_path.is_file():
            if "parse_report" not in result:
                try:
                    result["parse_report"] = json.loads(parse_report_path.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError) as report_exc:
                    mcp_logger.warning(f"解析报告读取失败: {report_exc}")
        # 统一归属结果覆盖原始内容解析统计，同时保留原始数量，便于排查
        # 内容解析与文件归属两套结果的差异。
        assignment_result = None
        cached_summary = (
            result.get("parse_report", {}).get("summary", {})
            if isinstance(result.get("parse_report"), dict)
            else {}
        )
        assignment_count = cached_summary.get("assignmentCandidateCount")
        assignment_blank_count = cached_summary.get("assignmentBlankCandidateCount")
        # 归属统计是否真实存在：缓存快照带统计、或归属产物存在才视为已抽取。
        assignment_has_data = assignment_count is not None or assignment_blank_count is not None
        # 老快照没有归属统计时才读完整归属产物；新快照避免加载可能包含
        # 数百名考生明细的大 JSON，只为取得两个计数。
        if assignment_count is None or assignment_blank_count is None:
            assignment_result = load_candidate_assignments_artifact(root)
            if isinstance(assignment_result, dict):
                assignment_has_data = True
            assignment_summary = assignment_result.get("summary") if isinstance(assignment_result, dict) else None
            if assignment_count is None and isinstance(assignment_summary, dict):
                assignment_count = assignment_summary.get("assignedCandidateCount")
                if assignment_count is None:
                    assignment_count = assignment_summary.get("candidateCount")
            if assignment_blank_count is None and isinstance(assignment_summary, dict):
                assignment_blank_count = assignment_summary.get("blankCandidateCount")
            if assignment_blank_count is None and isinstance(assignment_result, dict):
                assignment_blank_count = sum(
                    1 for item in assignment_result.get("students") or []
                    if isinstance(item, dict) and item.get("isBlank")
                )
        if assignment_count is None:
            persisted_assignments = list_candidate_assignments(db, local_package_id=package.local_package_id)
            assignment_count = len(persisted_assignments)
            if persisted_assignments:
                assignment_has_data = True
        # 空文件夹只进入解析报告，不写入可评分的归属表。空白数量必须以
        # 结构识别器已经确认的“考生目录”清单为准，不能递归扫描所有空目录：
        # 考生目录下的空子目录、工程目录等也可能包含学号片段，会被误计为考生。
        if isinstance(result.get("parse_report"), dict) and result.get("manifest"):
            manifest_candidates = ((result.get("manifest") or {}).get("candidates") or {})
            resolved_candidates = manifest_candidates.get("resolved")
            if isinstance(resolved_candidates, list):
                blank_candidates = [
                    item for item in resolved_candidates
                    if isinstance(item, dict) and item.get("isBlank")
                ]
                # resolved 已按考生目录归一化；仍按 candidateId/answerRoot 去重，
                # 兼容历史包中同一考生被不同层级规则重复命中的情况。
                blank_keys = set()
                empty_folder_ids = []
                for item in blank_candidates:
                    candidate_id = str(item.get("candidateId") or "").strip()
                    answer_root = str(item.get("answerRoot") or "").strip()
                    key = candidate_id or answer_root
                    if not key or key in blank_keys:
                        continue
                    blank_keys.add(key)
                    if candidate_id:
                        empty_folder_ids.append(candidate_id)
                assignment_blank_count = len(blank_keys)
                issues = result["parse_report"].setdefault("issues", {})
                issues["emptyFolderCandidateCount"] = assignment_blank_count
                issues["emptyFolderCandidates"] = sorted(set(empty_folder_ids))[:200]
        if assignment_count is not None and assignment_has_data and isinstance(result.get("parse_report"), dict):
            # 归属未执行（答案抽取 pending）时不覆盖：candidateCount 保留
            # 内容解析出的考生数，避免报告显示 0 考生造成"解析失败"误解。
            report = result["parse_report"]
            summary = report.setdefault("summary", {})
            summary["contentCandidateCount"] = summary.get("candidateCount", 0)
            # 报告总数包含空文件夹考生；题目归属折叠列表只展示可归属的
            # 考生，因此另保留 assignmentCandidateCount 供列表使用。
            summary["candidateCount"] = int(assignment_count) + int(assignment_blank_count or 0)
            summary["assignmentCandidateCount"] = int(assignment_count)
            summary["assignmentSource"] = (
                assignment_result.get("source")
                if isinstance(assignment_result, dict)
                else cached_summary.get("assignmentSource")
            )
            summary["assignmentBlankCandidateCount"] = int(assignment_blank_count or 0)
            # 解析报告的“识别考生”包含空文件夹；空白试卷数量单独展示。
            summary["blankCandidateCount"] = int(assignment_blank_count or 0)
        return _success_response_with_data(result)


async def local_package_detail(request: Request):
    if request.method == "GET":
        return await get_local_package(request)
    if request.method == "DELETE":
        return await delete_local_package(request)
    return error_response("请求方法不支持", code=405, http_status_code=405)
async def list_local_grading_records(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)
    include_raw = request.query_params.get("include_raw") != "0"

    _ensure_local_package_schema()
    _ensure_grading_record_schema()
    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        query = select(BizLocalGradingRecord).where(
            BizLocalGradingRecord.local_package_id == package.local_package_id,
            _record_access_condition(BizLocalGradingRecord, user["user_id"]),
        )
        student_no = (request.query_params.get("student_no") or "").strip()
        question_no = (request.query_params.get("question_no") or "").strip()
        standard_id = _to_int_or_none(request.query_params.get("standard_id"))
        if student_no:
            query = query.where(BizLocalGradingRecord.student_no == student_no)
        if question_no:
            query = query.where(BizLocalGradingRecord.question_no == question_no)
        if standard_id:
            query = query.where(BizLocalGradingRecord.standard_id == standard_id)
        # 先只按主键排序（小字段 filesort），再取整行，避免大文本记录
        # 触发 MySQL "Out of sort memory"。
        ordered_ids = db.execute(
            query.with_only_columns(BizLocalGradingRecord.record_id)
            .order_by(BizLocalGradingRecord.graded_at.desc())
        ).scalars().all()
        if ordered_ids:
            record_query = select(BizLocalGradingRecord).where(
                    BizLocalGradingRecord.record_id.in_(list(ordered_ids))
                )
            if not include_raw:
                record_query = record_query.options(defer(BizLocalGradingRecord.mcp_raw_json))
            rows = db.execute(record_query).scalars().all()
            by_id = {record.record_id: record for record in rows}
            records = [by_id[record_id] for record_id in ordered_ids if record_id in by_id]
        else:
            records = []

        creator_names = {}
        creator_ids = {record.creator_id for record in records}
        if creator_ids:
            user_rows = db.execute(
                select(User.id, User.fullname, User.username).where(User.id.in_(creator_ids))
            ).all()
            creator_names = {
                row[0]: (row[1] or row[2] or f"用户{row[0]}")
                for row in user_rows
            }

    return success_response([
        _grading_record_to_dict(record, creator_names.get(record.creator_id, ""), include_raw=include_raw)
        for record in records
    ])


async def update_local_grading_round(request: Request):
    """更新试阅轮次的备注/星标（按记录ID批量，作用于同一轮的全部记录）。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    try:
        data = await request.json()
    except Exception:
        return error_response("请求数据格式不正确", code=400, http_status_code=400)

    record_ids = [int(item) for item in (data.get("record_ids") or []) if str(item).strip().isdigit()]
    if not record_ids:
        return error_response("缺少需要更新的记录ID", code=400, http_status_code=400)
    if "note" not in data and "starred" not in data:
        return error_response("没有需要更新的内容", code=400, http_status_code=400)

    note = data.get("note")
    if note is not None and len(str(note)) > 255:
        return error_response("备注最长 255 个字符", code=400, http_status_code=400)
    starred = data.get("starred")

    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        records = db.execute(
            select(BizLocalGradingRecord).where(
                BizLocalGradingRecord.record_id.in_(record_ids),
                BizLocalGradingRecord.local_package_id == package.local_package_id,
                _record_access_condition(BizLocalGradingRecord, user["user_id"]),
            )
        ).scalars().all()
        if not records:
            return error_response("没有可更新的评分记录", code=404, http_status_code=404)
        for record in records:
            if note is not None:
                record.round_note = str(note).strip() or None
            if starred is not None:
                record.round_starred = bool(starred)
        db.commit()

    return success_response({"updated": len(records)}, message="更新成功", code=0)


async def delete_local_grading_records(request: Request):
    """删除不需要的历史试阅记录（仅允许删除试阅记录，正式评阅记录不可删除）。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    try:
        data = await request.json()
    except Exception:
        return error_response("请求数据格式不正确", code=400, http_status_code=400)

    record_ids = [int(item) for item in (data.get("record_ids") or []) if str(item).strip().isdigit()]
    if not record_ids:
        return error_response("缺少需要删除的记录ID", code=400, http_status_code=400)

    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        records = db.execute(
            select(BizLocalGradingRecord).where(
                BizLocalGradingRecord.record_id.in_(record_ids),
                BizLocalGradingRecord.local_package_id == package.local_package_id,
                _record_access_condition(BizLocalGradingRecord, user["user_id"]),
                BizLocalGradingRecord.is_trial == True,  # noqa: E712
            )
        ).scalars().all()
        if not records:
            return error_response("没有可删除的试阅记录（正式评阅记录不可删除）", code=404, http_status_code=404)
        for record in records:
            db.delete(record)
        db.commit()

    return success_response({"deleted": len(records)}, message="删除成功", code=0)


async def save_local_grading_records(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    try:
        data = await request.json()
    except Exception:
        return error_response("评分结果数据格式不正确", code=400, http_status_code=400)
    records_payload = data.get("records") if isinstance(data.get("records"), list) else None
    if records_payload is None:
        records_payload = [data]
    if not records_payload:
        return error_response("没有需要保存的评分结果")

    try:
        with get_db() as db:
            _ensure_grading_record_schema()
            package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
            if not package:
                return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
            saved_records = []
            # 批量保存同样先攒写回，全部保存后一次性应用
            pending_updates = []
            for payload in records_payload:
                if not isinstance(payload, dict):
                    continue
                record = _save_local_grading_record(
                    db,
                    apply_student_json=False,
                    user_id=user["user_id"],
                    subject_id=subject_id,
                    exam_id=exam_id,
                    local_package=package,
                    payload=payload,
                )
                saved_records.append(record)
                if record is not None and not record.is_trial:
                    pending_updates.append({
                        "student_no": record.student_no,
                        "question_no": record.question_no,
                        "score": record.score,
                        "comment": record.grading_desc,
                    })
            student_nos = list(dict.fromkeys(
                str(update.get("student_no") or "").strip()
                for update in pending_updates
            ))
            for student_no in [item for item in student_nos if item]:
                # 数据库第四大题二选一：先收口，再写回最终分数
                final_updates, _zeroed = _apply_database_q4_route_selection(
                    db, package, student_no
                )
                if not final_updates:
                    final_updates = [
                        update for update in pending_updates
                        if str(update.get("student_no") or "").strip() == student_no
                    ]
                for update in final_updates:
                    _set_formal_score_on_student_json(
                        package,
                        student_no=update["student_no"],
                        question_no=update["question_no"],
                        score=update["score"],
                        comment=update["comment"],
                    )
            db.commit()
            result = [_grading_record_to_dict(record) for record in saved_records]
    except (SQLAlchemyError, ValueError) as exc:
        mcp_logger.error(f"保存本地评分结果失败: {str(exc)}")
        return error_response(f"保存本地评分结果失败: {str(exc)}", code=500, http_status_code=500)

    return success_response(result, message="评分结果保存成功", code=0)


async def open_student_answer_folder(request: Request):
    """在服务器所在机器的资源管理器中打开考生的答题结果文件夹。

    本平台为教师本机部署（浏览器与后端同机），点击链接时由后端调用系统
    打开对应文件夹；跨机器部署时打开的是后端所在机器的资源管理器。
    """
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)
    student_no = (request.query_params.get("student_no") or "").strip()
    if not student_no:
        return error_response("缺少考生信息", code=400, http_status_code=400)

    _ensure_local_package_schema()
    with get_db() as db:
        package = await _get_owned_local_package(db, user["user_id"], subject_id, exam_id, local_package_id)
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        folder = _resolve_student_answer_folder(package, student_no, include_empty=True)
        if not folder or not Path(folder).is_dir():
            # 空白考生（解析时未上传任何作答文件）可能连考生文件夹都不存在：
            # 在其同卷号目录下创建 <学号>/KS 结构并直接打开，保证点击进入的
            # 是考生自己的 KS 文件夹（教师可后续手动补放文件）；
            # 非空白考生找不到文件夹才是真正的异常，保持 404
            is_blank_student = any(
                isinstance(s, dict)
                and str(s.get("id") or "") == student_no
                and (s.get("is_blank") or str(s.get("answer_status") or "") == "blank")
                for s in (package.parsed_students or [])
            )
            fallback = None
            created = False
            if is_blank_student:
                root = _resolve_local_package_storage_root(package)
                if root and (root / "input").is_dir():
                    input_root = root / "input"
                    safe_student = _safe_upload_name(student_no)
                    # 优先在与该考生同卷号（其他考生所在）的目录下创建
                    paper_dirs = [
                        p for p in sorted(input_root.iterdir())
                        if p.is_dir() and next(p.iterdir(), None) is not None
                    ]
                    for paper_dir in paper_dirs:
                        ks_dir = paper_dir / safe_student / "KS"
                        ks_dir.mkdir(parents=True, exist_ok=True)
                        fallback = ks_dir
                        created = True
                        break
                    if fallback is None:
                        ks_dir = input_root / safe_student / "KS"
                        ks_dir.mkdir(parents=True, exist_ok=True)
                        fallback = ks_dir
                        created = True
            if not fallback:
                return error_response("未找到该考生的答题结果文件夹", code=404, http_status_code=404)
            folder_path = str(Path(fallback).resolve())
            try:
                if hasattr(os, "startfile"):
                    os.startfile(folder_path)  # Windows：资源管理器打开
                else:
                    subprocess.Popen(["xdg-open", folder_path])
            except Exception as exc:
                return error_response(f"打开文件夹失败: {exc}", code=500, http_status_code=500)
            message = (
                "该考生为空白试卷考生（未上传答题文件），已打开其 KS 文件夹"
                if created else
                "该考生为空白试卷考生（未上传答题文件），已打开试卷包作答目录"
            )
            return success_response({"path": folder_path}, message=message, code=0)
        folder_path = str(Path(folder).resolve())
        try:
            if hasattr(os, "startfile"):
                os.startfile(folder_path)  # Windows：资源管理器打开
            else:
                subprocess.Popen(["xdg-open", folder_path])
        except Exception as exc:
            return error_response(f"打开文件夹失败: {exc}", code=500, http_status_code=500)
        return success_response({"path": folder_path})


async def local_grading_records(request: Request):
    if request.method == "GET":
        return await list_local_grading_records(request)
    if request.method == "POST":
        return await save_local_grading_records(request)
    return error_response("请求方法不支持", code=405, http_status_code=405)
async def list_packages(request: Request):
    """获取当前考试下的试卷包。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    keyword = (request.query_params.get("keyword") or "").strip()

    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        query = select(BizExamPackage).where(BizExamPackage.exam_id == exam_id)
        if keyword:
            query = query.where(BizExamPackage.package_name.like(f"%{keyword}%"))
        query = query.order_by(BizExamPackage.uploaded_at.desc(), BizExamPackage.package_id.desc())
        packages = db.execute(query).scalars().all()

    return success_response([_package_to_dict(package) for package in packages])


async def list_all_packages(request: Request):
    """获取当前教师名下全部考试的试卷包，供独立答卷管理页面使用。"""
    user, error = _current_teacher(request)
    if error:
        return error

    keyword = (request.query_params.get("keyword") or "").strip()
    subject_id = request.query_params.get("subject_id")
    exam_id = request.query_params.get("exam_id")
    with get_db() as db:
        query = (
            select(BizExamPackage, BizExam, BizSubject)
            .join(BizExam, BizExam.id == BizExamPackage.exam_id)
            .join(BizSubject, BizSubject.subject_id == BizExam.subject_id)
            .where(
                _record_access_condition(BizExam, user["user_id"]),
                _subject_access_condition(user["user_id"]),
            )
        )
        if subject_id:
            try:
                query = query.where(BizSubject.subject_id == int(subject_id))
            except (TypeError, ValueError):
                return error_response("科目编号无效")
        if exam_id:
            try:
                query = query.where(BizExam.id == int(exam_id))
            except (TypeError, ValueError):
                return error_response("考试编号无效")
        if keyword:
            query = query.where(
                or_(
                    BizExamPackage.package_name.like(f"%{keyword}%"),
                    BizExam.exam_name.like(f"%{keyword}%"),
                )
            )
        query = query.order_by(BizExamPackage.uploaded_at.desc(), BizExamPackage.package_id.desc())
        rows = db.execute(query).all()

    packages = []
    for package, exam, subject in rows:
        item = _package_to_dict(package)
        item.update({
            "subject_id": subject.subject_id,
            "subject_no": subject.subject_no,
            "subject_name": subject.subject_name,
            "exam_name": exam.exam_name,
        })
        packages.append(item)

    # 独立答卷管理页还要展示原系统解析器创建的本地试卷包登记记录。
    with get_db() as db:
        local_query = (
            # 列表只需要轻量摘要字段。不能 select ORM 整行：该实体包含
            # parsed_students/file_manifest 等大型 JSON，MySQL 排序时会把
            # 它们一并放入临时结果，数据量较大时触发 1038 Out of sort memory。
            select(
                BizLocalExamPackage.local_package_id,
                BizLocalExamPackage.exam_id,
                BizLocalExamPackage.subject_id,
                BizLocalExamPackage.package_name,
                BizLocalExamPackage.student_count,
                BizLocalExamPackage.parsed_storage_path,
                BizLocalExamPackage.created_at,
                BizExam.exam_name,
                BizSubject.subject_no,
                BizSubject.subject_name,
            )
            .join(BizExam, BizExam.id == BizLocalExamPackage.exam_id)
            .join(BizSubject, BizSubject.subject_id == BizLocalExamPackage.subject_id)
            .where(
                _record_access_condition(BizLocalExamPackage, user["user_id"]),
                BizLocalExamPackage.status == "active",
                _record_access_condition(BizExam, user["user_id"]),
                _subject_access_condition(user["user_id"]),
            )
        )
        if subject_id:
            local_query = local_query.where(BizLocalExamPackage.subject_id == int(subject_id))
        if exam_id:
            local_query = local_query.where(BizLocalExamPackage.exam_id == int(exam_id))
        if keyword:
            local_query = local_query.where(
                or_(
                    BizLocalExamPackage.package_name.like(f"%{keyword}%"),
                    BizExam.exam_name.like(f"%{keyword}%"),
                )
            )
        local_rows = db.execute(local_query.order_by(
            BizLocalExamPackage.created_at.desc(),
            BizLocalExamPackage.local_package_id.desc(),
        )).all()
        for row in local_rows:
            display_student_count = row.student_count
            if row.parsed_storage_path:
                assignment_result = load_candidate_assignments_artifact(
                    Path(settings.MCP_BASE_DIR) / row.parsed_storage_path
                )
                if isinstance(assignment_result, dict) and isinstance(assignment_result.get("summary"), dict):
                    try:
                        assignment_summary = assignment_result.get("summary") or {}
                        display_student_count = int(
                            assignment_summary.get("assignedCandidateCount")
                            if assignment_summary.get("assignedCandidateCount") is not None
                            else assignment_summary.get("candidateCount")
                        )
                    except (TypeError, ValueError):
                        pass
            packages.append({
                "package_id": f"local_{row.local_package_id}",
                "local_package_id": row.local_package_id,
                "isLocal": True,
                "exam_id": row.exam_id,
                "subject_id": row.subject_id,
                "subject_no": row.subject_no,
                "subject_name": row.subject_name,
                "exam_name": row.exam_name,
                "package_name": _display_parsed_package_name(row.package_name, row.created_at),
                "student_count": display_student_count,
                "extract_path": row.parsed_storage_path or "parsed",
                "uploaded_at": (
                    row.created_at.strftime("%Y-%m-%d %H:%M:%S")
                    if row.created_at else None
                ),
            })
    return success_response(packages)


async def answer_uploads(request: Request):
    user, error = _current_teacher(request)
    if error:
        return error
    if request.method == "GET":
        with get_db() as db:
            rows = db.execute(
                select(BizPackageUpload, BizSubject, BizExam)
                .join(BizSubject, BizSubject.subject_id == BizPackageUpload.subject_id)
                .join(BizExam, BizExam.id == BizPackageUpload.exam_id)
                .where(
                    _subject_access_condition(user["user_id"]),
                    _record_access_condition(BizPackageUpload, user["user_id"]),
                )
                .order_by(BizPackageUpload.upload_id.desc())
            ).all()
            return success_response([{
                "upload_id": row.upload_id, "package_name": row.package_name,
                "subject_id": row.subject_id, "subject_name": subject.subject_name,
                "exam_id": row.exam_id, "exam_name": exam.exam_name,
                "status": row.status, "parse_error": row.parse_error,
                "assignment_status": row.assignment_status,
                "assignment_error": row.assignment_error,
                "local_package_id": row.local_package_id,
                "storage_path": row.storage_path,
                "uploaded_at": row.created_at.strftime("%Y-%m-%d %H:%M:%S"),
            } for row, subject, exam in rows])

    if request.method == "DELETE":
        try:
            upload_id = int(request.query_params.get("upload_id") or request.path_params.get("upload_id"))
        except (TypeError, ValueError):
            return error_response("上传记录ID不正确", code=400, http_status_code=400)
        try:
            with get_db() as db:
                item = db.execute(select(BizPackageUpload).where(
                    BizPackageUpload.upload_id == upload_id,
                    _record_access_condition(BizPackageUpload, user["user_id"]),
                )).scalar_one_or_none()
                if not item:
                    return error_response("上传记录不存在或无权删除", code=404, http_status_code=404)
                storage_path = str(item.storage_path or "")
                local_package_id = _to_int_or_none(item.local_package_id)
                local_storage_path = None
                if local_package_id:
                    local_package = db.execute(select(BizLocalExamPackage).where(
                        BizLocalExamPackage.local_package_id == local_package_id,
                        BizLocalExamPackage.subject_id == item.subject_id,
                        BizLocalExamPackage.exam_id == item.exam_id,
                    )).scalar_one_or_none()
                    if local_package:
                        local_storage_path = str(local_package.parsed_storage_path or "")
                        delete_candidate_assignments(
                            db,
                            local_package_id=local_package_id,
                        )
                        db.execute(BizLocalGradingRecord.__table__.delete().where(
                            BizLocalGradingRecord.local_package_id == local_package_id,
                        ))
                        db.delete(local_package)
                db.delete(item)
                db.commit()
            if storage_path:
                stored_root = (Path(settings.MCP_BASE_DIR) / storage_path).resolve()
                base_root = Path(settings.MCP_BASE_DIR).resolve()
                try:
                    stored_root.relative_to(base_root)
                except ValueError:
                    stored_root = None
                if stored_root and stored_root.exists():
                    shutil.rmtree(stored_root, ignore_errors=True)
                if local_storage_path:
                    local_root = (Path(settings.MCP_BASE_DIR) / local_storage_path).resolve()
                    try:
                        local_root.relative_to(base_root)
                    except ValueError:
                        local_root = None
                    if local_root and local_root.exists():
                        shutil.rmtree(local_root, ignore_errors=True)
        except SQLAlchemyError as exc:
            mcp_logger.error(f"删除答卷上传记录失败: {str(exc)}")
            return error_response(f"删除答卷上传记录失败: {str(exc)}", code=500, http_status_code=500)
        return success_response(None, message="答卷上传记录已删除", code=0)

    try:
        form = await request.form(max_files=20000, max_fields=10000, max_part_size=512 * 1024 * 1024)
    except Exception as exc:
        mcp_logger.warning(f"解析答卷上传请求失败: {str(exc)}")
        return error_response(f"上传数据解析失败: {str(exc)}", code=400, http_status_code=400)
    subject_id = _to_int_or_none(form.get("subject_id"))
    exam_id = _to_int_or_none(form.get("exam_id"))
    package_name = str(form.get("package_name") or "").strip()
    files = form.getlist("files")
    if not subject_id or not exam_id or not package_name or not files:
        return error_response("请选择科目、考试并上传试卷包", code=400, http_status_code=400)
    folder_paths: list[str] = []
    raw_folder_paths = form.get("folder_paths")
    if raw_folder_paths:
        try:
            parsed_folder_paths = json.loads(str(raw_folder_paths))
        except (TypeError, ValueError, json.JSONDecodeError):
            return error_response("试卷包目录清单格式不正确", code=400, http_status_code=400)
        if not isinstance(parsed_folder_paths, list):
            return error_response("试卷包目录清单格式不正确", code=400, http_status_code=400)
        for value in parsed_folder_paths:
            relative = str(value or "").replace("\\", "/").strip("/")
            path = Path(relative)
            if not relative or path.is_absolute() or ".." in path.parts:
                return error_response("试卷包包含无效目录路径", code=400, http_status_code=400)
            folder_paths.append("/".join(path.parts))
    with get_db() as db:
        exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
        if not exam:
            return error_response("考试不存在或无权访问", code=404, http_status_code=404)

        root = Path(settings.MCP_BASE_DIR) / "data" / "teacher_scoring" / "uploads" / uuid4().hex
        root.mkdir(parents=True, exist_ok=False)
        try:
            for upload in files:
                filename = str(getattr(upload, "filename", "") or "").replace("\\", "/")
                relative = Path(filename)
                if not relative.parts or relative.is_absolute() or ".." in relative.parts:
                    raise ValueError("试卷包包含无效文件路径")
                target = root.joinpath(*relative.parts)
                # Windows 260 字符路径限制：深层父目录同样加 \\?\ 前缀创建
                Path(_windows_long_path(target.parent)).mkdir(parents=True, exist_ok=True)
                await _save_upload_file_stream(upload, target)
            # 浏览器上传只会提交文件，不会把空目录作为 multipart 部分发送。
            # 额外保存目录清单，确保没有任何作答文件的考生目录在解析时
            # 仍能被识别为“空白试卷考生”。
            for relative in sorted(set(folder_paths), key=lambda item: (item.count("/"), item)):
                (root / relative).mkdir(parents=True, exist_ok=True)
            item = BizPackageUpload(subject_id=subject_id, exam_id=exam_id, creator_id=int(user["user_id"]),
                                    package_name=package_name, storage_path=root.relative_to(settings.MCP_BASE_DIR).as_posix())
            db.add(item)
            db.commit()
            return success_response({"upload_id": item.upload_id}, "上传成功", code=0)
        except (OSError, ValueError, SQLAlchemyError) as exc:
            db.rollback()
            shutil.rmtree(root, ignore_errors=True)
            mcp_logger.error(f"保存答卷上传失败: {str(exc)}")
            return error_response(f"保存答卷上传失败: {str(exc)}", code=400, http_status_code=400)


async def parse_answer_upload(request: Request):
    """从答卷上传记录启动完整解析，并生成本地试卷包及 33A 归属结果。"""
    user, error = _current_teacher(request)
    if error:
        return error
    upload_id = _to_int_or_none(request.path_params.get("upload_id"))
    if not upload_id:
        return error_response("上传记录ID不正确", code=400, http_status_code=400)
    # 前端解析请求可携带阅卷标准结构快照（paper_structure_json，含教师
    # 新增/修正的题目）：有效时优先于空白卷解析结果作为试卷结构来源，
    # 解析报告题目数、空白考生模板与弱结构骨架随之反映快照。
    try:
        body = await request.json()
    except Exception:
        body = {}
    structure_snapshot = body.get("paper_structure_json") if isinstance(body, dict) else None
    if not (isinstance(structure_snapshot, dict) and structure_snapshot.get("大题")):
        structure_snapshot = None

    with get_db() as db:
        upload = db.execute(select(BizPackageUpload).where(
            BizPackageUpload.upload_id == upload_id,
            _record_access_condition(BizPackageUpload, user["user_id"]),
        )).scalar_one_or_none()
        if not upload:
            return error_response("上传记录不存在或无权解析", code=404, http_status_code=404)
        if upload.status == "parsing":
            return error_response("该答卷包正在解析中", code=409, http_status_code=409)
        subject_id, exam_id = upload.subject_id, upload.exam_id
        existing_local_package_id = _to_int_or_none(upload.local_package_id)
        package_name, storage_path = upload.package_name, str(upload.storage_path or "").strip()
        upload.status, upload.parse_error = "parsing", None
        db.commit()

    base_root = Path(settings.MCP_BASE_DIR).resolve()
    package_root = (base_root / storage_path).resolve()
    try:
        package_root.relative_to(base_root)
    except ValueError:
        package_root = None
    if package_root is None or not package_root.is_dir():
        with get_db() as db:
            row = db.execute(select(BizPackageUpload).where(BizPackageUpload.upload_id == upload_id)).scalar_one_or_none()
            if row:
                row.status, row.parse_error = "failed", "已上传的试卷包目录不存在"
                db.commit()
        return error_response("已上传的试卷包目录不存在", code=404, http_status_code=404)

    # 解析管线在独立子进程执行（见 run_parse_pipeline）：解压、文档转换、
    # 报告序列化与大 JSON 落库全部发生在子进程，C 扩展持 GIL 不再影响 API
    # 进程，解析期间科目/考试等所有接口保持流畅响应。
    payload = {
        "upload_id": upload_id,
        "subject_id": subject_id,
        "exam_id": exam_id,
        "user_id": int(user["user_id"]),
        "package_name": package_name,
        "storage_path": storage_path,
        "existing_local_package_id": existing_local_package_id,
        "structure_snapshot": structure_snapshot,
        "llm_options": {
            "enabled": bool(settings.REFERENCE_PARSER_LLM_ENABLED and str(settings.REFERENCE_PARSER_LLM_API_KEY or "").strip()),
            "provider": settings.REFERENCE_PARSER_LLM_PROVIDER,
            "model": settings.REFERENCE_PARSER_LLM_MODEL,
            "api_key": settings.REFERENCE_PARSER_LLM_API_KEY,
            "timeout": settings.REFERENCE_PARSER_LLM_TIMEOUT,
        },
    }
    try:
        result = await asyncio.get_running_loop().run_in_executor(
            _get_parse_pipeline_pool(), run_parse_pipeline, payload
        )
    except BrokenProcessPool:
        # 子进程异常退出会把进程池打穿，重置让下次解析重新拉起进程
        _reset_parse_pipeline_pool()
        with get_db() as db:
            row = db.execute(select(BizPackageUpload).where(BizPackageUpload.upload_id == upload_id)).scalar_one_or_none()
            if row:
                row.status, row.parse_error = "failed", "解析进程异常退出，请重新发起解析"
                db.commit()
        mcp_logger.exception("答卷包解析进程异常退出")
        return error_response("答卷包解析进程异常退出，请重新发起解析", code=500, http_status_code=500)
    except Exception as exc:
        with get_db() as db:
            row = db.execute(select(BizPackageUpload).where(BizPackageUpload.upload_id == upload_id)).scalar_one_or_none()
            if row:
                row.status, row.parse_error = "failed", str(exc)
                db.commit()
        mcp_logger.exception(f"从已上传答卷包解析失败: {exc}")
        bad = isinstance(exc, (ValueError, RuntimeError, zipfile.BadZipFile))
        return error_response(f"答卷包解析失败: {exc}", code=400 if bad else 500, http_status_code=400 if bad else 500)
    return success_response(result, message="答卷包解析成功", code=0)
async def extract_answer_upload_assignments(request: Request):
    """独立执行已解析答卷包的考生题目归属抽取。"""
    user, error = _current_teacher(request)
    if error:
        return error
    upload_id = _to_int_or_none(request.path_params.get("upload_id"))
    if not upload_id:
        return error_response("上传记录ID不正确", code=400, http_status_code=400)

    with get_db() as db:
        upload = db.execute(select(BizPackageUpload).where(
            BizPackageUpload.upload_id == upload_id,
            _record_access_condition(BizPackageUpload, user["user_id"]),
        )).scalar_one_or_none()
        if not upload:
            return error_response("上传记录不存在或无权抽取", code=404, http_status_code=404)
        if upload.status != "parsed" or not upload.local_package_id:
            return error_response("请先完成答卷上传解析", code=409, http_status_code=409)
        if upload.assignment_status == "extracting":
            return error_response("该答卷包正在答案抽取", code=409, http_status_code=409)
        upload.assignment_status, upload.assignment_error = "extracting", None
        local_package_id = int(upload.local_package_id)
        subject_id, exam_id = int(upload.subject_id), int(upload.exam_id)
        package_name = upload.package_name
        db.commit()

    package_dir = None
    try:
        with get_db() as db:
            exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
            package = db.execute(select(BizLocalExamPackage).where(
                BizLocalExamPackage.local_package_id == local_package_id,
                BizLocalExamPackage.subject_id == subject_id,
                BizLocalExamPackage.exam_id == exam_id,
                _record_access_condition(BizLocalExamPackage, user["user_id"]),
            )).scalar_one_or_none()
            if not exam or not package:
                raise ValueError("已解析的试卷包不存在或无权访问")
            package_dir = _resolve_local_package_storage_root(package)
            if not package_dir:
                raise ValueError("已解析的试卷包文件不存在")
            parsed_students = package.parsed_students or []
            paper_code = await run_in_threadpool(lambda: infer_paper_prefix(package_dir / "input"))
            strategy = resolve_exam_strategy(
                getattr(exam, "assignment_strategy", None),
                paper_code=paper_code,
                exam_name=getattr(exam, "exam_name", None),
            )

        # 答案抽取遍历全部考生目录并解压内容提取，是阻塞重活，线程池执行，
        # 避免抽取期间事件循环被占死、其他接口无响应
        assignment_result = await run_in_threadpool(lambda: parse_candidate_assignments(
            package_dir / "input",
            package_dir / "parsed" / "candidate-assignment",
            paper_code=paper_code,
            strategy=strategy,
            parsed_students=parsed_students,
            content_extract_suffix=Path(str(exam.blank_paper_path or "")).suffix.lower() or None,
        ))
        if not isinstance(assignment_result, dict) or assignment_result.get("status") == "failed":
            raise ValueError((assignment_result or {}).get("error") or "答案抽取未生成有效结果")

        with get_db() as db:
            persist_candidate_assignments(
                db,
                local_package_id=local_package_id,
                subject_id=subject_id,
                exam_id=exam_id,
                creator_id=int(user["user_id"]),
                assignment_result=assignment_result,
            )
            db.commit()
            summary = assignment_result.get("summary") or {}

        with get_db() as db:
            row = db.execute(select(BizPackageUpload).where(BizPackageUpload.upload_id == upload_id)).scalar_one()
            row.assignment_status, row.assignment_error = "extracted", None
            db.commit()
        return success_response({"upload_id": upload_id, "local_package_id": local_package_id, "summary": summary}, message=f"{package_name}答案抽取完成", code=0)
    except Exception as exc:
        mcp_logger.exception(f"答卷答案抽取失败: {exc}")
        with get_db() as db:
            row = db.execute(select(BizPackageUpload).where(BizPackageUpload.upload_id == upload_id)).scalar_one_or_none()
            if row:
                row.assignment_status, row.assignment_error = "failed", str(exc)
                db.commit()
        bad = isinstance(exc, (ValueError, RuntimeError, zipfile.BadZipFile))
        return error_response(f"答案抽取失败: {exc}", code=400 if bad else 500, http_status_code=400 if bad else 500)


async def create_package(request: Request):
    """创建试卷包并解析其中的考生答卷。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error

    form = await request.form()
    package_name = (form.get("package_name") or "").strip()
    package_file = form.get("package_file")

    if not package_name:
        return error_response("试卷包名称不能为空")
    if not package_file or not getattr(package_file, "filename", None):
        return error_response("请上传试卷包文件")

    try:
        with get_db() as db:
            exam = await _get_owned_exam(db, user["user_id"], subject_id, exam_id)
            if not exam:
                return error_response("考试不存在或无权访问", code=404, http_status_code=404)

            saved_path, relative_file_path = await _save_package_file(
                package_file,
                user["user_id"],
                subject_id,
                exam_id,
            )
            if not saved_path:
                return error_response("试卷包文件保存失败")

            if saved_path.suffix.lower() == ".zip":
                _, preview_entries, _, json_candidates, parsed_json_count = _find_answer_json_in_zip(saved_path)
                if not preview_entries:
                    if not json_candidates:
                        return error_response("压缩包中没有找到 .json 文件")
                    if parsed_json_count == 0:
                        return error_response("压缩包中存在 JSON 文件，但 JSON 内容解析失败")
                    return error_response("压缩包中存在 JSON 文件，但没有按模板规则识别出考生答题数据")
            elif saved_path.suffix.lower() == ".json":
                preview_json = json.loads(_decode_json_bytes(saved_path.read_bytes()))
                if not _extract_student_entries(preview_json):
                    return error_response("JSON 文件中未找到可解析的考生答题数据")

            package = BizExamPackage(
                exam_id=exam_id,
                package_name=package_name,
                file_path=relative_file_path,
                extract_path=None,
            )
            db.add(package)
            db.commit()
            db.refresh(package)
            result = _package_to_dict(package)

            parser_thread = threading.Thread(
                target=_parse_package_answers_background,
                args=(package.package_id, exam_id, str(saved_path)),
                daemon=True,
            )
            parser_thread.start()
    except (SQLAlchemyError, zipfile.BadZipFile) as e:
        mcp_logger.error(f"创建试卷包错误: {str(e)}")
        return error_response(
            f"创建试卷包错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(result, "试卷包创建成功，系统正在后台解析考生答卷", code=0)


async def exam_packages(request: Request):
    if request.method == "GET":
        return await list_packages(request)
    if request.method == "POST":
        return await create_package(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)


async def get_package(request: Request):
    """获取当前教师创建的单个试卷包。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    package_id, package_id_error = _get_package_id(request)
    if package_id_error:
        return package_id_error

    with get_db() as db:
        package = await _get_owned_package(db, user["user_id"], subject_id, exam_id, package_id)

    if not package:
        return error_response("试卷包不存在或无权访问", code=404, http_status_code=404)

    return success_response(_package_to_dict(package))


async def delete_package(request: Request):
    """删除当前教师创建的试卷包及其答卷记录。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    package_id, package_id_error = _get_package_id(request)
    if package_id_error:
        return package_id_error

    try:
        with get_db() as db:
            package = await _get_owned_package(db, user["user_id"], subject_id, exam_id, package_id)
            if not package:
                return error_response("试卷包不存在或无权删除", code=404, http_status_code=404)

            answers = db.execute(
                select(BizAnswerSheet).where(
                    BizAnswerSheet.exam_id == exam_id,
                    BizAnswerSheet.package_id == package_id,
                )
            ).scalars().all()
            for answer in answers:
                files = db.execute(
                    select(BizAnswerFile).where(BizAnswerFile.answer_id == answer.answer_id)
                ).scalars().all()
                for file in files:
                    db.delete(file)
                db.delete(answer)

            db.delete(package)
            db.commit()
    except SQLAlchemyError as e:
        mcp_logger.error(f"删除试卷包数据库错误: {str(e)}")
        return error_response(
            f"删除试卷包数据库错误: {str(e)}",
            code=500,
            http_status_code=500,
        )

    return success_response(None, "试卷包删除成功", code=0)


async def list_answer_sheets(request: Request):
    """获取试卷包内解析出的考生答卷列表。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    package_id, package_id_error = _get_package_id(request)
    if package_id_error:
        return package_id_error

    with get_db() as db:
        package = await _get_owned_package(db, user["user_id"], subject_id, exam_id, package_id)
        if not package:
            return error_response("试卷包不存在或无权访问", code=404, http_status_code=404)

        answers = db.execute(
            select(BizAnswerSheet)
            .where(
                BizAnswerSheet.exam_id == exam_id,
                BizAnswerSheet.package_id == package_id,
            )
            .order_by(BizAnswerSheet.uploaded_at.desc(), BizAnswerSheet.answer_id.desc())
        ).scalars().all()

    return success_response([_answer_sheet_to_dict(answer) for answer in answers])


async def list_answer_files(request: Request):
    """获取某个考生答卷的文件明细。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    package_id, package_id_error = _get_package_id(request)
    if package_id_error:
        return package_id_error
    answer_id, answer_id_error = _get_answer_id(request)
    if answer_id_error:
        return answer_id_error

    with get_db() as db:
        package = await _get_owned_package(db, user["user_id"], subject_id, exam_id, package_id)
        if not package:
            return error_response("试卷包不存在或无权访问", code=404, http_status_code=404)

        answer = db.execute(
            select(BizAnswerSheet).where(
                BizAnswerSheet.answer_id == answer_id,
                BizAnswerSheet.exam_id == exam_id,
                BizAnswerSheet.package_id == package_id,
            )
        ).scalar_one_or_none()
        if not answer:
            return error_response("考生答卷不存在或无权访问", code=404, http_status_code=404)

        files = db.execute(
            select(BizAnswerFile)
            .where(BizAnswerFile.answer_id == answer_id)
            .order_by(BizAnswerFile.relative_path.asc(), BizAnswerFile.id.asc())
        ).scalars().all()

    return success_response({
        "answer": _answer_sheet_to_dict(answer),
        "files": [_answer_file_to_dict(file) for file in files],
    })


async def get_answer_image(request: Request):
    """获取考生答卷中的图片资源。"""
    user, error = _current_teacher(request)
    if error:
        return error

    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    package_id, package_id_error = _get_package_id(request)
    if package_id_error:
        return package_id_error
    answer_id, answer_id_error = _get_answer_id(request)
    if answer_id_error:
        return answer_id_error

    try:
        file_id = int(request.path_params["file_id"])
    except (KeyError, TypeError, ValueError):
        return error_response("文件ID不正确", code=400, http_status_code=400)

    with get_db() as db:
        package = await _get_owned_package(db, user["user_id"], subject_id, exam_id, package_id)
        if not package:
            return error_response("试卷包不存在或无权访问", code=404, http_status_code=404)

        answer = db.execute(
            select(BizAnswerSheet).where(
                BizAnswerSheet.answer_id == answer_id,
                BizAnswerSheet.exam_id == exam_id,
                BizAnswerSheet.package_id == package_id,
            )
        ).scalar_one_or_none()
        if not answer:
            return error_response("考生答卷不存在或无权访问", code=404, http_status_code=404)

        answer_file = db.execute(
            select(BizAnswerFile).where(
                BizAnswerFile.id == file_id,
                BizAnswerFile.answer_id == answer_id,
                BizAnswerFile.exam_id == exam_id,
                BizAnswerFile.package_id == package_id,
            )
        ).scalar_one_or_none()
        if not answer_file:
            return error_response("答卷图片不存在或无权访问", code=404, http_status_code=404)

    image_path = Path(settings.MCP_BASE_DIR) / (answer_file.file_path or "")
    if not image_path.exists() or not image_path.is_file():
        return error_response("答卷图片文件不存在", code=404, http_status_code=404)

    return FileResponse(str(image_path))


async def grade_with_mcp(request: Request):
    """可选上传当前题目图片，并调用所选MCP的 evaluate_paper 完成评分。"""
    user, error = _current_teacher(request)
    if error:
        return error

    form = await request.form(max_fields=1000, max_part_size=64 * 1024 * 1024)
    service_uuid = form.get("service_uuid")
    student_no = (form.get("student_no") or "").strip()
    question_text = (form.get("question_text") or "").strip()
    answer_text = (form.get("answer_text") or "").strip()
    max_score = _normalize_max_score(form.get("max_score"))
    image = form.get("image")
    subject_id_value = _to_int_or_none(form.get("subject_id"))
    exam_id_value = _to_int_or_none(form.get("exam_id"))
    local_package_id = _normalize_local_package_id(form.get("local_package_id"))
    package_fingerprint = (form.get("package_fingerprint") or "").strip()
    quick_fingerprint = (form.get("quick_fingerprint") or "").strip()
    student_no_hash = (form.get("student_no_hash") or "").strip()
    question_no = (form.get("question_no") or "").strip()
    question_label = (form.get("question_label") or question_no or "").strip()
    grading_mode = (form.get("grading_mode") or "").strip()
    is_trial = str(form.get("is_trial") or "").lower() in {"1", "true", "yes"}
    standard_id = _to_int_or_none(form.get("standard_id"))
    standard_version_no = _to_int_or_none(form.get("standard_version_no"))
    question_version_no = _to_int_or_none(form.get("question_version_no"))
    template_id = _to_int_or_none(form.get("template_id"))
    template_name = (form.get("template_name") or "").strip()
    standard_label = (form.get("standard_label") or "").strip()

    if not service_uuid:
        return error_response("请选择MCP服务", code=400, http_status_code=400)
    if not student_no:
        return error_response("缺少学生ID", code=400, http_status_code=400)
    if not question_text:
        return error_response("缺少题目内容", code=400, http_status_code=400)
    safe_student_no = _safe_upload_name(student_no)
    relative_base_folder = (
        Path("media")
        / "teacher_scoring"
        / "temp_grading"
        / str(user["user_id"])
    )
    image_name = ""
    saved_image_path = ""
    if image and getattr(image, "filename", None):
        suffix = Path(image.filename).suffix.lower()
        if suffix not in IMAGE_SUFFIXES:
            suffix = ".png"
        image_name = f"{uuid4().hex}{suffix}"
        student_dir = Path(settings.MCP_BASE_DIR) / relative_base_folder / f"{safe_student_no}_KS"
        student_dir.mkdir(parents=True, exist_ok=True)
        image_path = student_dir / image_name
        image_path.write_bytes(await image.read())
        saved_image_path = str(image_path)

    with get_db() as db:
        _ensure_grading_record_schema()
        service, module = _resolve_grading_service(db, service_uuid)
        if not module:
            return error_response("所选MCP不存在", code=404, http_status_code=400)
        resolved_versions = _resolve_grading_version_metadata(
            db,
            user["user_id"],
            subject_id_value,
            exam_id_value,
            standard_id,
            question_no,
        )
        if resolved_versions:
            standard_version_no, resolved_question_version_no = resolved_versions
            if resolved_question_version_no:
                question_version_no = resolved_question_version_no
            standard_label = _resolved_standard_label(
                question_no,
                standard_version_no,
                question_version_no,
                standard_label,
            )
        # 大题级评分模块（如第四大题项目评分）需要遍历考生提交的文件目录
        grading_package = None
        if subject_id_value and exam_id_value and (local_package_id or package_fingerprint or quick_fingerprint or student_no_hash):
            grading_package, _ = await _resolve_owned_local_package_for_grading(
                db,
                user["user_id"],
                subject_id_value,
                exam_id_value,
                local_package_id,
                package_fingerprint=package_fingerprint,
                quick_fingerprint=quick_fingerprint,
                student_no_hash=student_no_hash,
            )
        student_answer_folder = _resolve_student_answer_folder(grading_package, student_no)
        # SQL 评分需要沙盒建表语句：优先取评分标准项 mcp_params 配置
        # （当前标准缺这道题时回退同科目/考试中含此题号的最新标准项）
        item_mcp_params = _load_standard_item_mcp_params(db, standard_id, question_no, question_version_no) \
            or _load_standard_item_mcp_params_for_exam(db, subject_id_value, exam_id_value, standard_id, question_no, question_version_no)
        grading_context = build_grading_context(
            grading_package,
            student_no,
            question_no,
            mcp_params=item_mcp_params,
            base_dir=settings.MCP_BASE_DIR,
            question_text=_split_grading_context(question_text)[0],
            reference_answer=_split_grading_context(question_text)[1],
            scoring_rubric=_split_grading_context(question_text)[2],
            max_score=max_score,
        )
        grading_context["question_no"] = question_no
        # 考试素材文件夹 → 期望素材名单（JSON）：音频等服务用它与考生
        # 工程/会话文件内记录的素材引用做证据比对，缺素材进复核评语
        grading_context["expected_sources_json"] = _build_expected_sources_json(
            db, subject_id_value, exam_id_value
        )

    if grading_context is None:
        grading_context = {"question_no": question_no}

    try:
        result = _execute_evaluate_paper(
            module=module,
            service=service,
            student_no=safe_student_no,
            media_path=saved_image_path or image_name,
            base_media_folder=_select_grading_base_folder(
                Path(settings.MCP_BASE_DIR) / relative_base_folder,
                student_answer_folder, safe_student_no, image_name
            ),
            question_text=question_text,
            answer_text=answer_text,
            max_score=max_score,
            multi_service=str(form.get("multi_service") or "").lower() in {"1", "true", "yes"},
            answer_folder=student_answer_folder,
            setup_sql=_extract_setup_sql(question_text, item_mcp_params),
            adaptation_rules=item_mcp_params.get("adaptation_rules") if isinstance(item_mcp_params, dict) else None,
            grading_context=grading_context,
            mcp_params=item_mcp_params,
        )
        # 大题级评分服务返回整题结果：单题评阅只取本小问的得分点
        result = _extract_score_point_for_question(result, question_no, max_score)
        # 大题级评分服务返回整题结果：单题评阅只取本小问的得分点
        result = _apply_part3_subject_selection(result, question_no, question_text)
    except Exception as exc:
        mcp_logger.error(f"MCP评分失败: {str(exc)}")
        return error_response(
            f"MCP评分失败: {str(exc)}",
            code=400 if isinstance(exc, ValueError) else 500,
            http_status_code=400 if isinstance(exc, ValueError) else 500
        )

    response_payload = {
        "status": "success",
        "student_no": student_no,
        "service_uuid": str(service_uuid),
        "image_name": image_name,
        "question_text": question_text,
        "answer_text": answer_text,
        "answer_file_names": list(form.getlist("answer_file_names") or []),
        "max_score": max_score,
        "question_no": question_no,
        "question_label": question_label,
        "grading_mode": grading_mode,
        "standard_id": standard_id,
        "standard_version_no": standard_version_no,
        "question_version_no": question_version_no,
        "template_id": template_id,
        "template_name": template_name,
        "standard_label": standard_label,
        "result": result,
    }

    if (
        not is_trial and subject_id_value and exam_id_value
        and (local_package_id or package_fingerprint or quick_fingerprint or student_no_hash)
        and not (isinstance(result, dict) and result.get("status") in {"error", "manual"})
    ):
        try:
            with get_db() as db:
                local_package, save_lookup_message = await _resolve_owned_local_package_for_grading(
                    db,
                    user["user_id"],
                    subject_id_value,
                    exam_id_value,
                    local_package_id,
                    package_fingerprint=package_fingerprint,
                    quick_fingerprint=quick_fingerprint,
                    student_no_hash=student_no_hash,
                )
                if local_package:
                    record = _save_local_grading_record(
                        db,
                        user_id=user["user_id"],
                        subject_id=subject_id_value,
                        exam_id=exam_id_value,
                        local_package=local_package,
                        payload={
                            **response_payload,
                            "mcp_service_id": str(service_uuid),
                            "is_trial": is_trial,
                        },
                    )
                    final_updates, _zeroed = _apply_database_q4_route_selection(
                        db, local_package, student_no
                    )
                    if final_updates:
                        for update in final_updates:
                            _set_formal_score_on_student_json(local_package, **update)
                    db.commit()
                    response_payload["grading_record"] = _grading_record_to_dict(record)
                elif save_lookup_message:
                    response_payload["save_error"] = save_lookup_message
        except Exception as exc:
            mcp_logger.error(f"保存本地评分结果失败: {str(exc)}")
            response_payload["save_error"] = str(exc)

    return success_response(response_payload)



# ==================== 异步批量评阅任务 ====================
# 批量评阅按“题 × 考生”拆分目标，在线程池中并发调用评分服务（阻塞的 MCP
# 调用不占用事件循环），每完成一个目标立即落一条评分记录；全部完成后
# 统一把分数写回考生 JSON。任务状态保存在进程内存中（评阅记录本身已逐题
# 落库，进程重启只会丢失进度展示，不会丢失已完成的评分）。



async def grade_batch_with_mcp(request: Request):
    """Batch grade multiple selected questions with per-question MCP config."""
    user, error = _current_teacher(request)
    if error:
        return error

    parsed, parse_error = await _parse_grade_batch_form(request)
    if parse_error:
        return parse_error
    form = parsed["form"]
    mode = parsed["mode"]
    subject_id_value = parsed["subject_id_value"]
    exam_id_value = parsed["exam_id_value"]
    local_package_id = parsed["local_package_id"]
    package_fingerprint = parsed["package_fingerprint"]
    quick_fingerprint = parsed["quick_fingerprint"]
    student_no_hash = parsed["student_no_hash"]
    is_trial = parsed["is_trial"]
    targets = parsed["targets"]

    # 预读作答截图字节（UploadFile 读取是异步的；单题处理只使用字节）
    images: dict[str, dict[str, Any]] = {}
    for target in targets:
        field = str(target.get("image_field") or "")
        if not field or field in images:
            continue
        image = form.get(field)
        if image and getattr(image, "filename", None):
            images[field] = {"bytes": await image.read(), "filename": image.filename}

    relative_base_folder = (
        Path("media")
        / "teacher_scoring"
        / "temp_grading"
        / str(user["user_id"])
    )
    absolute_base_folder = Path(settings.MCP_BASE_DIR) / relative_base_folder
    pending_student_json_updates: list[dict[str, Any]] = []
    results: list[dict[str, Any]] = []

    with get_db() as db:
        _ensure_grading_record_schema()
        local_package, save_lookup_message = None, ""
        if subject_id_value and exam_id_value and (local_package_id or package_fingerprint or quick_fingerprint or student_no_hash):
            local_package, save_lookup_message = await _resolve_owned_local_package_for_grading(
                db,
                user["user_id"],
                subject_id_value,
                exam_id_value,
                local_package_id,
                package_fingerprint=package_fingerprint,
                quick_fingerprint=quick_fingerprint,
                student_no_hash=student_no_hash,
            )
        else:
            save_lookup_message = "缺少 subject_id、exam_id、本地试卷包ID或指纹，无法保存本地评分记录"
        ctx = {
            "db": db,
            "user_id": user["user_id"],
            "mode": mode,
            "is_trial": is_trial,
            "subject_id": subject_id_value,
            "exam_id": exam_id_value,
            "local_package": local_package,
            "save_lookup_message": save_lookup_message,
            "images": images,
            "absolute_base_folder": str(absolute_base_folder),
            "pending_updates": pending_student_json_updates,
        }
        for index, target in enumerate(targets):
            results.extend(_process_batch_grading_target(target, index, ctx))
        zeroed_map = {}
        try:
            if local_package_id and subject_id_value and exam_id_value:
                # 正式评阅的分数写回：整批结束后统一应用到学生 JSON，
                # 避免每条记录整体重写 parsed_students（3MB+）导致 GB 级写放大
                if pending_student_json_updates and local_package is not None:
                    student_nos = list(dict.fromkeys(
                        str(update.get("student_no") or "").strip()
                        for update in pending_student_json_updates
                    ))
                    for student_no in [item for item in student_nos if item]:
                        # 数据库第四大题二选一：先收口，再写回最终分数
                        final_updates, zeroed = _apply_database_q4_route_selection(
                            db, local_package, student_no
                        )
                        if not final_updates:
                            final_updates = [
                                update for update in pending_student_json_updates
                                if str(update.get("student_no") or "").strip() == student_no
                            ]
                        for update in final_updates:
                            try:
                                _set_formal_score_on_student_json(
                                    local_package,
                                    student_no=update["student_no"],
                                    question_no=update["question_no"],
                                    score=update["score"],
                                    comment=update["comment"],
                                )
                            except Exception as update_exc:
                                mcp_logger.error(
                                    f"写回考生 JSON 分数失败: student_no={update.get('student_no')}, "
                                    f"question_no={update.get('question_no')}, error={str(update_exc)}"
                                )
                        for question_no, score, comment in zeroed:
                            zeroed_map[(student_no, question_no)] = (score, comment)
                db.commit()
        except Exception as exc:
            mcp_logger.error(f"保存批量本地评分结果失败: {str(exc)}")
            db.rollback()
        _patch_q4_route_results(results, zeroed_map)
    success_count = len([item for item in results if item.get("status") != "failed"])
    failed_count = len(results) - success_count
    return success_response({
        "status": "success" if failed_count == 0 else "partial_success",
        "mode": mode,
        "total": len(results),
        "success_count": success_count,
        "failed_count": failed_count,
        "results": results,
    })





async def grade_batch_with_mcp_async(request: Request):
    """异步批量评阅：解析请求后立即返回任务 ID，评分在线程池中并发执行。

    请求体与 /grade-batch-with-mcp 完全一致。并发线程数自动等于本次提交
    的目标数（整卷提交即试卷题目数，题与题并行、卷与卷并行），无需配置。
    前端通过 GET /grade-batch-jobs/{job_id} 轮询进度；任务完成后 results
    字段与同步接口的返回完全同形。
    """
    user, error = _current_teacher(request)
    if error:
        return error
    parsed, parse_error = await _parse_grade_batch_form(request)
    if parse_error:
        return parse_error
    form = parsed["form"]
    mode = parsed["mode"]
    subject_id_value = parsed["subject_id_value"]
    exam_id_value = parsed["exam_id_value"]
    local_package_id = parsed["local_package_id"]
    package_fingerprint = parsed["package_fingerprint"]
    quick_fingerprint = parsed["quick_fingerprint"]
    student_no_hash = parsed["student_no_hash"]
    is_trial = parsed["is_trial"]
    targets = parsed["targets"]

    # 预读作答截图字节（UploadFile 读取是异步的；工作线程只使用字节）
    images: dict[str, dict[str, Any]] = {}
    for target in targets:
        field = str(target.get("image_field") or "")
        if not field or field in images:
            continue
        image = form.get(field)
        if image and getattr(image, "filename", None):
            images[field] = {"bytes": await image.read(), "filename": image.filename}

    relative_base_folder = (
        Path("media")
        / "teacher_scoring"
        / "temp_grading"
        / str(user["user_id"])
    )
    absolute_base_folder = str(Path(settings.MCP_BASE_DIR) / relative_base_folder)

    _purge_stale_grading_jobs()
    job_id = f"grade-{user['user_id']}-{uuid4().hex[:12]}"
    ctx: dict[str, Any] = {
        "user_id": user["user_id"],
        "mode": mode,
        "is_trial": is_trial,
        "subject_id": subject_id_value,
        "exam_id": exam_id_value,
        "local_package_id": local_package_id,
        "package_fingerprint": package_fingerprint,
        "quick_fingerprint": quick_fingerprint,
        "student_no_hash": student_no_hash,
        "local_package": None,
        "save_lookup_message": "",
        "images": images,
        "absolute_base_folder": absolute_base_folder,
        "pending_updates": [],
    }

    with get_db() as db:
        _ensure_grading_record_schema()
        if subject_id_value and exam_id_value and (local_package_id or package_fingerprint or quick_fingerprint or student_no_hash):
            local_package, save_lookup_message = await _resolve_owned_local_package_for_grading(
                db,
                user["user_id"],
                subject_id_value,
                exam_id_value,
                local_package_id,
                package_fingerprint=package_fingerprint,
                quick_fingerprint=quick_fingerprint,
                student_no_hash=student_no_hash,
            )
            ctx["local_package"] = local_package
            ctx["save_lookup_message"] = save_lookup_message or ""

    with _GRADING_JOBS_LOCK:
        _GRADING_JOBS[job_id] = {
            "job_id": job_id,
            "status": "running",
            "mode": mode,
            "is_trial": is_trial,
            "total": len(targets),
            "completed": 0,
            # 按考生聚合的进度（一个考生的全部评分单元完成才算该考生完成）
            "student_total": len({str(t.get("student_no") or "").strip() for t in targets if str(t.get("student_no") or "").strip()}),
            "completed_students": 0,
            "success_count": 0,
            "failed_count": 0,
            "results": [],
            "warnings": [],
            "error": None,
            "created_at": datetime.now().timestamp(),
            "created_at_text": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "user_id": user["user_id"],
        }

    threading.Thread(target=_run_grading_batch_job, args=(job_id, ctx, targets), daemon=True).start()
    return success_response({
        "job_id": job_id,
        "status": "running",
        "total": len(targets),
        "student_total": len({str(t.get("student_no") or "").strip() for t in targets if str(t.get("student_no") or "").strip()}),
    }, message="批量评阅任务已提交", code=0)


async def grade_batch_job_status(request: Request):
    """查询异步批量评阅任务的进度；status=completed 时 results 与同步接口同形。"""
    user, error = _current_teacher(request)
    if error:
        return error
    job_id = str(request.path_params.get("job_id") or "")
    _purge_stale_grading_jobs()
    with _GRADING_JOBS_LOCK:
        job = _GRADING_JOBS.get(job_id)
        if not job or job.get("user_id") != user["user_id"]:
            return error_response("评阅任务不存在或已过期", code=404, http_status_code=404)
        snapshot = dict(job)
        snapshot["results"] = list(job.get("results") or [])
    return success_response(snapshot, code=0)



async def package_detail(request: Request):
    if request.method == "GET":
        return await get_package(request)
    if request.method == "DELETE":
        return await delete_package(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)


async def subject_exams(request: Request):
    if request.method == "GET":
        return await list_exams(request)
    if request.method == "POST":
        return await create_exam(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)


async def export_local_package_results_excel(request: Request):
    """导出评分记录表（biz_local_grading_record）内容为 Excel。

    每行 = 一条正式评分记录（is_trial=false）。列标题使用英文 snake_case 字段名
    （客户《正式评阅结果-导出JSON字段说明》已定义的沿用其命名：id/comment/answer
    等，未定义的列自行命名）。作答截图列仅输出考生作答图片（内嵌评阅派发时上传的
    截图，文件缺失时降级为文件名文本）；题干素材图（跨考生重复的解析图、考生收到的
    "素材"目录图）不是作答内容，不输出。同一考生同一大题只保留当前评分结构下的一级
    记录，历史结构遗留的大题级/小题级重复行不再导出。
    """
    user, error = _current_teacher(request)
    if error:
        return error
    subject_id, subject_id_error = _get_subject_id(request)
    if subject_id_error:
        return subject_id_error
    exam_id, exam_id_error = _get_exam_id(request)
    if exam_id_error:
        return exam_id_error
    local_package_id = _normalize_local_package_id(request.path_params.get("local_package_id"))
    if not local_package_id:
        return error_response("本地试卷包ID不正确", code=400, http_status_code=400)

    # 考试院题号对照：qid_mapping 为 JSON（{本系统题号: 考试院题号}），
    # 由前端"导出题号对照"弹窗收集。未提供的题目该列为空。
    qid_mapping: dict[str, str] = {}
    qid_mapping_raw = str(request.query_params.get("qid_mapping") or "").strip()
    if qid_mapping_raw:
        try:
            parsed_mapping = json.loads(qid_mapping_raw)
            if isinstance(parsed_mapping, dict):
                qid_mapping = {
                    str(key).strip(): str(value).strip()
                    for key, value in parsed_mapping.items()
                    if str(value).strip()
                }
        except ValueError:
            qid_mapping = {}

    def _format_time(value: Any) -> str:
        try:
            return value.strftime("%Y-%m-%d %H:%M:%S") if value else ""
        except Exception:
            return ""

    with get_db() as db:
        package = db.execute(select(BizLocalExamPackage).where(
            BizLocalExamPackage.local_package_id == local_package_id,
            BizLocalExamPackage.subject_id == subject_id,
            BizLocalExamPackage.exam_id == exam_id,
            _record_access_condition(BizLocalExamPackage, user["user_id"]),
        )).scalar_one_or_none()
        if not package:
            return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)
        record_rows = db.execute(select(BizLocalGradingRecord).where(
            BizLocalGradingRecord.local_package_id == local_package_id,
            _record_access_condition(BizLocalGradingRecord, user["user_id"]),
            BizLocalGradingRecord.is_trial.is_(False),
        ).order_by(
            # 考号按“位数 → 字典序”排序：纯数字考号位数不同（如 299 与 12005）
            # 时字符串升序会把 299 排到 12005 之后，看起来乱序；
            # 先比长度再比字典序，等价于数值升序，且兼容带前缀的考号（32A310…）
            func.length(BizLocalGradingRecord.student_no).asc(),
            BizLocalGradingRecord.student_no.asc(),
            BizLocalGradingRecord.graded_at.desc(),
            BizLocalGradingRecord.record_id.desc(),
        )).scalars().all()

        # 考生答案来源①：答案抽取归属结果（biz_candidate_assignment）
        # 每考生一份：题号 → 答案文件名 / 按题挂靠的抽取字段
        assignment_by_student: dict[str, dict[str, Any]] = {}
        assignment_rows = db.execute(select(BizCandidateAssignment).where(
            BizCandidateAssignment.local_package_id == local_package_id,
            _record_access_condition(BizCandidateAssignment, user["user_id"]),
        )).scalars().all()
        for assignment in assignment_rows:
            payload = assignment.assignment_json
            if isinstance(payload, str):
                try:
                    payload = json.loads(payload)
                except (TypeError, ValueError):
                    payload = {}
            if not isinstance(payload, dict):
                continue
            section = payload.get("student") or {}
            student_no = str(section.get("studentId") or assignment.student_no or "").strip()
            files_by_question: dict[str, list[str]] = {}
            for question in section.get("questions") or []:
                if not isinstance(question, dict):
                    continue
                names = [
                    str(file.get("fileName") or file.get("file_name") or "").strip()
                    for file in question.get("files") or []
                    if isinstance(file, dict) and str(file.get("fileName") or "").strip()
                ]
                names = [name for name in names if name]
                code = str(question.get("questionCode") or "").strip()
                if code:
                    files_by_question[code] = names
                    # 归一化键：Q1.1/Q1-1 → 1.1，与评阅记录题号对齐
                    normalized_code = re.sub(r"^Q", "", code.upper()).replace("-", ".")
                    if normalized_code and normalized_code != code:
                        files_by_question.setdefault(normalized_code, names)
            contents_by_question = {
                str(entry.get("questionNo") or "").strip(): entry
                for entry in section.get("questionContents") or []
                if isinstance(entry, dict)
            }
            assignment_by_student[student_no] = {
                "files": files_by_question,
                "contents": contents_by_question,
            }

        # 考生答案来源②：解析结构里的作答文本与插图（biz_local_exam_package.parsed_students）
        # 同时记录小题级（"1.1"、"1.2"…）与大题级（"1"），避免多小题大题在
        # 导出时把所有小题拼成一整段复用到每道小题的 answer 列；同时收集
        # 各题的文档插图及角色标注（image_roles），供 images 列按纯路径输出。
        parsed_answer_texts: dict[str, dict[str, str]] = {}
        parsed_sub_majors: dict[str, set[str]] = {}
        parsed_question_images: dict[str, dict[str, tuple[list[str], dict[str, str]]]] = {}

        def _collect_node_images(node: dict[str, Any]) -> tuple[list[str], dict[str, str]]:
            raw_paths: list[str] = []
            for img in node.get("images") or []:
                if isinstance(img, str) and img.strip():
                    raw_paths.append(img.strip())
                elif isinstance(img, dict):
                    val = str(img.get("relative_path") or img.get("path") or img.get("storage_path") or img.get("url") or img.get("name") or "").strip()
                    if val:
                        raw_paths.append(val)
            raw_answer = str(node.get("answer") or "")
            for match in re.finditer(r"----(media/[^-\n]+)----", raw_answer):
                token = match.group(1).strip()
                if token:
                    raw_paths.append(token)
            deduped: list[str] = []
            seen_lower: set[str] = set()
            for item in raw_paths:
                norm = re.sub(r"^image/?media/", "media/", item.replace("\\", "/"), flags=re.IGNORECASE).strip()
                if not norm or "blank_paper/" in norm.lower():
                    continue
                low = norm.lower()
                if low not in seen_lower:
                    seen_lower.add(low)
                    deduped.append(norm)
            roles_raw = node.get("image_roles")
            roles: dict[str, str] = {}
            if isinstance(roles_raw, dict):
                for rk, rv in roles_raw.items():
                    norm_k = re.sub(r"^image/?media/", "media/", str(rk or "").replace("\\", "/"), flags=re.IGNORECASE).strip()
                    role_v = str(rv or "").strip()
                    if norm_k and role_v:
                        roles[norm_k] = role_v
            return deduped, roles

        for student in package.parsed_students or []:
            if not isinstance(student, dict):
                continue
            student_no = str(student.get("id") or "").strip()
            if not student_no:
                continue
            per_question: dict[str, str] = {}
            per_images: dict[str, tuple[list[str], dict[str, str]]] = {}
            sub_majors: set[str] = set()
            for major_index, major in enumerate(student.get("result") or [], 1):
                if not isinstance(major, dict):
                    continue
                major_key = str(major_index)
                subs = major.get("sub_question")
                if isinstance(subs, list) and subs:
                    sub_majors.add(major_key)
                    sub_texts: list[str] = []
                    major_imgs: list[str] = []
                    major_roles: dict[str, str] = {}
                    for sub_index, sub in enumerate(subs, 1):
                        if not isinstance(sub, dict):
                            continue
                        sub_key = f"{major_key}.{sub_index}"
                        sub_text = str(sub.get("answer") or "").strip()
                        if sub_text:
                            per_question[sub_key] = sub_text
                            sub_texts.append(sub_text)
                        sub_imgs, sub_roles = _collect_node_images(sub)
                        if sub_imgs:
                            per_images[sub_key] = (sub_imgs, sub_roles)
                            for p in sub_imgs:
                                if p not in major_imgs:
                                    major_imgs.append(p)
                            major_roles.update(sub_roles)
                    major_text = str(major.get("answer") or "").strip() or "\n".join(sub_texts)
                    if major_text:
                        per_question[major_key] = major_text
                    own_imgs, own_roles = _collect_node_images(major)
                    merged_imgs = list(dict.fromkeys(own_imgs + major_imgs))
                    merged_roles = {**major_roles, **own_roles}
                    if merged_imgs:
                        per_images[major_key] = (merged_imgs, merged_roles)
                else:
                    text = str(major.get("answer") or "").strip()
                    if text:
                        per_question[major_key] = text
                    own_imgs, own_roles = _collect_node_images(major)
                    if own_imgs:
                        per_images[major_key] = (own_imgs, own_roles)
            if per_question:
                parsed_answer_texts[student_no] = per_question
            if sub_majors:
                parsed_sub_majors[student_no] = sub_majors
            if per_images:
                parsed_question_images[student_no] = per_images

    # 题干素材图识别：题干插图随答卷模板进入每名考生的解析图片（parsed/media/），
    # 跨考生完全相同的解析图视为题干图；考生收到的"素材"目录里的图片同理。
    # 题干图不是考生的作答内容，导出时不作为作答截图输出。
    stem_image_hashes: set[str] = set()
    parsed_storage = str(package.parsed_storage_path or "").strip()
    if parsed_storage:
        parsed_root = Path(settings.MCP_BASE_DIR) / parsed_storage
        parsed_media = parsed_root / "parsed" / "media"
        if parsed_media.is_dir():
            owners_by_hash: dict[str, set[str]] = {}
            for image_file in parsed_media.glob("*_KS/*"):
                if not image_file.is_file():
                    continue
                try:
                    digest = hashlib.md5(image_file.read_bytes()).hexdigest()
                except OSError:
                    continue
                owners_by_hash.setdefault(digest, set()).add(image_file.parent.name)
            stem_image_hashes.update(
                digest for digest, owners in owners_by_hash.items() if len(owners) >= 2
            )
        input_dir_for_materials = parsed_root / "input"
        if input_dir_for_materials.is_dir():
            skip_material_scan_dirs = {
                "adobe premiere pro auto-save", "recoveryprojects",
                "adobe premiere pro audio previews", "adobe premiere pro video previews",
                "media cache", "media cache files", "library", "temp", "obj", "bin",
                "node_modules", ".git", ".vs", ".venv", "venv", "__pycache__",
            }
            for current, directories, filenames in os.walk(input_dir_for_materials, onerror=lambda _err: None):
                current_path = Path(current)
                if current_path.name == "素材":
                    for fname in filenames:
                        material_file = current_path / fname
                        if material_file.suffix.lower() not in IMAGE_SUFFIXES:
                            continue
                        try:
                            if material_file.is_file():
                                stem_image_hashes.add(hashlib.md5(material_file.read_bytes()).hexdigest())
                        except OSError:
                            continue
                    directories[:] = []
                    continue
                directories[:] = [
                    name for name in directories
                    if not name.startswith(".") and name.lower() not in skip_material_scan_dirs
                ]

    # 同一（考生，题号）只保留最新一条：记录已按评阅时间倒序，首次出现即最新
    seen_questions: set[tuple[str, str]] = set()
    latest_records: list[BizLocalGradingRecord] = []
    for record in record_rows:
        key = (str(record.student_no or ""), str(record.question_no or ""))
        if key in seen_questions:
            continue
        seen_questions.add(key)
        latest_records.append(record)

    # 大题/小题层级择新：同一考生同一大题下，大题级记录（题号不带小数点，如"2"）
    # 与小题级记录（如"2.1"）并存时，其中一级必然是历史结构遗留（旧标准按大题整题
    # 评分、新标准拆小题评分，或反之）。保留评阅时间较新的一级，丢弃另一级，
    # 避免每名考生导出多余的历史行。
    family_records: dict[tuple[str, str], list[BizLocalGradingRecord]] = {}
    for record in latest_records:
        family_key = (str(record.student_no or ""), str(record.question_no or "").split(".", 1)[0])
        family_records.setdefault(family_key, []).append(record)

    stale_keys: set[tuple[str, str]] = set()
    for (student_key, _major_no), group in family_records.items():
        bare_records = [r for r in group if "." not in str(r.question_no or "")]
        sub_records = [r for r in group if "." in str(r.question_no or "")]
        if not bare_records or not sub_records:
            continue
        newest_bare = max((r.graded_at or datetime.min for r in bare_records), default=datetime.min)
        newest_sub = max((r.graded_at or datetime.min for r in sub_records), default=datetime.min)
        outdated = sub_records if newest_bare >= newest_sub else bare_records
        for record in outdated:
            stale_keys.add((student_key, str(record.question_no or "")))

    latest_records = [
        record for record in latest_records
        if (str(record.student_no or ""), str(record.question_no or "")) not in stale_keys
    ]

    # 题号数值感知排序（"2" 排在 "10" 前、"1.1" 紧跟 "1"）；
    # 考号按“位数 → 字典序”排序：纯数字考号位数不同（如 299 与 12005）时
    # 字符串升序会把 299 排到 12005 之后，等价于数值升序的口径与此保持一致
    def _question_sort_key(record: BizLocalGradingRecord):
        major, _, sub = str(record.question_no or "").partition(".")
        student_no = str(record.student_no or "")
        return (
            len(student_no),
            student_no,
            int(major) if major.isdigit() else 9999,
            int(sub) if sub.isdigit() else -1,
            -(record.graded_at.timestamp() if record.graded_at else 0),
        )

    record_rows = sorted(latest_records, key=_question_sort_key)

    def _ordered_answer_fields(fields: Any) -> list[str]:
        # 字段展示顺序与前端 orderAssignmentFields 同口径
        entries = fields if isinstance(fields, dict) else {}
        fixed = ("大模型名称", "大模型特点", "选择原因", "合适提示词")
        ordered = [f"{key}：{str(entries.get(key) or '').strip()}" for key in fixed if str(entries.get(key) or "").strip()]
        rest = [f"{key}：{str(value).strip()}" for key, value in entries.items() if key not in fixed and str(value or "").strip()]
        return ordered + rest

    def _clean_export_answer_text(value: Any) -> str:
        text = str(value or "").strip()
        if not text:
            return ""
        # answer 列只保留考生文本作答：剥离文档插图占位符及（题目配图/考生截图）标注，
        # 考生提交的截图路径统一输出到 images 列。
        text = re.sub(r"----media/[^-\n]+----\s*(?:（(?:题目配图|考生截图)）)?", "", text)
        text = re.sub(r"（(?:题目配图|考生截图)）", "", text)
        text = re.sub(r"[ \t]+\n", "\n", text)
        text = re.sub(r"\n{3,}", "\n\n", text)
        return text.strip()

    def _candidate_answer(student_no: str, question_no: str, record_answer_text: Any = "") -> str:
        """考生答案：优先答案文件名，其次按题挂靠的抽取字段/小题文本，最后解析结构里的对应小题文本。"""
        assignment = assignment_by_student.get(student_no) or {}
        files_by_question = assignment.get("files") or {}
        contents_by_question = assignment.get("contents") or {}
        texts = parsed_answer_texts.get(student_no) or {}
        sub_majors = parsed_sub_majors.get(student_no) or set()
        major = question_no.split(".")[0]
        is_sub_question = "." in question_no

        names = (
            files_by_question.get(question_no)
            or files_by_question.get(f"Q{question_no}")
            or ([] if is_sub_question else (files_by_question.get(major) or files_by_question.get(f"Q{major}") or []))
        )
        if names:
            return "；".join(names)

        # 按题号精确匹配归属抽取内容；仅当该大题未按小题拆分挂靠时才回退大题号（如 11A1 的 1.1 → 1）
        has_dotted_content_for_major = any(
            re.sub(r"^Q", "", str(key).strip().upper()).startswith(f"{major}.")
            for key in contents_by_question.keys()
        )
        content = contents_by_question.get(question_no) or contents_by_question.get(f"Q{question_no}")
        if not content and (not is_sub_question or not has_dotted_content_for_major):
            content = contents_by_question.get(major) or contents_by_question.get(f"Q{major}")
        if content:
            fields_text = " || ".join(_ordered_answer_fields(content.get("fields") or {}))
            if fields_text:
                return fields_text
            content_answer_text = _clean_export_answer_text(content.get("answerText"))
            if content_answer_text:
                return content_answer_text

        # 按小题精确匹配解析作答文本；已拆小题的大题不回退大题拼接文本，避免 1.1/1.2/1.3 整段复用
        exact_text = _clean_export_answer_text(texts.get(question_no) or texts.get(f"Q{question_no}"))
        if exact_text:
            return exact_text
        if not is_sub_question or major not in sub_majors:
            major_text = _clean_export_answer_text(texts.get(f"Q{major}") or texts.get(major))
            if major_text:
                return major_text

        # 兜底：若该大题归属了整题文件（如 33A Q3 仅挂在大题号下且小题无文本），再回退大题文件
        if is_sub_question:
            fallback_record_text = _clean_export_answer_text(record_answer_text)
            if fallback_record_text:
                return fallback_record_text
            major_files = files_by_question.get(major) or files_by_question.get(f"Q{major}") or []
            if major_files:
                return "；".join(major_files)
            return ""
        return _clean_export_answer_text(record_answer_text)

    def _resolve_screenshot_path(record: BizLocalGradingRecord) -> Path | None:
        """定位评阅派发时上传的作答截图（temp_grading/{用户ID}/{考号}_KS/文件名）。"""
        image_name = str(record.image_name or "").strip()
        if not image_name:
            return None
        safe_student = _safe_upload_name(str(record.student_no or ""))
        root = Path(settings.MCP_BASE_DIR) / "media" / "teacher_scoring" / "temp_grading"
        if not root.is_dir():
            return None
        candidates = [root / str(record.creator_id or "") / f"{safe_student}_KS" / image_name]
        try:
            candidates.extend(
                user_dir / f"{safe_student}_KS" / image_name
                for user_dir in root.iterdir() if user_dir.is_dir()
            )
        except OSError:
            pass
        for candidate in candidates:
            if candidate.is_file():
                return candidate
        return None

    parsed_root_dir = (Path(settings.MCP_BASE_DIR) / parsed_storage) if parsed_storage else None

    def _is_stem_parsed_image(image_path: str, image_roles: dict[str, str]) -> bool:
        """判断解析文档中的插图是否为题干配图：优先用 image_roles，其次比对 stem_image_hashes。"""
        norm = image_path.replace("\\", "/").strip()
        if not norm or "blank_paper/" in norm.lower():
            return True
        for role_key, role_val in image_roles.items():
            if norm == role_key or norm.endswith("/" + role_key):
                return role_val != "考生截图"
        if stem_image_hashes and parsed_root_dir is not None:
            for candidate in (parsed_root_dir / "parsed" / norm, parsed_root_dir / norm):
                if candidate.is_file():
                    try:
                        return hashlib.md5(candidate.read_bytes()).hexdigest() in stem_image_hashes
                    except OSError:
                        return False
        return False

    def _candidate_images(student_no: str, question_no: str, record: BizLocalGradingRecord) -> str:
        """导出 images 列（纯路径文本，不内嵌图片）：优先该题解析出的考生截图路径，兜底 record.image_name。"""
        student_imgs = parsed_question_images.get(student_no) or {}
        sub_majors = parsed_sub_majors.get(student_no) or set()
        major = question_no.split(".")[0]
        is_sub_question = "." in question_no

        entry = student_imgs.get(question_no) or student_imgs.get(f"Q{question_no}")
        if not entry and (not is_sub_question or major not in sub_majors):
            entry = student_imgs.get(f"Q{major}") or student_imgs.get(major)

        paths: list[str] = []
        if entry:
            img_list, img_roles = entry
            for img_path in img_list:
                if not _is_stem_parsed_image(img_path, img_roles) and img_path not in paths:
                    paths.append(img_path)
            if paths:
                return "；".join(paths)

        # 兜底：没有解析插图清单时（如旧包单独上传的作答截图），若非题干图则输出路径/文件名
        image_name = str(record.image_name or "").strip()
        if not image_name:
            return ""
        # 如果本题已存在明确的 image_roles 标注且全部都是题目配图，不再用 record.image_name 回退
        if entry:
            _, img_roles = entry
            if img_roles and all(
                role_val != "考生截图"
                for role_key, role_val in img_roles.items()
                if role_key.endswith("/" + image_name) or role_key == image_name
            ):
                return ""
        screenshot_path = _resolve_screenshot_path(record)
        if screenshot_path:
            try:
                if hashlib.md5(screenshot_path.read_bytes()).hexdigest() in stem_image_hashes:
                    return ""
            except OSError:
                pass
        if "/" in image_name or "\\" in image_name:
            return image_name.replace("\\", "/")
        return f"media/{student_no}_KS/{image_name}" if student_no else image_name

    from openpyxl import Workbook
    from openpyxl.styles import Font

    workbook = Workbook()
    worksheet = workbook.active
    worksheet.title = "评分记录"
    worksheet.append([
        "id", "question_no", "qid", "standard_version", "max_score", "total_score",
        "answer", "images", "comment", "needs_review", "review_summary", "graded_at", "updated_at",
    ])
    for cell in worksheet[1]:
        cell.font = Font(bold=True)

    # 作答截图列直接输出考生截图路径文本（不做图片可视化内嵌）
    for record in record_rows:
        student_no = str(record.student_no or "")
        question_no = str(record.question_no or "")
        worksheet.append([
            student_no,
            question_no,
            qid_mapping.get(question_no, ""),
            int(record.standard_version_no) if record.standard_version_no is not None else "",
            float(record.max_score) if record.max_score is not None else "",
            float(record.score) if record.score is not None else "",
            _candidate_answer(student_no, question_no, record.answer_text),
            _candidate_images(student_no, question_no, record),
            str(record.grading_desc or ""),
            int(getattr(record, "needs_review", 0) or 0),
            str(getattr(record, "review_summary", "") or ""),
            _format_time(record.graded_at),
            _format_time(record.updated_at),
        ])

    for column, width in (("A", 24), ("B", 10), ("C", 12), ("D", 14), ("E", 10), ("F", 10), ("G", 40), ("H", 38), ("I", 60), ("J", 12), ("K", 24), ("L", 20), ("M", 20)):
        worksheet.column_dimensions[column].width = width

    buffer = io.BytesIO()
    workbook.save(buffer)
    payload = buffer.getvalue()

    filename = quote("评分记录.xlsx")
    return StreamingResponse(
        io.BytesIO(payload),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={
            "Content-Disposition": f"attachment; filename=\"grading_records.xlsx\"; filename*=UTF-8''{filename}",
        },
    )


def get_router():
    # biz_exam.blank_paper_json 为后补列（模型已映射），启动时先补齐，
    # 避免任何 select(BizExam) 因列缺失直接报 Unknown column。
    _ensure_exam_blank_paper_column()
    # biz_exam.material_path（考试素材文件夹）同理后补
    _ensure_exam_material_column()
    # 阅卷标准的结构快照列同理（新建标准时从空白卷复制，之后冻结）。
    _ensure_grading_standard_structure_column()
    return [
        Route("/subject-assignments", manage_subject_assignments, methods=["GET", "PUT"]),
        Route("/subjects", list_subjects, methods=["GET"]),
        Route("/subjects", create_subject, methods=["POST"]),
        Route("/exams", list_all_exams, methods=["GET"]),
        Route("/grade-with-mcp", grade_with_mcp, methods=["POST"]),
        Route("/grade-batch-with-mcp", grade_batch_with_mcp, methods=["POST"]),
        Route("/grade-batch-with-mcp-async", grade_batch_with_mcp_async, methods=["POST"]),
        Route("/grade-batch-jobs/{job_id}", grade_batch_job_status, methods=["GET"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/{local_package_id}/export-excel", export_local_package_results_excel, methods=["GET"]),
        Route("/packages", list_all_packages, methods=["GET"]),
        Route("/answer-uploads", answer_uploads, methods=["GET", "POST", "DELETE"]),
        Route("/answer-uploads/{upload_id}/parse", parse_answer_upload, methods=["POST"]),
        Route("/answer-uploads/{upload_id}/assignments", extract_answer_upload_assignments, methods=["POST"]),
        Route("/grading-tasks", grading_tasks, methods=["GET", "POST"]),
        Route("/grading-tasks/{task_id}", grading_tasks, methods=["DELETE", "PUT"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/process", process_local_package, methods=["POST"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages", register_local_package, methods=["POST"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/{local_package_id}/candidate-assignments", get_candidate_assignments, methods=["GET"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/{local_package_id}/reference-answers/import", import_local_package_reference_answers, methods=["POST"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/{local_package_id}/results-data", get_local_package_results_data, methods=["GET"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/{local_package_id}", local_package_detail, methods=["GET", "DELETE"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/{local_package_id}/structure", get_local_package_structure, methods=["GET"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/{local_package_id}/files", get_local_package_file, methods=["GET"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/{local_package_id}/open-answer-folder", open_student_answer_folder, methods=["POST"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/{local_package_id}/grading-records", local_grading_records, methods=["GET", "POST"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/{local_package_id}/grading-records/round-update", update_local_grading_round, methods=["POST"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/local-packages/{local_package_id}/grading-records/batch-delete", delete_local_grading_records, methods=["POST"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/packages/{package_id}/answers/{answer_id}/files/{file_id}", get_answer_image, methods=["GET"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/packages/{package_id}/answers/{answer_id}/files", list_answer_files, methods=["GET"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/packages/{package_id}/answers", list_answer_sheets, methods=["GET"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/packages/{package_id}", package_detail, methods=["GET", "DELETE"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/packages", exam_packages, methods=["GET", "POST"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/grading-standards/versions", list_grading_standard_versions, methods=["GET"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/grading-standards/{standard_id}", update_grading_standard, methods=["PUT"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/grading-standards/{standard_id}", delete_grading_standard, methods=["DELETE"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/grading-templates/{template_id}", update_grading_template, methods=["PUT"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/grading-templates/{template_id}", delete_grading_template, methods=["DELETE"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/grading-templates/{template_id}/copy", copy_grading_template, methods=["POST"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/grading-templates", exam_grading_templates, methods=["GET", "POST"]),
        Route("/subjects/{subject_id}/exams/{exam_id}/grading-standards", exam_grading_standards, methods=["GET", "POST"]),
        Route("/subjects/{subject_id}/exams/{exam_id}", exam_detail, methods=["GET", "PUT", "DELETE"]),
        Route("/subjects/{subject_id}/exams", subject_exams, methods=["GET", "POST"]),
        Route("/subjects/{subject_id}", subject_detail, methods=["GET", "PUT", "DELETE"]),
    ]
