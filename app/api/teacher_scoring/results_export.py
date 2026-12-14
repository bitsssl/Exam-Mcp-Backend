"""教师评分工作台评分记录 Excel 导出端点（拆分自 app/api/teacher_scoring.py）。

端点只做参数解析与响应组装；查询与工作簿构建位于
app/services/teacher_scoring/excel_export.py。
"""
import json
import io
from urllib.parse import quote

from starlette.requests import Request
from starlette.responses import StreamingResponse

from app.services.teacher_scoring.access import (
    _current_teacher,
    _get_exam_id,
    _get_subject_id,
)
from app.services.teacher_scoring.common import _normalize_local_package_id
from app.services.teacher_scoring.excel_export import build_grading_records_workbook
from app.utils.response import error_response


async def export_local_package_results_excel(request: Request):
    """导出评分记录表（biz_local_grading_record）内容为 Excel。

    每行 = 一条正式评分记录（is_trial=false）。列标题使用英文 snake_case 字段名
    （客户《正式评阅结果-导出JSON字段说明》已定义的沿用其命名：id/comment/answer
    等，未定义的列自行命名）。作答截图列仅输出考生作答图片（内嵌评阅派发时上传的
    截图，文件缺失时降级为文件名文本）；题干素材图（跨考生重复的解析图、考生收到的
    "素材"目录图）不是作答内容，不输出。同一考生同一大题只保留当前评分结构下的一级
    记录，历史结构遗留的大题级/小题级重复行不再导出。查询与列组装逻辑见
    app/services/teacher_scoring/excel_export.py。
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

    payload = build_grading_records_workbook(
        user_id=user["user_id"],
        subject_id=subject_id,
        exam_id=exam_id,
        local_package_id=local_package_id,
        qid_mapping=qid_mapping,
    )
    if payload is None:
        return error_response("本地试卷包不存在或无权访问", code=404, http_status_code=404)

    filename = quote("评分记录.xlsx")
    return StreamingResponse(
        io.BytesIO(payload),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={
            "Content-Disposition": f"attachment; filename=\"grading_records.xlsx\"; filename*=UTF-8''{filename}",
        },
    )