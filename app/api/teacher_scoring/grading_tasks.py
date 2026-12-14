"""教师评分工作台阅卷任务端点（拆分自 app/api/teacher_scoring.py）。

端点只做请求分发与参数解析；任务列表聚合、删除、换标准、创建的
业务逻辑位于 app/services/teacher_scoring/task_service.py，
业务错误以 TaskActionError 抛出、在此转 error_response。
"""
from starlette.requests import Request

from app.services.teacher_scoring.access import _current_teacher
from app.services.teacher_scoring.common import _to_int_or_none
from app.services.teacher_scoring.schema_patches import (
    _ensure_grading_task_schema,
    _ensure_local_package_schema,
)
from app.services.teacher_scoring.task_service import (
    TaskActionError,
    create_grading_task,
    delete_grading_task,
    list_grading_tasks,
    switch_grading_task_standard,
)
from app.utils.response import error_response, success_response


async def grading_tasks(request: Request):
    """读取或创建阅卷任务；评分结果仍写入既有本地阅卷记录。"""
    user, error = _current_teacher(request)
    if error:
        return error

    _ensure_local_package_schema()
    _ensure_grading_task_schema()

    if request.method == "GET":
        return success_response(list_grading_tasks(user["user_id"]))

    if request.method == "DELETE":
        try:
            task_id = int(request.path_params.get("task_id"))
        except (TypeError, ValueError):
            return error_response("阅卷任务ID不正确", code=400, http_status_code=400)
        try:
            delete_grading_task(user["user_id"], task_id)
        except TaskActionError as exc:
            return error_response(exc.message, code=exc.code, http_status_code=exc.http_status_code)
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
        try:
            payload, message = switch_grading_task_standard(user["user_id"], task_id, new_standard_id)
        except TaskActionError as exc:
            return error_response(exc.message, code=exc.code, http_status_code=exc.http_status_code)
        return success_response(payload, message=message, code=0)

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

    try:
        result = await create_grading_task(
            user_id=user["user_id"],
            subject_id=subject_id,
            exam_id=exam_id,
            local_package_id=local_package_id,
            standard_id=standard_id,
            template_id=template_id,
        )
    except TaskActionError as exc:
        return error_response(exc.message, code=exc.code, http_status_code=exc.http_status_code)
    return success_response(result, message="阅卷任务已创建", code=0)
