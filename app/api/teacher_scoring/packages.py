"""教师评分工作台在线试卷包与答卷文件端点（拆分自 app/api/teacher_scoring.py，纯搬运）。
"""
from app.core.config import settings
from app.models.engine import get_db
from app.models.exam.biz_models import (
    BizAnswerFile,
    BizAnswerSheet,
    BizExam,
    BizExamPackage,
    BizLocalExamPackage,
    BizSubject,
)
from app.services.candidate_assignment_pipeline import load_candidate_assignments_artifact
from app.services.teacher_scoring.access import (
    _current_teacher,
    _get_answer_id,
    _get_exam_id,
    _get_owned_exam,
    _get_owned_package,
    _get_package_id,
    _get_subject_id,
    _record_access_condition,
    _subject_access_condition,
)
from app.services.teacher_scoring.common import (
    _decode_json_bytes,
    _display_parsed_package_name,
)
from app.services.teacher_scoring.package_parsing import (
    _extract_student_entries,
    _find_answer_json_in_zip,
    _parse_package_answers_background,
)
from app.services.teacher_scoring.serializers import (
    _answer_file_to_dict,
    _answer_sheet_to_dict,
    _package_to_dict,
)
from app.services.teacher_scoring.storage import _save_package_file
from app.utils.logging import mcp_logger
from app.utils.response import (
    error_response,
    success_response,
)
from pathlib import Path
from sqlalchemy import (
    or_,
    select,
)
from sqlalchemy.exc import SQLAlchemyError
from starlette.requests import Request
from starlette.responses import FileResponse
import json
import threading
import zipfile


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


async def package_detail(request: Request):
    if request.method == "GET":
        return await get_package(request)
    if request.method == "DELETE":
        return await delete_package(request)

    return error_response("请求方法不支持", code=405, http_status_code=405)
