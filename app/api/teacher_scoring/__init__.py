"""教师评分工作台 API 路由包。

原 app/api/teacher_scoring.py 单文件（1.1 万行）按资源域拆分：
路由层按域聚合（subjects/exams/standards/templates/tasks/local_packages/
packages/answer_uploads/grading/export），业务逻辑位于
app/services/teacher_scoring/ 包。get_router 与路由顺序保持与拆分前
完全一致；get_router 未直接引用的端点（如 get_subject/update_subject）
由同模块聚合端点按 request.method 分发，模块内可见即可。
"""
from starlette.routing import Route

from app.services.teacher_scoring.schema_patches import (
    _ensure_exam_blank_paper_column,
    _ensure_exam_material_column,
    _ensure_grading_standard_structure_column,
)
# 导入即建 biz_package_student 表并注册 flush 同步监听：parsed_students
# 任何变更（注册登记、评分写回总分）都会自动同步到考生中间表
from app.services.package_student_store import register_package_student_listener  # noqa: F401

from app.api.teacher_scoring.subjects import manage_subject_assignments, list_subjects, subject_detail, create_subject
from app.api.teacher_scoring.exams import list_all_exams, exam_detail, subject_exams
from app.api.teacher_scoring.grading_standards import (
    list_grading_standard_versions,
    update_grading_standard,
    delete_grading_standard,
    exam_grading_standards,
)
from app.api.teacher_scoring.grading_templates import update_grading_template, delete_grading_template, copy_grading_template, exam_grading_templates
from app.api.teacher_scoring.grading_tasks import grading_tasks
from app.api.teacher_scoring.local_packages import (
    register_local_package,
    process_local_package,
    get_candidate_assignments,
    get_local_package_results_data,
    import_local_package_reference_answers,
    get_local_package_file,
    get_local_package_structure,
    local_package_detail,
    update_local_grading_round,
    delete_local_grading_records,
    open_student_answer_folder,
    local_grading_records,
)
from app.api.teacher_scoring.packages import (
    list_all_packages,
    exam_packages,
    package_detail,
    list_answer_sheets,
    list_answer_files,
    get_answer_image,
)
from app.api.teacher_scoring.answer_uploads import answer_uploads, parse_answer_upload, extract_answer_upload_assignments
from app.api.teacher_scoring.grading import grade_with_mcp, grade_batch_with_mcp, grade_batch_with_mcp_async, grade_batch_job_status
from app.api.teacher_scoring.results_export import export_local_package_results_excel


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