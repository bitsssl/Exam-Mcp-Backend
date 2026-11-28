"""
智能阅卷业务数据模型

这些表承载新增的阅卷业务数据；用户和 MCP 服务继续复用原系统的
users、mcp_services 表。
"""
from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    JSON,
    Numeric,
    String,
    Text,
)

from app.core.utils import now_beijing
from app.models.engine import Base


class BizSubject(Base):
    """科目表"""

    __tablename__ = "biz_subject"
    __table_args__ = (
        Index("idx_biz_subject_creator", "creator_id"),
        Index("idx_biz_subject_no_creator", "subject_no", "creator_id"),
        {"extend_existing": True},
    )

    subject_id = Column(Integer, primary_key=True, autoincrement=True)
    subject_no = Column(String(50), nullable=False)
    subject_name = Column(String(100), nullable=False)
    creator_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    created_at = Column(DateTime, nullable=False, default=now_beijing)
    remark = Column(String(255), nullable=True)


class BizSubjectTeacher(Base):
    """教师可访问科目的分配关系。"""

    __tablename__ = "biz_subject_teacher"
    __table_args__ = (
        Index("uq_biz_subject_teacher", "subject_id", "teacher_id", unique=True),
        Index("idx_biz_subject_teacher_teacher", "teacher_id"),
        {"extend_existing": True},
    )

    assignment_id = Column(Integer, primary_key=True, autoincrement=True)
    subject_id = Column(Integer, ForeignKey("biz_subject.subject_id", ondelete="CASCADE"), nullable=False)
    teacher_id = Column(Integer, ForeignKey("users.id", ondelete="CASCADE"), nullable=False)
    created_at = Column(DateTime, nullable=False, default=now_beijing)


class BizPackageUpload(Base):
    """已上传、尚待教师启动解析的答卷包。"""

    __tablename__ = "biz_package_upload"
    __table_args__ = (
        Index("idx_biz_package_upload_subject_exam", "subject_id", "exam_id"),
        Index("idx_biz_package_upload_creator", "creator_id"),
        {"extend_existing": True},
    )

    upload_id = Column(Integer, primary_key=True, autoincrement=True)
    subject_id = Column(Integer, ForeignKey("biz_subject.subject_id"), nullable=False)
    exam_id = Column(Integer, ForeignKey("biz_exam.id"), nullable=False)
    creator_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    package_name = Column(String(120), nullable=False)
    storage_path = Column(String(500), nullable=False)
    status = Column(String(20), nullable=False, default="uploaded")
    parse_error = Column(Text, nullable=True)
    local_package_id = Column(Integer, nullable=True)
    assignment_status = Column(String(20), nullable=False, default="pending")
    assignment_error = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=False, default=now_beijing)
    updated_at = Column(DateTime, nullable=False, default=now_beijing, onupdate=now_beijing)


class BizExam(Base):
    """考试表"""

    __tablename__ = "biz_exam"
    __table_args__ = (
        Index("idx_biz_exam_subject", "subject_id"),
        Index("idx_biz_exam_creator", "creator_id"),
        {"extend_existing": True},
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    subject_id = Column(Integer, ForeignKey("biz_subject.subject_id"), nullable=False)
    exam_name = Column(String(100), nullable=False)
    exam_time = Column(DateTime, nullable=True)
    answer_key_path = Column(String(255), nullable=True)
    blank_paper_path = Column(String(255), nullable=True)
    blank_paper_json = Column(JSON, nullable=True)
    # 考试素材文件夹（相对 MCP_BASE_DIR 的目录路径，考试管理随表单上传）：
    # 评分服务用它做"考生工程是否导入了指定素材"的证据比对
    material_path = Column(String(255), nullable=True)
    assignment_strategy = Column(String(50), nullable=False, default="legacy_question_assignment")
    creator_id = Column(Integer, ForeignKey("users.id"), nullable=False)


class BizExamPackage(Base):
    """试卷包表"""

    __tablename__ = "biz_exam_package"
    __table_args__ = (
        Index("idx_biz_exam_package_exam", "exam_id"),
        {"extend_existing": True},
    )

    package_id = Column(Integer, primary_key=True, autoincrement=True)
    exam_id = Column(Integer, ForeignKey("biz_exam.id"), nullable=False)
    package_name = Column(String(100), nullable=False)
    file_path = Column(String(255), nullable=False)
    extract_path = Column(String(255), nullable=True)
    uploaded_at = Column(DateTime, nullable=False, default=now_beijing)

class BizLocalExamPackage(Base):
    """本地试卷包登记表。"""

    __tablename__ = "biz_local_exam_package"
    __table_args__ = (
        Index("idx_biz_local_package_exam", "subject_id", "exam_id"),
        Index("idx_biz_local_package_creator", "creator_id"),
        Index("idx_biz_local_package_fingerprint", "exam_id", "creator_id", "package_fingerprint"),
        {"extend_existing": True},
    )

    local_package_id = Column(Integer, primary_key=True, autoincrement=True)
    subject_id = Column(Integer, ForeignKey("biz_subject.subject_id"), nullable=False)
    exam_id = Column(Integer, ForeignKey("biz_exam.id"), nullable=False)
    creator_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    package_name = Column(String(100), nullable=False)
    package_fingerprint = Column(String(128), nullable=False)
    quick_fingerprint = Column(String(128), nullable=True)
    file_fingerprint = Column(String(128), nullable=True)
    folder_name = Column(String(255), nullable=True)
    json_file_name = Column(String(255), nullable=True)
    json_file_size = Column(Integer, nullable=True)
    student_count = Column(Integer, nullable=False, default=0)
    image_count = Column(Integer, nullable=False, default=0)
    word_document_count = Column(Integer, nullable=False, default=0)
    total_file_size = Column(Integer, nullable=True)
    total_image_size = Column(Integer, nullable=True)
    total_word_size = Column(Integer, nullable=True)
    student_no_hash = Column(String(128), nullable=True)
    structure_summary = Column(JSON, nullable=True)
    answer_index = Column(JSON, nullable=True)
    file_manifest = Column(JSON, nullable=True)
    parsed_students = Column(JSON, nullable=True)
    parsed_image_manifest = Column(JSON, nullable=True)
    reference_answers = Column(JSON, nullable=True)
    blank_paper_json = Column(JSON, nullable=True)
    answer_key_json = Column(JSON, nullable=True)
    parsed_storage_path = Column(String(500), nullable=True)
    status = Column(String(20), nullable=False, default="active")
    created_at = Column(DateTime, nullable=False, default=now_beijing)
    updated_at = Column(DateTime, nullable=False, default=now_beijing, onupdate=now_beijing)


class BizCandidateAssignment(Base):
    """试卷包中单个考生的统一题目归属解析结果。"""

    __tablename__ = "biz_candidate_assignment"
    __table_args__ = (
        Index(
            "uq_biz_candidate_assignment_package_student",
            "local_package_id",
            "student_no",
            unique=True,
        ),
        Index("idx_biz_candidate_assignment_package", "local_package_id"),
        Index("idx_biz_candidate_assignment_exam_student", "exam_id", "student_no"),
        {"extend_existing": True},
    )

    assignment_id = Column(Integer, primary_key=True, autoincrement=True)
    local_package_id = Column(
        Integer,
        ForeignKey("biz_local_exam_package.local_package_id", ondelete="CASCADE"),
        nullable=False,
    )
    subject_id = Column(Integer, ForeignKey("biz_subject.subject_id"), nullable=False)
    exam_id = Column(Integer, ForeignKey("biz_exam.id"), nullable=False)
    creator_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    student_no = Column(String(50), nullable=False)
    paper_code = Column(String(20), nullable=False, default="33A")
    assignment_source = Column(String(50), nullable=False, default="legacy_question_assignment")
    assignment_json = Column(JSON, nullable=False)
    status = Column(String(20), nullable=False, default="success")
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=False, default=now_beijing)
    updated_at = Column(DateTime, nullable=False, default=now_beijing, onupdate=now_beijing)


class BizAnswerSheet(Base):
    """学生答卷表"""

    __tablename__ = "biz_answer_sheet"
    __table_args__ = (
        Index("idx_biz_answer_exam_student", "exam_id", "student_no"),
        Index("idx_biz_answer_question", "question_id"),
        Index("idx_biz_answer_package", "package_id"),
        {"extend_existing": True},
    )

    answer_id = Column(Integer, primary_key=True, autoincrement=True)
    student_no = Column(String(50), nullable=False)
    exam_id = Column(Integer, ForeignKey("biz_exam.id"), nullable=False)
    package_id = Column(
        Integer,
        ForeignKey("biz_exam_package.package_id"),
        nullable=True,
    )
    question_id = Column(Integer, nullable=True)
    upload_type = Column(String(20), nullable=False)
    file_path = Column(String(255), nullable=True)
    text_content = Column(Text, nullable=True)
    page_mapping = Column(JSON, nullable=True)
    uploaded_at = Column(DateTime, nullable=False, default=now_beijing)


class BizAnswerFile(Base):
    """考生答卷文件明细表"""

    __tablename__ = "biz_answer_file"
    __table_args__ = (
        Index("idx_biz_answer_file_answer", "answer_id"),
        Index("idx_biz_answer_file_package", "package_id"),
        Index("idx_biz_answer_file_student", "exam_id", "package_id", "student_no"),
        {"extend_existing": True},
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    answer_id = Column(Integer, ForeignKey("biz_answer_sheet.answer_id"), nullable=False)
    exam_id = Column(Integer, ForeignKey("biz_exam.id"), nullable=False)
    package_id = Column(Integer, ForeignKey("biz_exam_package.package_id"), nullable=False)
    student_no = Column(String(50), nullable=False)
    file_name = Column(String(255), nullable=False)
    file_path = Column(String(255), nullable=True)
    file_type = Column(String(20), nullable=False)
    relative_path = Column(String(500), nullable=False)
    file_size = Column(Integer, nullable=True)
    created_at = Column(DateTime, nullable=False, default=now_beijing)


class BizExamGradingStandard(Base):
    """考试阅卷标准版本表"""

    __tablename__ = "biz_exam_grading_standard"
    __table_args__ = (
        Index("idx_biz_exam_standard_exam", "subject_id", "exam_id"),
        Index("idx_biz_exam_standard_creator", "creator_id"),
        Index("idx_biz_exam_standard_version", "exam_id", "version_no"),
        {"extend_existing": True},
    )

    standard_id = Column(Integer, primary_key=True, autoincrement=True)
    subject_id = Column(Integer, ForeignKey("biz_subject.subject_id"), nullable=False)
    exam_id = Column(Integer, ForeignKey("biz_exam.id"), nullable=False)
    creator_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    version_no = Column(Integer, nullable=False)
    standard_items = Column(JSON, nullable=False)
    # 创建本版本标准时从空白试卷模板完整复制的一份试卷结构快照
    # （形状同 blank_paper_json：{大题:[{标题,小题:[…]}]}）。复制之后
    # 结构冻结，任何操作都不再修改；阅卷/展示按这份快照合并渲染。
    paper_structure_json = Column(JSON, nullable=True)
    remark = Column(String(255), nullable=True)
    created_at = Column(DateTime, nullable=False, default=now_beijing)
    updated_at = Column(DateTime, nullable=False, default=now_beijing, onupdate=now_beijing)

class BizExamGradingStandardItem(Base):
    """考试阅卷标准题目明细表。"""

    __tablename__ = "biz_exam_grading_standard_item"
    __table_args__ = (
        Index("idx_biz_exam_standard_item_standard", "standard_id"),
        Index("idx_biz_exam_standard_item_exam_question", "subject_id", "exam_id", "question_no"),
        Index("idx_biz_exam_standard_item_creator", "creator_id"),
        Index("idx_biz_exam_standard_item_question_version", "exam_id", "question_no", "question_version_no"),
        {"extend_existing": True},
    )

    item_id = Column(Integer, primary_key=True, autoincrement=True)
    standard_id = Column(Integer, ForeignKey("biz_exam_grading_standard.standard_id"), nullable=False)
    subject_id = Column(Integer, ForeignKey("biz_subject.subject_id"), nullable=False)
    exam_id = Column(Integer, ForeignKey("biz_exam.id"), nullable=False)
    creator_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    question_no = Column(String(50), nullable=False)
    question_type = Column(String(50), nullable=False)
    mcp_service_id = Column(String(128), nullable=False)
    mcp_service_name = Column(String(255), nullable=True)
    question_text = Column(Text, nullable=True)
    reference_answer = Column(Text, nullable=True)
    grading_criteria = Column(Text, nullable=True)
    question_version_no = Column(Integer, nullable=False, default=1)
    source_standard_version_no = Column(Integer, nullable=True)
    mcp_params = Column(JSON, nullable=True)
    max_score = Column(Numeric(8, 2), nullable=True)
    remark = Column(String(255), nullable=True)
    created_at = Column(DateTime, nullable=False, default=now_beijing)
    updated_at = Column(DateTime, nullable=False, default=now_beijing, onupdate=now_beijing)

class BizExamGradingTemplate(Base):
    """考试阅卷模板表。"""

    __tablename__ = "biz_exam_grading_template"
    __table_args__ = (
        Index("idx_biz_exam_template_exam", "subject_id", "exam_id"),
        Index("idx_biz_exam_template_creator", "creator_id"),
        Index("idx_biz_exam_template_created", "created_at"),
        {"extend_existing": True},
    )

    template_id = Column(Integer, primary_key=True, autoincrement=True)
    subject_id = Column(Integer, ForeignKey("biz_subject.subject_id"), nullable=False)
    exam_id = Column(Integer, ForeignKey("biz_exam.id"), nullable=False)
    creator_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    template_name = Column(String(100), nullable=False, default="科目考试阅卷模板")
    template_items = Column(JSON, nullable=False)
    description = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=False, default=now_beijing)
    updated_at = Column(DateTime, nullable=False, default=now_beijing, onupdate=now_beijing)


class BizExamGradingTask(Base):
    """教师创建的阅卷任务与试卷包、阅卷配置的关联。"""

    __tablename__ = "biz_exam_grading_task"
    __table_args__ = (
        Index("idx_biz_exam_grading_task_creator", "creator_id"),
        Index("idx_biz_exam_grading_task_package", "local_package_id"),
        Index("idx_biz_exam_grading_task_exam", "subject_id", "exam_id"),
        # 同一试卷包可以基于多个阅卷标准建立任务；同一标准仍只能建立一次。
        Index(
            "uq_biz_exam_grading_task_creator_package_standard",
            "creator_id",
            "local_package_id",
            "standard_id",
            unique=True,
        ),
        {"extend_existing": True},
    )

    task_id = Column(Integer, primary_key=True, autoincrement=True)
    # 以普通关联 ID 保存，避免任务记录改变既有科目、试卷包、标准或模板的删除行为。
    subject_id = Column(Integer, nullable=False)
    exam_id = Column(Integer, nullable=False)
    local_package_id = Column(Integer, nullable=False)
    standard_id = Column(Integer, nullable=False)
    template_id = Column(Integer, nullable=False)
    creator_id = Column(Integer, nullable=False)
    created_at = Column(DateTime, nullable=False, default=now_beijing)

class BizLocalGradingRecord(Base):
    """本地试卷包评分结果表。"""

    __tablename__ = "biz_local_grading_record"
    __table_args__ = (
        Index("idx_biz_local_record_package_question", "local_package_id", "student_no", "question_no"),
        Index("idx_biz_local_record_exam_student", "exam_id", "student_no"),
        Index("idx_biz_local_record_fingerprint", "package_fingerprint"),
        {"extend_existing": True},
    )

    record_id = Column(Integer, primary_key=True, autoincrement=True)
    local_package_id = Column(
        Integer,
        ForeignKey("biz_local_exam_package.local_package_id"),
        nullable=False,
    )
    subject_id = Column(Integer, ForeignKey("biz_subject.subject_id"), nullable=False)
    exam_id = Column(Integer, ForeignKey("biz_exam.id"), nullable=False)
    creator_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    package_fingerprint = Column(String(128), nullable=False)
    student_no = Column(String(50), nullable=False)
    question_no = Column(String(50), nullable=False)
    question_label = Column(String(100), nullable=True)
    grading_mode = Column(String(30), nullable=True)
    mcp_service_id = Column(String(128), nullable=True)
    mcp_service_name = Column(String(255), nullable=True)
    template_id = Column(Integer, nullable=True)
    template_name = Column(String(100), nullable=True)
    standard_label = Column(String(255), nullable=True)
    standard_id = Column(
        Integer,
        ForeignKey("biz_exam_grading_standard.standard_id"),
        nullable=True,
    )
    standard_version_no = Column(Integer, nullable=True)
    question_version_no = Column(Integer, nullable=True)
    score = Column(Numeric(8, 2), nullable=True)
    max_score = Column(Numeric(8, 2), nullable=True)
    grading_desc = Column(Text, nullable=True)
    question_text = Column(Text, nullable=True)
    answer_text = Column(Text, nullable=True)
    image_name = Column(String(255), nullable=True)
    mcp_raw_json = Column(JSON, nullable=True)
    # 需人工复核标记（平台侧写入时计算）：服务返回 needs_review 非空，
    # 或没有分数（评分失败）→ 1；人工复核录入的记录 → 0
    needs_manual = Column(Integer, nullable=False, default=0)
    # 服务信封的复核信号与复核总结（v1.0.8 服务约定：needs_review=int 0/1，
    # review_summary=复核内容汇总）：单独成列供完成报告/导出使用
    needs_review = Column(Integer, nullable=False, default=0)
    review_summary = Column(Text, nullable=True)
    is_trial = Column(Boolean, nullable=False, default=False)
    round_note = Column(String(255), nullable=True)
    round_starred = Column(Boolean, nullable=False, default=False)
    graded_at = Column(DateTime, nullable=False, default=now_beijing)
    updated_at = Column(DateTime, nullable=False, default=now_beijing, onupdate=now_beijing)
