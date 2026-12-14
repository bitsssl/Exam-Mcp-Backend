# -*- coding: utf-8 -*-
"""试卷包考生作答中间表模型。

把整包 ``biz_local_exam_package.parsed_students`` 大 JSON（大包可达 8MB）
拆为“每考生一行”的规范化存储：名册/列表场景只查学号列不触碰大 JSON，
单考生作答树按需精确取行。旧列在本阶段保留为兼容读路径，只双写不删除。
"""
from sqlalchemy import Column, DateTime, ForeignKey, Index, Integer, JSON, String

from app.core.utils import now_beijing
from app.models.engine import Base


class BizPackageStudent(Base):
    """本地试卷包的单个考生作答数据。"""

    __tablename__ = "biz_package_student"
    __table_args__ = (
        Index(
            "uq_biz_package_student_package_student",
            "local_package_id",
            "student_no",
            unique=True,
        ),
        {"extend_existing": True},
    )

    record_id = Column(Integer, primary_key=True, autoincrement=True)
    local_package_id = Column(
        Integer,
        ForeignKey("biz_local_exam_package.local_package_id", ondelete="CASCADE"),
        nullable=False,
    )
    student_no = Column(String(50), nullable=False)
    answer_json = Column(JSON, nullable=False)
    # 题目数（answer_json.result 数组长度），供名册/统计场景免解析 JSON 使用
    question_count = Column(Integer, nullable=True)
    created_at = Column(DateTime, nullable=False, default=now_beijing)
