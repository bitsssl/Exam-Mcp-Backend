"""试卷文件夹解析 MCP 广场工具。

该模块只负责 MCP 工具边界，不改变 parser_core 的文件识别规则。
"""

from typing import Any, Dict, Optional

from app.services import parser_core


def parse_exam_folder(
    root_dir: str,
    out_dir: str = "",
    only_student: Optional[str] = None,
    include_files: bool = False,
) -> Dict[str, Any]:
    """解析考生试卷文件夹并返回文件归属、异常和考生汇总。

    Args:
        root_dir: 考生文件夹根目录。
        out_dir: 解析报告输出目录；为空时使用临时目录。
        only_student: 可选，只解析根目录下指定的考生文件夹。
        include_files: 是否在返回结果中包含全部文件明细。

    Returns:
        包含考生数量、文件分类、异常统计、CSV 报告路径的字典。
    """
    root_dir = str(root_dir or "").strip()
    if not root_dir:
        return {"ok": False, "error": "root_dir 不能为空"}

    out_dir = str(out_dir or "").strip()
    only_student = str(only_student or "").strip() or None
    return parser_core.parse_root(
        root_dir=root_dir,
        out_dir=out_dir,
        only_student=only_student,
        include_files=bool(include_files),
    )
