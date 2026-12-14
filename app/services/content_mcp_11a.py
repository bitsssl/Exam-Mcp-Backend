"""11 系答案内容抽取 MCP 服务（教师自维护模块）。

工具职责：对 11 系试卷包（11A/11B/11C…，同一科目的不同试卷）的每名
考生，从其**所有**答卷文档（.docx/.xlsx/.xlsm）的表格里提取结构化字段
（如"大模型名称 / 大模型特点 / 选择原因 / 合适提示词"），供答案抽取
流水线写入考生归属结果、评阅与评分使用。
每名考生的每份答卷文档**逐份抽取、按文档分组返回**（students[*].documents）；
fields 取第一份抽出非空字段的文档（主文档），供既有展示/接线兼容。
prefer_suffix 只影响文档排序与主文档选择（按卷型优先），不再过滤文档。

调用契约（与 parser_mcp_marketplace.parse_exam_folder 同一形态）：
    extract_student_answers(root_dir) -> {
        "paperCode": "11",
        "students": {
            "<学号>": {
                "fields": {"大模型名称": "…", "大模型特点": "…", "合适提示词": "…"},
                "sourceFile": "11A/<学号>/KS/WordA.docx",
                "documents": [
                    {"sourceFile": "…/WordA.docx", "sourceType": "DOCX", "fields": {…}},
                    {"sourceFile": "…/ExcelA.xlsx", "sourceType": "XLSX", "fields": {…}}
                ]
            }
        },
        "warnings": ["…"],
    }

维护指南：
* 换字段/改关键字/改字段顺序 → 只改下方"配置区"（fields 输出顺序
  恒等于 FIELD_KEYWORDS 配置顺序，不随考生文档表格行序变化）；
* 11 系新卷号（11C/11D…）无需改动——按前缀 PAPER_PREFIX 自动支持；
* 换新科目卷型（如 12A）→ 复制本文件改名、改 PAPER_PREFIX 与配置，
  再在 candidate_assignment_pipeline 里登记路由；
* docx 读取自包含（仅标准库）；xlsx 读取复用文档解析器的
  xlsx_cell_rows（openpyxl 优先、标准库兜底）。
"""

from __future__ import annotations

import re
import zipfile
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Optional

from app.services.package_structure_recognition import extract_student_id
from app.services.teacher_scoring_document_parser import convert_xls_to_xlsx, xlsx_cell_rows

# ==================== 11 系抽取配置（可自行修改） ====================

# 试卷代码前缀：11 系（11A/11B/11C…）为同一科目的不同试卷，
# 共用同一套字段抽取配置；流水线按 is_supported_paper 路由到本服务。
PAPER_PREFIX = "11"
# 兼容保留：流水线的提示文案里用它指代本服务覆盖的卷号系列
PAPER_CODE = PAPER_PREFIX

# 表格关键字 → 输出字段名（"单元格包含关键字"即视为该字段，
# 容忍考生加序号前缀，如 "1. 大模型名称"）。先匹配到的行生效。
# fields 输出顺序 = 本配置顺序；Word 卷考生填"大模型特点"，
# Excel 卷考生填"选择原因"，两套关键字都列在这里。
FIELD_KEYWORDS: tuple[str, ...] = ("大模型名称", "大模型特点", "选择原因", "合适提示词")

# 跳过的文件名前缀（Word/Excel 临时文件）
SKIP_FILE_PREFIX: tuple[str, ...] = ("~$",)

# 支持的答卷文档扩展名：.xls（97-2003 老格式）由 Excel COM 转成 .xlsx 后
# 读取；.doc 需 Word 转换，暂不支持
SUPPORTED_SUFFIXES = {".docx", ".xlsx", ".xlsm", ".xls"}

# ====================================================================

W = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
_MC_FALLBACK = "{http://schemas.openxmlformats.org/markup-compatibility/2006}Fallback"


_PAPER_CODE_SHAPE_RE = re.compile(r"^\d{2}[A-Za-z]$")


def is_supported_paper(paper_code: Any) -> bool:
    """流水线路由入口：该试卷代码是否由本服务处理。

    原先仅按 11 系前缀匹配；大学信息技术系列新卷（12G 等）与 11A 使用
    同一套答卷模板与字段关键字，同样走内容抽取——凡"两位数字+一位
    字母"形态的卷号（11A/12G/13H…）都交给本服务。考生文档里抽不到
    字段表的（如文件作答类 33A）抽取内容自然为空，不影响其原有归属。
    """
    return bool(_PAPER_CODE_SHAPE_RE.match(str(paper_code or "").strip().upper()))


def _is_skipped_file(name: str) -> bool:
    return any(name.startswith(prefix) for prefix in SKIP_FILE_PREFIX)


def _read_docx_tables(path: Path) -> list[list[list[str]]]:
    """读取 docx 中全部表格：[表][行][单元格文本]。仅标准库实现。"""
    archive = zipfile.ZipFile(path)
    try:
        document = ET.fromstring(archive.read("word/document.xml"))
        parents = {child: parent for parent in document.iter() for child in parent}

        def in_fallback(node) -> bool:
            while node in parents:
                node = parents[node]
                if node.tag == _MC_FALLBACK:
                    return True
            return False

        tables: list[list[list[str]]] = []
        for table in document.iter(W + "tbl"):
            rows: list[list[str]] = []
            for row in table.iter(W + "tr"):
                cells = []
                for cell in row.iter(W + "tc"):
                    text = "".join(
                        node.text or ""
                        for node in cell.iter(W + "t")
                        if not in_fallback(node)
                    ).strip()
                    cells.append(text)
                rows.append(cells)
            tables.append(rows)
        return tables
    finally:
        archive.close()


def _strip_number_prefix(key: str) -> str:
    """去掉考生自加的序号前缀，如 "1. 大模型名称" -> "大模型名称"。"""
    return re.sub(r"^[\d一二三四五六七八九十]{1,3}\s*[.、．)）]?\s*", "", str(key or "").strip())


def _match_field(key: str) -> Optional[str]:
    """表格首列 → 配置字段名；无匹配返回 None。"""
    plain = _strip_number_prefix(key)
    for field in FIELD_KEYWORDS:
        if field in plain or field in str(key or ""):
            return field
    return None


def _read_xlsx_tables(path: Path) -> list[list[list[str]]]:
    """读取 Excel 答卷全部工作表：[表][行][非空单元格文本]。

    Excel 答卷是稀疏网格（标签列位置不固定，如要求表挂在 B/C 列），
    按行压缩空单元格后交给通用字段匹配（关键字单元格 → 同行右侧
    第一个非空单元格为值）。
    .xls（97-2003 老格式）openpyxl 读不了：先借本机 Excel 转成
    .xlsx 再读，读取完删除临时文件；转换失败抛异常由调用方记 warning。
    """
    if path.suffix.lower() == ".xls":
        converted = convert_xls_to_xlsx(path)
        try:
            return [xlsx_cell_rows(converted)]
        finally:
            try:
                converted.unlink()
            except OSError:
                pass
    return [xlsx_cell_rows(path)]


def _extract_fields_from_tables(tables: list[list[list[str]]]) -> dict[str, str]:
    """从表格行里按关键字提取字段值；先匹配到的行生效。

    行内任一单元格命中关键字即视为该字段行，取该单元格右侧第一个
    非空单元格为字段值（兼容 Word 两列表格与 Excel 稀疏网格）。
    输出字段顺序固定为 FIELD_KEYWORDS 配置顺序，不随考生文档行序变化。
    """
    raw: dict[str, str] = {}
    for table in tables:
        for row in table:
            matched_field = None
            match_index = -1
            for index, cell in enumerate(row):
                field = _match_field(cell)
                if field and not raw.get(field):
                    matched_field = field
                    match_index = index
                    break
            if matched_field is None:
                continue
            for cell in row[match_index + 1:]:
                text = str(cell or "").strip()
                if text:
                    raw[matched_field] = text
                    break
    return {field: raw[field] for field in FIELD_KEYWORDS if raw.get(field)}


def _extract_fields_from_document(path: Path) -> dict[str, str]:
    """从单个答卷文档（Word 或 Excel）提取字段值。"""
    if path.suffix.lower() == ".docx":
        tables = _read_docx_tables(path)
    else:
        tables = _read_xlsx_tables(path)
    return _extract_fields_from_tables(tables)


def extract_student_answers(
    root_dir: Any,
    student_ids: Optional[list[str]] = None,
    prefer_suffix: Optional[str] = None,
) -> dict[str, Any]:
    """遍历考生目录，抽取每名考生答卷文档（Word/Excel）表格中的配置字段。

    Args:
        root_dir: 试卷包 input 根目录（兼容 <根>/<试卷>/<考生> 与
            <根>/<考生> 两种布局，学号从路径各层识别）。
        student_ids: 可选，只抽取这些学号；为空时抽取全部。
        prefer_suffix: 按卷型优先的文档后缀（如 Excel 卷传 ".xlsx"、Word 卷
            传 ".docx"），由流水线按考试绑定的空白卷后缀传入——只影响
            文档排序与主文档（fields）选择；**每名考生的所有答卷文档都会
            逐份抽取**并按文档分组返回（documents），供合并卷按题匹配。

    Returns:
        见模块 docstring 的调用契约。抽取不到字段的考生同样返回
        （fields 为空），并写入 warnings。
    """
    root = Path(str(root_dir or "")).resolve()
    warnings: list[str] = []
    if not root.is_dir():
        return {
            "paperCode": PAPER_CODE,
            "students": {},
            "warnings": [f"目录不存在或不是目录: {root}"],
        }

    wanted = {str(item or "").strip() for item in (student_ids or []) if str(item or "").strip()}
    documents_by_student: dict[str, list[Path]] = {}
    for path in sorted(root.rglob("*"), key=lambda item: item.as_posix().lower()):
        if not path.is_file() or path.suffix.lower() not in SUPPORTED_SUFFIXES:
            continue
        if _is_skipped_file(path.name):
            continue
        relative = path.relative_to(root).as_posix()
        # 学号取原始形态（11 系考生目录自带卷号前缀，如 11B31025…），
        # 不按单一卷号补前缀，保证 11A/11B/11C… 都能正确识别。
        student_no = extract_student_id(relative, "")
        if not student_no:
            warnings.append(f"无法从路径识别学号，已跳过: {relative}")
            continue
        if wanted and student_no not in wanted:
            continue
        documents_by_student.setdefault(student_no, []).append(path)

    students: dict[str, dict[str, Any]] = {}
    prefer = (str(prefer_suffix) or "").strip().lower()
    for student_no, paths in sorted(documents_by_student.items()):
        # 文档顺序：优先卷型的答卷在前（Excel 卷先 Excel 文档），其余按名排序
        ordered = sorted(paths, key=lambda item: item.as_posix().lower())
        if prefer:
            ordered = [path for path in ordered if path.suffix.lower() == prefer] + [
                path for path in ordered if path.suffix.lower() != prefer
            ]
        if not ordered:
            warnings.append(f"考生 {student_no} 未找到支持的答卷文档")
            students[student_no] = {"fields": {}, "sourceFile": "", "documents": []}
            continue

        # 每份答卷文档逐份抽取，按文档分组返回（documents）；
        # fields = 第一份抽出非空字段的文档（主文档），供既有展示/接线兼容。
        documents: list[dict[str, Any]] = []
        fields: dict[str, str] = {}
        source_file = ordered[0]
        for path in ordered:
            try:
                extracted = _extract_fields_from_document(path)
            except Exception as exc:
                warnings.append(f"读取 {path.name} 失败（{student_no}）: {exc}")
                continue
            documents.append({
                "sourceFile": path.relative_to(root).as_posix(),
                "sourceType": path.suffix.lstrip(".").upper(),
                "fields": extracted,
            })
            if fields == {} and extracted:
                fields = extracted
                source_file = path
        if not fields:
            warnings.append(f"考生 {student_no} 未在答卷文档中匹配到任何字段")

        primary_source = source_file.relative_to(root).as_posix()
        students[student_no] = {
            "fields": fields,
            "sourceFile": primary_source,
            "documents": [
                {
                    "sourceFile": doc["sourceFile"],
                    "sourceType": doc["sourceType"],
                    "fields": doc["fields"],
                }
                for doc in documents
            ],
        }

    if wanted:
        for student_no in sorted(wanted - set(students)):
            warnings.append(f"考生 {student_no} 未找到支持的答卷文档")

    return {"paperCode": PAPER_CODE, "students": students, "warnings": warnings}
