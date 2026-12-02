# parser_core.py
# -*- coding: utf-8 -*-
"""
试卷文件夹解析核心（无 MCP 依赖）
"""
import os
import re
import csv
import gzip
import json
import struct
import tempfile
from pathlib import Path
from collections import Counter, defaultdict

IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".psd", ".gif", ".webp", ".bmp"}
VIDEO_EXTS = {".mp4", ".mov", ".avi", ".mkv", ".wmv", ".flv", ".m4v", ".mpeg", ".mpg"}
WEB_EXTS = {".html", ".htm", ".css", ".js", ".php", ".asp", ".aspx", ".jsp"}
PR_EXTS = {".xml", ".prproj"}
ANIMATE_EXTS = {".fla", ".swf"}
MAX_EXTS = {".max"}
AUDITION_EXTS = {".sesx"}
UNITY_PACKAGE_EXTS = {".unitypackage"}
TEXT_CHECK_EXTS = {".txt", ".xml", ".html", ".htm", ".sesx", ".prproj", ".css", ".js"}
SKIP_DIRS = {".git", "__pycache__", "node_modules", ".idea", ".vscode", "__MACOSX"}
SYSTEM_FILES = {".DS_Store", "Thumbs.db", "desktop.ini"}
MAPPING_CSV = "file_question_mapping.csv"
SUMMARY_CSV = "folder_summary.csv"


def is_under(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
        return True
    except ValueError:
        return False


def is_system_file(name: str) -> bool:
    return name in SYSTEM_FILES or name.startswith("._")


def file_has_meaningful_content(path: Path) -> bool:
    try:
        if not path.is_file():
            return False
        size = path.stat().st_size
        if size == 0:
            return False
        ext = path.suffix.lower()
        if ext in TEXT_CHECK_EXTS and size < 2 * 1024 * 1024:
            with open(path, "r", encoding="utf-8", errors="ignore") as f:
                return bool(f.read().strip())
        return True
    except Exception:
        return False


def read_text_head(path: Path, max_bytes: int = 2_000_000) -> str:
    try:
        with open(path, "rb") as f:
            magic = f.read(2)
            f.seek(0)
            if magic == b"\x1f\x8b":
                with gzip.open(path, "rb") as gz:
                    return gz.read(max_bytes).decode("utf-8", "ignore")
            return f.read(max_bytes).decode("utf-8", "ignore")
    except Exception:
        return ""


def sniff_type(path: Path) -> str:
    try:
        with open(path, "rb") as f:
            head = f.read(4096)
    except Exception:
        return "UNREADABLE"

    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "PNG"
    if head.startswith(b"\xff\xd8\xff"):
        return "JPEG"
    if head.startswith(b"8BPS"):
        return "PSD"
    if head.startswith(b"GIF87a") or head.startswith(b"GIF89a"):
        return "GIF"
    if head[:4] == b"RIFF" and b"WEBP" in head[:16]:
        return "WEBP"
    if head.startswith(b"\x1f\x8b"):
        return "GZIP"
    if head.startswith(b"FWS") or head.startswith(b"CWS") or head.startswith(b"ZWS"):
        return "SWF"
    if head.startswith(b"PK\x03\x04"):
        return "ZIP"
    if len(head) >= 12 and b"ftyp" in head[4:12]:
        return "VIDEO"

    text = head.decode("utf-8", "ignore").lstrip().lower()
    if text.startswith("<!doctype html") or "<html" in text[:2048]:
        return "HTML"
    if text.startswith("<?xml") or "<premieredata" in text[:4096] or "<sesx" in text[:4096]:
        return "XML"

    ext = path.suffix.lower()
    if ext in VIDEO_EXTS:
        return "VIDEO?"
    if ext in PR_EXTS or ext in AUDITION_EXTS:
        return "XML?"
    if ext in WEB_EXTS:
        return "HTML?"
    if ext in IMAGE_EXTS:
        return ext.lstrip(".").upper() + "?"
    if ext in ANIMATE_EXTS:
        return "ANIMATE?"
    if ext in MAX_EXTS:
        return "3DSMAX?"
    return "UNKNOWN"


def jpeg_size(path: Path):
    try:
        with open(path, "rb") as f:
            if f.read(2) != b"\xff\xd8":
                return None
            while True:
                b = f.read(1)
                while b and b[0] != 0xFF:
                    b = f.read(1)
                while b and b[0] == 0xFF:
                    b = f.read(1)
                if not b:
                    return None
                marker = b[0]
                if marker in (0xD8, 0xD9):
                    continue
                len_bytes = f.read(2)
                if len(len_bytes) < 2:
                    return None
                seg_len = struct.unpack(">H", len_bytes)[0]
                if marker in (0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7,
                              0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF):
                    data = f.read(5)
                    if len(data) < 5:
                        return None
                    h, w = struct.unpack(">HH", data[1:5])
                    return w, h
                f.seek(seg_len - 2, 1)
    except Exception:
        return None


def get_image_size(path: Path, kind: str):
    try:
        with open(path, "rb") as f:
            if kind == "PNG":
                f.seek(16)
                w, h = struct.unpack(">II", f.read(8))
                return w, h
            if kind == "PSD":
                f.seek(14)
                h, w = struct.unpack(">II", f.read(8))
                return w, h
            if kind == "GIF":
                f.seek(6)
                w, h = struct.unpack("<HH", f.read(4))
                return w, h
            if kind == "JPEG":
                return jpeg_size(path)
    except Exception:
        return None
    return None


def find_dw_roots(root: Path):
    roots = set()
    for dirpath, _, filenames in os.walk(root):
        p = Path(dirpath)
        if "dreamweaver" in p.name.lower():
            roots.add(p)
        lower = {x.lower() for x in filenames}
        if "index.html" in lower or "index.htm" in lower:
            roots.add(p)
    return list(roots)


def is_unity_project_root(p: Path) -> bool:
    return (
        (p / "Assets").is_dir()
        or (p / "ProjectSettings").is_dir()
        or (p / "ProjectVersion.txt").exists()
    )


def classify_file(path: Path, root: Path, dw_roots):
    kind = sniff_type(path)
    ext = path.suffix.lower()
    name = path.name.lower()
    parent_str = str(path.parent).lower()

    if ext in UNITY_PACKAGE_EXTS:
        return "Q3_3_UNITY", "Unity工程包", "扩展名 .unitypackage，归 Q3.3", False
    if ext in AUDITION_EXTS or "audition" in name:
        return "Q1_1_AUDITION", "Audition会话文件", "扩展名/文件名指向 Audition，归 Q1.1", False
    if ext in ANIMATE_EXTS:
        return "Q3_1_ANIMATE", "Animate文件", "扩展名 .fla/.swf，归 Q3.1", False
    if ext in MAX_EXTS:
        return "Q3_2_3DSMAX", "3ds Max文件", "扩展名 .max，归 Q3.2", False
    if ext in (".txt", ".docx") and ("创意" in name or "创意" in parent_str):
        return "Q4_1", "创意设计文案", "文件名/路径含“创意”的文本/文档，归 Q4.1", False
    if ext == ".txt" and "dreamweaver" in parent_str:
        # DW 站点目录内的 txt 是网页素材/脚本（如内容素材文本、动效 JS），
        # 归属 Q2 DW；Q4.1 创意文案由上一条“创意”名称/路径规则优先命中
        return "Q2_DW", "DW目录文本/脚本素材", "位于 dreamweaver 目录，归 Q2 DW", False

    text_head = ""
    if kind in ("XML", "GZIP", "HTML") or ext in (".xml", ".prproj", ".html", ".htm", ".sesx"):
        text_head = read_text_head(path)

    size = None
    if kind in ("PNG", "JPEG", "PSD", "GIF", "WEBP"):
        size = get_image_size(path, kind)

    if "dreamweaver" in parent_str:
        if kind == "HTML" or kind == "HTML?" or ext in WEB_EXTS:
            return "Q2_DW", "DW/网页文件", "网页文件归 Q2 DW；命中全局优先 dreamweaver 目录", False
        if kind in ("PNG", "JPEG", "PSD", "GIF", "WEBP"):
            return "Q2_DW", f"DW站点素材 {kind}", "位于 dreamweaver 目录，归 Q2 DW", False
        if kind == "VIDEO" or kind == "VIDEO?" or ext in VIDEO_EXTS:
            return "Q2_DW", "DW站点视频素材", "位于 dreamweaver 目录，归 Q2 DW", False
        if ext != ".prproj":
            return "Q2_DW", f"DW站点素材 {kind}", "位于 dreamweaver 目录，归 Q2 DW", False
    if kind == "VIDEO" or kind == "VIDEO?" or ext in VIDEO_EXTS:
        return "Q2_VIDEO", "视频文件", "视频文件归 Q2；若该考生无 PR/DW 工程，按仅成片转人工", True

    if kind in ("PNG", "JPEG", "PSD", "GIF", "WEBP"):
        w = h = None
        if size:
            w, h = size
        psd_flag = "PSD未导出" if kind == "PSD" else ""
        size_str = f"{w}x{h}" if w and h else "尺寸未知"
        subtype = f"IMAGE {kind} {size_str} {psd_flag}".strip()

        if size and abs(w - 600) <= 2 and abs(h - 800) <= 2:
            return "Q4_2", subtype, "600×800±2，归 Q4.2", False
        if "创意" in name:
            return "Q4_2", subtype, "文件名含创意，归 Q4.2", False
        if size and abs(w - 700) <= 2 and abs(h - 400) <= 2:
            return "Q1_2", subtype, "尺寸 700×400 归 Q1.2", False
        if "pic" in name:
            return "Q1_2", subtype, "文件名含 pic，归 Q1.2", False
        if re.search(r"q4|4[._-]?2|创意", parent_str):
            return "Q4_2", subtype, "路径线索指向 Q4.2", False
        if re.search(r"q1|1[._-]?2|海报", parent_str):
            return "Q1_2", subtype, "路径线索指向 Q1.2", False
        return "UNKNOWN_IMAGE", subtype, "无法判定 Q1.2/Q4.2，转人工", True

    is_pr = (
        "premieredata" in text_head.lower()
        or "<sequence" in text_head.lower()
        or ("<track" in text_head.lower() and "<clip" in text_head.lower())
    )
    if kind == "GZIP" or ext in PR_EXTS or is_pr:
        if ext == ".prproj" or is_pr:
            clips = len(re.findall(r"<Clip\b", text_head, re.I))
            empty = ("<Sequence" in text_head or "<sequence" in text_head.lower()) and clips == 0
            mark = "EMPTY_TIMELINE" if empty else f"clips={clips}"
            return "Q2_PR", f"PR工程 {mark}", "PR 工程归 Q2；空时间线短路转人工", empty
        return "UNKNOWN_XML", kind, "XML/GZIP 但未识别为 PR 工程，转人工", True

    if kind == "HTML" or kind == "HTML?" or ext in WEB_EXTS:
        in_global_dw = "dreamweaver" in parent_str
        in_dw_root = any(is_under(path, r) for r in dw_roots)
        if in_global_dw:
            reason = "网页文件归 Q2 DW；命中全局优先 dreamweaver 目录"
        elif in_dw_root:
            reason = "网页文件归 Q2 DW；命中递归/index.html 兜底站点"
        else:
            reason = "网页文件归 Q2 DW"
        return "Q2_DW", "DW/网页文件", reason, False

    return "UNKNOWN", kind, "未识别文件，转人工", True


def build_abnormal_reasons(row, folder_has_pr, folder_has_dw, folder_has_ks):
    reasons = []
    q = row["question"]
    sub = row["subtype"]
    parts = row["file_rel"].split("/")

    if q in ("UNKNOWN", "UNKNOWN_IMAGE", "UNKNOWN_XML"):
        reasons.append("未识别/归属不确定")
    if row["sniff_type"] == "UNREADABLE":
        reasons.append("文件无法读取")
    if row["is_empty"] == "Y":
        reasons.append("空文件/无内容")
    if q == "Q2_PR" and "EMPTY_TIMELINE" in sub:
        reasons.append("PR空时间线")
    if q == "Q3_3_UNITY" and row["is_empty"] == "Y":
        reasons.append("空Unity工程")
    if q == "Q2_VIDEO" and row["folder"] not in folder_has_pr and row["folder"] not in folder_has_dw:
        reasons.append("仅成片无工程")

    in_ks = len(parts) >= 2 and parts[1] == "KS"
    if row["folder"] not in folder_has_ks:
        reasons.append("缺少KS目录")
    elif not in_ks:
        reasons.append("文件不在KS目录下")

    return reasons


def parse_root(root_dir: str, out_dir: str = "", only_student: str = None,
               include_files: bool = False) -> dict:
    """
    解析 root_dir 下的考生文件夹。
    only_student: 只解析某个考号（root_dir 下的一级目录名）
    include_files: 是否在返回值中包含全部文件明细（默认只含异常文件）
    """
    root = Path(root_dir).resolve()
    if not root.is_dir():
        return {"ok": False, "error": f"目录不存在或不是目录: {root}"}

    if not out_dir:
        out_dir = tempfile.mkdtemp(prefix="exam_parse_")
    out_path = Path(out_dir).resolve()
    out_path.mkdir(parents=True, exist_ok=True)

    mapping_path = out_path / MAPPING_CSV
    summary_path = out_path / SUMMARY_CSV

    folder_has_ks = set()
    student_dirs = []
    for d in root.iterdir():
        if not d.is_dir() or d.name in SKIP_DIRS or d.name.startswith("."):
            continue
        if only_student and d.name != only_student:
            continue
        student_dirs.append(d)
        if (d / "KS").is_dir():
            folder_has_ks.add(d.name)

    if only_student and not student_dirs:
        return {"ok": False, "error": f"未找到考号目录: {only_student}"}

    dw_roots = find_dw_roots(root)

    rows = []

    def add_row(row):
        rows.append(row)

    for d in student_dirs:
        for dirpath, dirnames, filenames in os.walk(d):
            p = Path(dirpath)

            if is_unity_project_root(p):
                rel = p.relative_to(root)
                inner_files = [f for f in p.rglob("*") if f.is_file()]
                total_size = sum(f.stat().st_size for f in inner_files if f.exists())
                inner_empty = (not inner_files) or total_size == 0
                add_row({
                    "folder": rel.parts[0],
                    "file_rel": str(rel).replace("\\", "/") + "/",
                    "size_bytes": total_size,
                    "sniff_type": "UNITY_DIR",
                    "question": "Q3_3_UNITY",
                    "subtype": "Unity工程目录" + (" [EMPTY]" if inner_empty else ""),
                    "reason": "识别到 Unity 工程根（Assets/ProjectSettings），整体归 Q3.3"
                              + (" [空工程/无实际文件]" if inner_empty else ""),
                    "manual": "Y" if inner_empty else "N",
                    "is_empty": "Y" if inner_empty else "N",
                })
                dirnames[:] = []
                continue

            dirnames[:] = [x for x in dirnames if x not in SKIP_DIRS and not x.startswith(".")]
            for fn in filenames:
                if is_system_file(fn):
                    continue
                pf = Path(dirpath) / fn
                try:
                    if pf.resolve() in (mapping_path, summary_path):
                        continue

                    rel = pf.relative_to(root)
                    file_size = pf.stat().st_size if pf.exists() else 0
                    is_empty = not file_has_meaningful_content(pf)
                    question, subtype, reason, manual = classify_file(pf, root, dw_roots)
                except OSError:
                    # 单个文件读取失败（如超过 Windows 260 字符路径限制的
                    # 工程临时文件）：记录为无法读取，不再打崩整包解析
                    add_row({
                        "folder": (Path(dirpath).relative_to(root)).parts[0],
                        "file_rel": str(Path(dirpath, fn).relative_to(root)).replace("\\", "/"),
                        "size_bytes": 0,
                        "sniff_type": "UNREADABLE",
                        "question": "UNKNOWN",
                        "subtype": "读取失败",
                        "reason": "文件无法读取（路径过长或被占用），请人工核对该文件",
                        "manual": "Y",
                        "is_empty": "Y",
                    })
                    continue
                if is_empty:
                    reason += " [空文件/无内容]"
                    subtype += " [EMPTY]"
                add_row({
                    "folder": rel.parts[0],
                    "file_rel": str(rel).replace("\\", "/"),
                    "size_bytes": file_size,
                    "sniff_type": sniff_type(pf),
                    "question": question,
                    "subtype": subtype,
                    "reason": reason,
                    "manual": "Y" if (manual or is_empty) else "N",
                    "is_empty": "Y" if is_empty else "N",
                })

    pr_by_folder = defaultdict(list)
    for r in rows:
        if r["question"] == "Q2_PR":
            pr_by_folder[r["folder"]].append(r)
    for _, items in pr_by_folder.items():
        items.sort(key=lambda x: x["size_bytes"], reverse=True)
        for idx, item in enumerate(items, 1):
            item["subtype"] = f"{item['subtype']} | PR候选#{idx}"

    folder_has_pr = {r["folder"] for r in rows if r["question"] == "Q2_PR"}
    folder_has_dw = {r["folder"] for r in rows if r["question"] == "Q2_DW"}

    for r in rows:
        reasons = build_abnormal_reasons(r, folder_has_pr, folder_has_dw, folder_has_ks)
        r["status"] = "ABNORMAL" if reasons else "OK"
        r["abnormal_type"] = "|".join(reasons)

    # 写文件级 CSV
    fields = ["folder", "file_rel", "sniff_type", "subtype", "reason",
              "is_empty", "status", "abnormal_type"]
    with open(mapping_path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)

    # 汇总
    by_folder = defaultdict(list)
    for r in rows:
        by_folder[r["folder"]].append(r)
    for d in student_dirs:
        by_folder.setdefault(d.name, [])

    summary_rows = []
    for folder, items in sorted(by_folder.items()):
        questions = sorted({x["question"] for x in items})
        pr_items = [x for x in items if x["question"] == "Q2_PR"]
        dw_items = [x for x in items if x["question"] == "Q2_DW"]
        video_items = [x for x in items if x["question"] == "Q2_VIDEO"]
        img_items = [x for x in items if x["question"] in ("Q1_2", "Q4_2", "UNKNOWN_IMAGE")]
        empty_items = [x for x in items if x["is_empty"] == "Y"]
        abnormal_items = [x for x in items if x["status"] == "ABNORMAL"]
        ab_types = sorted({t for x in abnormal_items for t in x["abnormal_type"].split("|") if t})

        flags = []
        if not items:
            flags.append("EMPTY")
        if folder not in folder_has_ks:
            flags.append("缺少KS目录")
        if any("EMPTY_TIMELINE" in x["subtype"] for x in pr_items):
            flags.append("PR空时间线")
        if any("PSD未导出" in x["subtype"] for x in items):
            flags.append("PSD未导出")
        if video_items and not pr_items and not dw_items:
            flags.append("仅视频/仅成片待人工")
        if empty_items:
            flags.append("含空文件")
        if abnormal_items:
            flags.append("含异常")
        if not any(q in ("Q1_2", "Q4_1", "Q4_2", "Q2_PR", "Q2_DW",
                         "Q1_1_AUDITION", "Q3_1_ANIMATE",
                         "Q3_2_3DSMAX", "Q3_3_UNITY") for q in questions):
            flags.append("可能仅其他题目文件或空目录")

        summary_rows.append({
            "folder": folder,
            "n_files": len(items),
            "n_empty_files": len(empty_items),
            "n_abnormal_files": len(abnormal_items),
            "questions": "|".join(questions) if questions else "",
            "abnormal_types": "|".join(ab_types),
            "has_Q1_1": "Y" if "Q1_1_AUDITION" in questions else "N",
            "has_Q1_2": "Y" if "Q1_2" in questions else "N",
            "has_Q2_PR": "Y" if "Q2_PR" in questions else "N",
            "has_Q2_DW": "Y" if "Q2_DW" in questions else "N",
            "has_Q3_1": "Y" if "Q3_1_ANIMATE" in questions else "N",
            "has_Q3_2": "Y" if "Q3_2_3DSMAX" in questions else "N",
            "has_Q3_3": "Y" if "Q3_3_UNITY" in questions else "N",
            "has_Q4_1": "Y" if "Q4_1" in questions else "N",
            "has_Q4_2": "Y" if "Q4_2" in questions else "N",
            "has_video": "Y" if video_items else "N",
            "n_images": len(img_items),
            "n_pr": len(pr_items),
            "n_dw": len(dw_items),
            "flags": "|".join(flags),
        })

    with open(summary_path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=[
            "folder", "n_files", "n_empty_files", "n_abnormal_files",
            "questions", "abnormal_types",
            "has_Q1_1", "has_Q1_2", "has_Q2_PR", "has_Q2_DW",
            "has_Q3_1", "has_Q3_2", "has_Q3_3", "has_Q4_1", "has_Q4_2", "has_video",
            "n_images", "n_pr", "n_dw", "flags",
        ])
        w.writeheader()
        w.writerows(summary_rows)

    type_counter = Counter()
    for r in rows:
        if r["status"] == "ABNORMAL":
            for t in r["abnormal_type"].split("|"):
                if t:
                    type_counter[t] += 1

    abnormal_files = [r for r in rows if r["status"] == "ABNORMAL"]
    result = {
        "ok": True,
        "root": str(root),
        "out_dir": str(out_path),
        "n_students": len(by_folder),
        "n_files": len(rows),
        "n_abnormal_files": len(abnormal_files),
        "n_abnormal_students": sum(1 for s in summary_rows if s["n_abnormal_files"] > 0),
        "abnormal_type_counts": dict(type_counter),
        "csv": {
            "mapping": str(mapping_path),
            "summary": str(summary_path),
        },
        "folder_summary": summary_rows,
        "abnormal_files": [
            {k: r[k] for k in ("folder", "file_rel", "question", "sniff_type",
                               "subtype", "reason", "abnormal_type")}
            for r in abnormal_files
        ],
    }
    if include_files:
        result["files"] = [
            {k: r[k] for k in ("folder", "file_rel", "question", "sniff_type",
                               "subtype", "reason", "is_empty", "status", "abnormal_type")}
            for r in rows
        ]
    return result