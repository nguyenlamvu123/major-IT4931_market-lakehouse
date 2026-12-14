#!/usr/bin/env python3
"""Ghép báo cáo tổng docs/BAO-CAO.md từ các chương trong docs/report/ (việc D.7).

    python scripts/build_report.py          # hoặc: make report

Mỗi vai sửa chương của mình (docs/report/<vai>.md); chạy lại lệnh này để cập nhật bản tổng.
Dòng ``<!-- include: <đường dẫn> -->`` chèn nội dung một file khác (bỏ dòng tiêu đề đầu).
Bản tổng có thể xuất PDF/Word bằng pandoc: ``pandoc docs/BAO-CAO.md -o BAO-CAO.docx``.
"""

from __future__ import annotations

import re
from pathlib import Path

DOCS = Path(__file__).resolve().parents[1] / "docs"
REPORT = DOCS / "report"
OUT = DOCS / "BAO-CAO.md"

# (file chương, tiêu đề trong bản tổng hoặc None để giữ tiêu đề gốc)
CHAPTERS = [
    ("01-dat-van-de.md", None),
    ("02-kien-truc.md", None),
    ("A-ingest.md", "Chương 3. Thu thập dữ liệu và Kafka (A)"),
    ("B-speed.md", "Chương 4. Xử lý thời gian thực: speed layer (B)"),
    ("C-batch.md", "Chương 5. Batch layer và data lake (C)"),
    ("D-infra.md", "Chương 6. Hạ tầng, triển khai và dashboard (D)"),
    ("07-ket-qua-phan-tich.md", None),
    ("08-bai-hoc.md", None),
    ("09-demo-ket-luan.md", None),
]
INCLUDE = re.compile(r"^<!-- include: (.+?) -->$", re.MULTILINE)


def _strip(text: str) -> str:
    """Bỏ dòng tiêu đề cấp 1 đầu tiên và khối ghi chú ``>`` (hướng dẫn viết) ngay sau nó."""
    lines = text.splitlines()
    if lines and lines[0].startswith("# "):
        lines = lines[1:]
    while lines and (not lines[0].strip() or lines[0].startswith(">")):
        lines = lines[1:]
    return "\n".join(lines)


def _demote(text: str) -> str:
    """Hạ mọi tiêu đề một cấp để chương là cấp 1 duy nhất."""
    out, fenced = [], False
    for line in text.splitlines():
        if line.startswith("```"):
            fenced = not fenced
        out.append("#" + line if not fenced and line.startswith("#") else line)
    return "\n".join(out)


def build() -> str:
    parts = [
        "# Báo cáo BTL IT4931: Nền tảng giám sát thị trường tài chính thời gian thực",
        "",
        "> File sinh tự động bằng `python scripts/build_report.py` từ `docs/report/`. "
        "Sửa các file chương, không sửa file này.",
        "",
        "## Mục lục",
        "",
    ]
    chapters = []
    for name, title in CHAPTERS:
        path = REPORT / name
        raw = path.read_text(encoding="utf-8")
        heading = title or raw.splitlines()[0].lstrip("# ").strip()
        body = INCLUDE.sub(
            lambda m: _strip((REPORT / m.group(1)).resolve().read_text(encoding="utf-8")),
            _strip(raw),
        )
        chapters.append((heading, body.strip()))
        parts.append(f"- {heading}")
    for heading, body in chapters:
        parts += ["", f"## {heading}", "", _demote(body)]
    parts += ["", "## Phụ lục", "",
              "- Runbook: `docs/runbook.md`",
              "- Số liệu đầy đủ: `docs/metrics.md`, `docs/metrics/`",
              "- Nhật ký sự cố: `docs/lessons/`",
              "- Quy trình GitHub và bản đồ nhánh: `docs/github-workflow.md`, `docs/branching.md`"]
    return "\n".join(parts) + "\n"


def main() -> None:
    OUT.write_text(build(), encoding="utf-8")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
