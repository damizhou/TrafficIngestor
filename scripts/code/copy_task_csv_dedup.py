#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
功能:
- 把任务 CSV 归档到运行输出目录时先做去重，只保留不重复的行。
- 去重键为 (id, url, domain)，保留首次出现的顺序；表头原样保留。
- 默认处理 dreamhostx40_noech 的归档路径，可用 --src / --dst 覆盖。

使用方式:
- python scripts/code/copy_task_csv_dedup.py
- python scripts/code/copy_task_csv_dedup.py --dry-run
- python scripts/code/copy_task_csv_dedup.py --src <任务CSV> --dst <归档CSV>

说明:
- 目的大小写/换行与源文件保持一致（源文件带 BOM 时输出也带 BOM）。
- 目标文件已存在时先备份为 `<目标名>.bak_YYYYmmdd_HHMMSS`，再原子替换。
- 归档产物权限按仓库约定写成 664。
"""

from __future__ import annotations

import argparse
import csv
import os
import shutil
import stat
import sys
import tempfile
import time
from pathlib import Path
from typing import Dict, List, Sequence, Tuple


DEFAULT_SRC = "scripts/result/mlj/dreamhostx40_noech.csv"
DEFAULT_DST = "/netdisk/mlj/20261210/noech/data/dreamhostx40_noech.csv"
DEDUP_FIELDS: Tuple[str, ...] = ("id", "url", "domain")


def resolve_path(raw_path: str) -> Path:
    path = Path(raw_path).expanduser()
    if not path.is_absolute():
        path = (Path.cwd() / path).resolve()
    return path


def detect_encoding(path: Path) -> str:
    """源文件带 UTF-8 BOM 时沿用 utf-8-sig，否则用 utf-8。"""
    with open(path, "rb") as handle:
        head = handle.read(3)
    return "utf-8-sig" if head == b"\xef\xbb\xbf" else "utf-8"


def read_unique_rows(path: Path) -> Tuple[List[str], List[Dict[str, str]], int]:
    encoding = detect_encoding(path)
    with open(path, "r", encoding=encoding, newline="") as handle:
        reader = csv.DictReader(handle)
        fieldnames = list(reader.fieldnames or [])
        if not fieldnames:
            raise ValueError(f"CSV 没有表头: {path}")
        missing = [name for name in DEDUP_FIELDS if name not in fieldnames]
        if missing:
            raise ValueError(f"CSV 缺少去重字段 {missing}: {path}")

        seen = set()
        unique_rows: List[Dict[str, str]] = []
        total = 0
        for row in reader:
            total += 1
            key = tuple((row.get(name) or "").strip() for name in DEDUP_FIELDS)
            if key in seen:
                continue
            seen.add(key)
            unique_rows.append(row)
    return fieldnames, unique_rows, total


def write_csv_atomic(
    dst: Path,
    fieldnames: Sequence[str],
    rows: Sequence[Dict[str, str]],
    encoding: str,
) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        stamp = time.strftime("%Y%m%d_%H%M%S")
        backup = dst.with_name(f"{dst.name}.bak_{stamp}")
        shutil.copy2(dst, backup)
        print(f"已备份目标文件: {backup}")

    fd, temp_name = tempfile.mkstemp(
        dir=str(dst.parent),
        prefix=f".{dst.name}.",
        suffix=".tmp",
    )
    temp_path = Path(temp_name)
    try:
        with os.fdopen(fd, "w", encoding=encoding, newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(fieldnames))
            writer.writeheader()
            for row in rows:
                writer.writerow({name: row.get(name, "") for name in fieldnames})
        os.chmod(temp_path, 0o664)
        os.replace(temp_path, dst)
    except Exception:
        temp_path.unlink(missing_ok=True)
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="归档任务 CSV 时去重，只保留不重复的行",
    )
    parser.add_argument("--src", default=DEFAULT_SRC, help=f"任务 CSV（默认 {DEFAULT_SRC}）")
    parser.add_argument("--dst", default=DEFAULT_DST, help=f"归档 CSV（默认 {DEFAULT_DST}）")
    parser.add_argument("--dry-run", action="store_true", help="只统计不写文件")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    src = resolve_path(args.src)
    dst = resolve_path(args.dst)
    if not src.is_file():
        print(f"ERROR: 源文件不存在: {src}", file=sys.stderr)
        return 2

    fieldnames, unique_rows, total = read_unique_rows(src)
    print(
        f"源文件 {src.name}: 数据行 {total}，去重后 {len(unique_rows)} 行"
        f"（去掉 {total - len(unique_rows)} 行重复）"
    )
    if args.dry_run:
        print(f"[dry-run] 未写入 {dst}")
        return 0

    write_csv_atomic(dst, fieldnames, unique_rows, detect_encoding(src))
    size = dst.stat().st_size
    mode = stat.S_IMODE(dst.stat().st_mode)
    print(f"已写入 {dst}（{len(unique_rows)} 行，{size} 字节，权限 {oct(mode)}）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
