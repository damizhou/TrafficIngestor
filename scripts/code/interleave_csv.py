#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""将多个 CSV 均匀混合：按轮询方式逐条穿插，并重新编号 id。

表头统一为 id,url,domain（保留首个输入文件的表头）。

两种模式：
- 轮询穿插（默认）：把多个输入按 1:1:1 逐条穿插，适合从零生成混合文件。
- 均匀插入（--base）：保持已有文件的行序不变，把新数据按等间隔插进去。
"""

from __future__ import annotations

import argparse
import csv
import shutil
from datetime import datetime
from pathlib import Path
from typing import Dict, List


SCRIPT_DIR = Path(__file__).resolve().parent
SCRIPTS_DIR = SCRIPT_DIR.parent
DEFAULT_OUTPUT = SCRIPTS_DIR / "result" / "pcz" / "mixed_urls.csv"
DEFAULT_INPUTS = [
    SCRIPTS_DIR / "result" / "pcz" / "baike_urls.csv",
    SCRIPTS_DIR / "result" / "pcz" / "codeberg_urls.csv",
    SCRIPTS_DIR / "result" / "pcz" / "dailymail.csv",
]


def resolve_path(path: Path) -> Path:
    path = path.expanduser()
    return path if path.is_absolute() else (Path.cwd() / path).resolve()


def read_rows(input_path: Path) -> List[Dict[str, str]]:
    with input_path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if not reader.fieldnames:
            raise ValueError(f"CSV 文件缺少表头：{input_path}")
        rows: List[Dict[str, str]] = []
        for row in reader:
            url = (row.get("url") or "").strip()
            if not url:
                continue
            rows.append(
                {
                    "id": (row.get("id") or "").strip(),
                    "url": url,
                    "domain": (row.get("domain") or "").strip(),
                }
            )
    return rows


def filter_rows(rows: List[Dict[str, str]], domain_filter: str) -> List[Dict[str, str]]:
    """按 domain 子串筛选（不区分大小写）；domain 为空时回退到 url 匹配。"""
    keyword = domain_filter.strip().lower()
    if not keyword:
        return rows
    keep: List[Dict[str, str]] = []
    for row in rows:
        haystack = row["domain"] or row["url"]
        if keyword in haystack.lower():
            keep.append(row)
    return keep


def dedupe_rows(
    rows: List[Dict[str, str]], seen: set[str] | None = None
) -> List[Dict[str, str]]:
    """按 url 去重，保留首次出现；seen 可传入已占用的 url 集合。"""
    occupied = seen if seen is not None else set()
    unique: List[Dict[str, str]] = []
    for row in rows:
        if row["url"] in occupied:
            continue
        occupied.add(row["url"])
        unique.append(row)
    return unique


def interleave(
    groups: List[List[Dict[str, str]]], dedupe: bool = False
) -> List[Dict[str, str]]:
    """按轮询顺序逐条穿插；某组取完后其余组继续，保证整体均匀。"""
    seen: set[str] = set()
    queues = [list(group) for group in groups]
    merged: List[Dict[str, str]] = []
    cursor = 0
    while any(queues):
        queue = queues[cursor % len(queues)]
        cursor += 1
        if not queue:
            continue
        row = queue.pop(0)
        if dedupe:
            key = row["url"]
            if key in seen:
                continue
            seen.add(key)
        merged.append(row)
    return merged


def insert_evenly(
    base_rows: List[Dict[str, str]], extra_rows: List[Dict[str, str]]
) -> List[Dict[str, str]]:
    """保持 base 行序不变，把 extra 按等间隔摊开插入（不随机）。"""
    if not extra_rows:
        return list(base_rows)
    if not base_rows:
        return list(extra_rows)

    base_count = len(base_rows)
    extra_count = len(extra_rows)
    merged: List[Dict[str, str]] = []
    extra_index = 0
    for index, row in enumerate(base_rows):
        # 第 j 条待插入数据的目标位置是 base 坐标 (j + 0.5) * base/extra
        while extra_index < extra_count:
            target = (extra_index + 0.5) * base_count / extra_count
            if target > index:
                break
            merged.append(extra_rows[extra_index])
            extra_index += 1
        merged.append(row)
    merged.extend(extra_rows[extra_index:])
    return merged


def spread_by_domain(rows: List[Dict[str, str]]) -> List[Dict[str, str]]:
    """把同一来源下的多个 domain 分层摊开：大组做底，小组等间隔插入。

    这样 www.bbc.co.uk 这类少量域名不会扎堆在源文件自身的随机位置。
    """
    buckets: Dict[str, List[Dict[str, str]]] = {}
    for row in rows:
        buckets.setdefault(row["domain"], []).append(row)
    if len(buckets) <= 1:
        return list(rows)
    ordered = sorted(buckets.items(), key=lambda item: len(item[1]), reverse=True)
    merged = list(ordered[0][1])
    for _, group in ordered[1:]:
        merged = insert_evenly(merged, group)
    return merged


def write_rows(output_path: Path, rows: List[Dict[str, str]]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = output_path.with_name(output_path.name + ".tmp")
    try:
        with temporary.open("w", encoding="utf-8-sig", newline="") as destination:
            writer = csv.DictWriter(destination, fieldnames=["id", "url", "domain"])
            writer.writeheader()
            writer.writerows(rows)
        temporary.replace(output_path)
    finally:
        temporary.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "inputs",
        nargs="*",
        type=Path,
        default=DEFAULT_INPUTS,
        help=f"输入 CSV，默认：{', '.join(str(p) for p in DEFAULT_INPUTS)}",
    )
    parser.add_argument(
        "--output", type=Path, default=DEFAULT_OUTPUT, help=f"输出 CSV，默认：{DEFAULT_OUTPUT}"
    )
    parser.add_argument("--dedupe", action="store_true", help="按 url 去重（保留首次出现）")
    parser.add_argument(
        "--domain-filter", default="", help="只保留 domain 含该子串的行（不区分大小写）"
    )
    parser.add_argument(
        "--base",
        type=Path,
        default=None,
        help="已有的混合文件；输入行会按等间隔插入其中，保持其原有行序",
    )
    parser.add_argument(
        "--spread-domains",
        action="store_true",
        help="插入前先按 domain 分层摊开，避免少量域名扎堆",
    )
    parser.add_argument(
        "--keep-ids",
        action="store_true",
        help="保留各行在源文件中的原始 id，不重新连续编号（不同来源的 id 会重复）",
    )
    args = parser.parse_args()

    output_path = resolve_path(args.output)
    groups: List[List[Dict[str, str]]] = []
    print("=" * 60)
    for input_path in args.inputs:
        path = resolve_path(input_path)
        if not path.is_file():
            raise FileNotFoundError(f"输入文件不存在：{path}")
        rows = read_rows(path)
        kept = filter_rows(rows, args.domain_filter)
        groups.append(kept)
        if args.domain_filter:
            print(f"{path.name}: {len(rows)} 行，命中 {len(kept)} 行")
        else:
            print(f"{path.name}: {len(rows)} 行")
    print("=" * 60)

    if args.base is not None:
        base_path = resolve_path(args.base)
        if not base_path.is_file():
            raise FileNotFoundError(f"基准文件不存在：{base_path}")
        if output_path != base_path and output_path in {
            resolve_path(p) for p in args.inputs
        }:
            raise ValueError("输出文件不能与任一输入文件相同")
        base_rows = read_rows(base_path)
        extra_rows = [row for group in groups for row in group]
        if args.dedupe:
            extra_rows = dedupe_rows(extra_rows, {row["url"] for row in base_rows})
        if args.spread_domains:
            extra_rows = spread_by_domain(extra_rows)
        print(f"基准文件 {base_path.name}: {len(base_rows)} 行")
        print(f"待插入: {len(extra_rows)} 行（已按 url 去重，含基准确认）")
        merged = insert_evenly(base_rows, extra_rows)

        if output_path == base_path:
            backup = base_path.with_name(
                base_path.name
                + ".bak_before_insert_"
                + datetime.now().strftime("%Y%m%d_%H%M%S")
            )
            shutil.copy2(base_path, backup)
            print(f"已备份原文件：{backup}")
    else:
        for path in args.inputs:
            if resolve_path(path) == output_path:
                raise ValueError("输出文件不能与任一输入文件相同")
        if args.dedupe:
            groups = [dedupe_rows(group) for group in groups]
        merged = interleave(groups, dedupe=args.dedupe)

    if not args.keep_ids:
        for index, row in enumerate(merged, start=1):
            row["id"] = str(index)
    write_rows(output_path, merged)

    mode = "等间隔插入" if args.base is not None else "轮询穿插"
    id_note = "，保留源文件 id" if args.keep_ids else "，id 已重新编号"
    print(
        f"混合后共 {len(merged)} 行"
        f"（{mode}{'，已按 url 去重' if args.dedupe else ''}{id_note}）"
    )
    print(f"输出文件：{output_path}")


if __name__ == "__main__":
    main()
