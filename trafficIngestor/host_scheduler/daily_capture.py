#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""按天定时执行单 CSV 采集（默认连续 30 天，每天一次）。

设计要点：
- 采集配置由本文件的 `CONFIG` / `ACTION_PROFILE` 提供（不再读取 single_csv/base.py）；
  每天只在运行时覆盖 `CSV_PATH` 和 `BASE_DST`，其余参数原样沿用。
- 每天把源任务 CSV 复制成独立工作副本再采集。因为
  `DELETE_CSV_RECORD_ON_SUCCESS=True` 会就地删行，直接对源文件采集会在第一天
  就把源 CSV 删空。
- 每天的输出写到 `<OUT_ROOT>/<YYYYMMDD>/`（由 `BASE_DST` 的父目录决定），30 天数据互不覆盖。
- 每天一个子进程跑单 CSV 入口；入口自带 5 轮重试（间隔 20 分钟）直到没有待采任务。
- 状态写入 `runtime/daily/state.json`，进程重启后自动跳过已完成的日期，
  未完成或中断的日期会续跑（沿用当天的工作副本，不会重复采集已成功的行）。
- 重启续跑按“目标天数 − 已完成天数”计算剩余天数：中途意外结束后再启动，
  只继续跑剩下的天数，不会把已完成的日期重新算一遍、也不会把窗口重新拉满 30 天。

用法：
    # 连续 30 天，每天 02:00 开跑（今天 02:00 已过则立即开跑）
    venv/bin/python trafficIngestor/host_scheduler/daily_capture.py --days 30 --at 02:00

    # 只跑今天这一轮（用于验证链路）
    venv/bin/python trafficIngestor/host_scheduler/daily_capture.py --once

    # 只看计划，不真正采集
    venv/bin/python trafficIngestor/host_scheduler/daily_capture.py --days 30 --dry-run

    # 强制重跑指定日期（已有数据目录不会被删除）
    venv/bin/python trafficIngestor/host_scheduler/daily_capture.py --once --date 20261211 --force

    # 忽略历史已完成天数，重新按 --days 开一轮全新计划
    venv/bin/python trafficIngestor/host_scheduler/daily_capture.py --days 30 --ignore-history
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import importlib.util
import json
import os
import pprint
import shutil
import signal
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Dict, List, Optional, Tuple


SOURCE_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = SOURCE_ROOT.parent
PROJECT_ROOT = REPO_ROOT

# 本脚本自带的采集配置：不再依赖 single_csv/base.py，需要换参数直接改这里
CONFIG = {
    "DELETE_CSV_RECORD_ON_SUCCESS": True,
    "BASE_DST": "/netdisk2/ww/daily/sgp/20261211/",
    # SGP 固定 IP 子网：172.18.0.0/24，网关 172.18.0.1，容器 172.18.0.2 起（最多 253 个）
    # 出口节点数 = 15（SGP 现有节点），自动容器数 = 15 × ⌈2 × 180 ÷ 180⌉ = 30
    "DOCKER_NETWORK": "traffic_ingestor_geo_sgp_net",
    "DOCKER_NETWORK_OUTPUT_NODES": 15,
    "DOCKER_NETWORK_SUBNET_PREFIX": 24,
    "DOCKER_NETWORK_GATEWAY": "172.18.0.1",
    "CONTAINER_IP_START": "172.18.0.2",
    # 容器数不设置时自动计算：出口节点数 × ⌈网站数 × 预估耗时 ÷ 冷却时间⌉，默认即 15 × 网站数，
    # 自动值最多 210 个（AUTO_CONTAINER_COUNT_MAX）；设置后作为上限。
    # "CONTAINER_COUNT": 15,
    # 同一出口节点访问同一网站的最小间隔（秒）；不设置时默认 180，设为 0 关闭。
    # "SITE_COOLDOWN_SECONDS": 180,
    # 单个任务的预估耗时（秒），用于自动计算容器数；不设置时默认 180。
    # "TASK_DURATION_ESTIMATE_SECONDS": 180,
    "CSV_PATH": os.path.join(
        PROJECT_ROOT,
        "scripts/result/ww/3xwiki_github.csv",
    ),
}
ACTION_PROFILE = "tools/browsers/chrome.py"
# 容器前缀与运行时锁都用这个名字
RUNTIME_NAME = "traffic_capture_single_csv_daily"

SCHEDULER_ENTRY = SOURCE_ROOT / "host_scheduler" / "single_csv_profiles.py"
DEFAULT_STATE_DIR = REPO_ROOT / "runtime" / "daily"

# 单天最多尝试次数：进程崩溃/中断后允许当天再跑一次
MAX_ATTEMPTS_PER_DAY = 2

_STOP = threading.Event()


# ============================ 日志 ============================

class Logger:
    """同时写标准输出和日志文件，行首带时间戳。"""

    def __init__(self, path: Path) -> None:
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def __call__(self, message: str) -> None:
        line = f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {message}"
        with self._lock:
            print(line, flush=True)
            with open(self.path, "a", encoding="utf-8") as handle:
                handle.write(line + "\n")
                handle.flush()


# ============================ 配置读取 ============================

def load_config_module(config_path: Path) -> ModuleType:
    """按路径加载采集配置模块（与 single_csv_profiles 的加载方式一致）。"""
    for import_root in (str(REPO_ROOT), str(SOURCE_ROOT)):
        if import_root not in sys.path:
            sys.path.insert(0, import_root)
    spec = importlib.util.spec_from_file_location(
        f"_daily_capture_config_{config_path.stem}", config_path
    )
    if spec is None or spec.loader is None:
        raise ImportError(f"无法加载配置文件: {config_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    if not isinstance(getattr(module, "CONFIG", None), dict):
        raise ValueError(f"配置文件缺少 CONFIG 字典: {config_path}")
    if not getattr(module, "ACTION_PROFILE", ""):
        raise ValueError(f"配置文件缺少 ACTION_PROFILE: {config_path}")
    return module


def resolve_out_root(base_dst: str) -> Path:
    """从 CONFIG 的 BASE_DST 推导按天输出根目录。

    `/netdisk2/ww/daily/20261211/` -> `/netdisk2/ww/daily`
    末尾不是 8 位日期时，直接把 BASE_DST 当成根目录。
    """
    path = Path(str(base_dst)).expanduser()
    name = path.name.rstrip("/")
    if len(name) == 8 and name.isdigit():
        return path.parent
    return path


# ============================ 状态 ============================

class State:
    """按日期记录执行状态，支持断点续跑。"""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.data: Dict[str, dict] = {}
        if path.is_file():
            try:
                raw = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(raw, dict) and isinstance(raw.get("days"), dict):
                    self.data = raw["days"]
            except (json.JSONDecodeError, OSError):
                self.data = {}

    def get(self, day: str) -> dict:
        return self.data.get(day, {})

    def update(self, day: str, **fields) -> None:
        entry = self.data.setdefault(day, {})
        entry.update(fields)
        self.save()

    def count_status(self, status: str) -> int:
        """统计已完成天数的入口：按状态计数，用于重启时扣减剩余天数。"""
        return sum(1 for entry in self.data.values() if entry.get("status") == status)

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "updated_at": datetime.now().isoformat(timespec="seconds"),
            "days": self.data,
        }
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        os.replace(tmp, self.path)


# ============================ 单日计划 ============================

@dataclass(frozen=True)
class DayPlan:
    day: str
    out_dir: Path
    work_csv: Path
    config_path: Path
    log_path: Path
    run_at: datetime


def build_day_plan(day: date, out_root: Path, state_dir: Path, at: Tuple[int, int], source_csv: Path) -> DayPlan:
    key = day.strftime("%Y%m%d")
    day_dir = state_dir / key
    return DayPlan(
        day=key,
        out_dir=out_root / key,
        work_csv=day_dir / source_csv.name,
        config_path=day_dir / "config.py",
        log_path=state_dir / "logs" / f"{key}.log",
        run_at=datetime.combine(day, datetime.min.time()).replace(hour=at[0], minute=at[1]),
    )


def count_csv_rows(path: Path) -> int:
    with open(path, "r", encoding="utf-8-sig", newline="") as handle:
        return sum(1 for _ in csv.DictReader(handle))


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def prepare_work_csv(source_csv: Path, work_csv: Path, reuse: bool, log: Logger) -> int:
    """复制一份当天工作副本。

    reuse=True 表示当天已经开跑过（崩溃/中断续跑），沿用残留副本以免重复采集；
    否则一律从源 CSV 重新复制，保证用的是最新的任务列表。
    """
    if reuse and work_csv.is_file() and count_csv_rows(work_csv) > 0:
        rows = count_csv_rows(work_csv)
        log(f"沿用已有工作副本 {work_csv}（剩余 {rows} 行）")
        return rows

    work_csv.parent.mkdir(parents=True, exist_ok=True)
    tmp = work_csv.with_suffix(work_csv.suffix + ".tmp")
    shutil.copy2(source_csv, tmp)
    os.replace(tmp, work_csv)
    if sha256_of(source_csv) != sha256_of(work_csv):
        raise RuntimeError(f"工作副本与源 CSV 不一致: {work_csv}")
    rows = count_csv_rows(work_csv)
    if rows <= 0:
        raise RuntimeError(f"源 CSV 没有数据行: {source_csv}")
    log(f"已复制任务 CSV: {source_csv} -> {work_csv}（{rows} 行）")
    return rows


def write_day_config(
    plan: DayPlan,
    base_config: dict,
    action_profile: str,
    source_config: Path,
    log: Logger,
) -> None:
    """生成当天配置：沿用本脚本 CONFIG，只覆盖 CSV_PATH / BASE_DST。"""
    config = dict(base_config)
    config["CSV_PATH"] = str(plan.work_csv)
    config["BASE_DST"] = str(plan.out_dir)
    plan.config_path.parent.mkdir(parents=True, exist_ok=True)
    plan.config_path.write_text(
        '"""自动生成，请勿手工修改。\n\n'
        f"日期: {plan.day}\n"
        f"来源配置: {source_config}\n"
        f"生成时间: {datetime.now():%Y-%m-%d %H:%M:%S}\n"
        '"""\n\n'
        f"CONFIG = {pprint.pformat(config, sort_dicts=False, width=100)}\n\n"
        f"ACTION_PROFILE = {action_profile!r}\n"
        f"RUNTIME_NAME = {RUNTIME_NAME!r}\n",
        encoding="utf-8",
    )
    log(f"已生成当天配置: {plan.config_path}")


# ============================ 等待 ============================

def wait_until(target: datetime, log: Logger, label: str) -> bool:
    """阻塞到目标时间；收到停止信号时返回 False。"""
    next_notice = 0.0
    while not _STOP.is_set():
        remaining = (target - datetime.now()).total_seconds()
        if remaining <= 0:
            return True
        if time.monotonic() >= next_notice:
            log(f"{label} 等待开始：距 {target:%Y-%m-%d %H:%M} 还有 "
                f"{remaining / 3600:.1f} 小时")
            next_notice = time.monotonic() + 1800
        _STOP.wait(min(remaining, 30))
    return False


# ============================ 执行 ============================

def run_day(plan: DayPlan, log: Logger) -> int:
    """跑一天的单 CSV 入口，返回退出码。"""
    cmd = [sys.executable, str(SCHEDULER_ENTRY), str(plan.config_path)]
    log("执行: " + " ".join(cmd))
    plan.log_path.parent.mkdir(parents=True, exist_ok=True)
    with open(plan.log_path, "a", encoding="utf-8") as log_file:
        log_file.write(f"\n===== {datetime.now():%Y-%m-%d %H:%M:%S} {plan.day} =====\n")
        log_file.flush()
        process = subprocess.Popen(
            cmd,
            cwd=str(REPO_ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            env={**os.environ, "PYTHONUNBUFFERED": "1"},
        )
        assert process.stdout is not None
        try:
            for line in process.stdout:
                log_file.write(line)
                log_file.flush()
                if _STOP.is_set():
                    continue
                print(line, end="", flush=True)
        finally:
            process.stdout.close()
            if _STOP.is_set() and process.poll() is None:
                log(f"收到停止信号，结束当天采集进程 pid={process.pid}")
                process.terminate()
                try:
                    process.wait(timeout=120)
                except subprocess.TimeoutExpired:
                    process.kill()
    return process.wait()


# ============================ 主流程 ============================

def parse_clock(text: str) -> Tuple[int, int]:
    try:
        hour_text, minute_text = text.split(":", 1)
        hour, minute = int(hour_text), int(minute_text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"--at 需要 HH:MM 格式: {text}") from exc
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise argparse.ArgumentTypeError(f"--at 超出范围: {text}")
    return hour, minute


def parse_date(text: str) -> date:
    try:
        return datetime.strptime(text, "%Y%m%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"日期需要 YYYYMMDD 格式: {text}") from exc


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="按天定时执行单 CSV 采集（默认使用本文件自带的 CONFIG）。"
    )
    parser.add_argument("--config", type=Path, default=None,
                        help="临时改用其它 profile 配置文件；默认使用本文件的 CONFIG")
    parser.add_argument("--csv", type=Path, default=None,
                        help="任务 CSV，默认取配置文件里的 CSV_PATH")
    parser.add_argument("--out-root", type=Path, default=None,
                        help="按天输出根目录，默认取 BASE_DST 的父目录")
    parser.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR,
                        help="状态与日志目录，默认 runtime/daily")
    parser.add_argument("--days", type=int, default=30, help="连续采集天数，默认 30")
    parser.add_argument("--ignore-history", action="store_true",
                        help="忽略 state.json 中已完成的次数，按 --days 重新开一轮；默认按"
                             "「目标天数 − 已完成天数」只续跑剩余天数")
    parser.add_argument("--start-date", type=parse_date, default=None,
                        help="首天日期 YYYYMMDD，默认今天")
    parser.add_argument("--at", type=parse_clock, default=(2, 0),
                        help="每天开始时间 HH:MM，默认 02:00")
    parser.add_argument("--date", type=parse_date, default=None,
                        help="只跑指定日期（配合 --once）")
    parser.add_argument("--once", action="store_true",
                        help="只跑一天（今天或 --date 指定日期）后退出")
    parser.add_argument("--force", action="store_true", help="忽略已完成状态强制重跑")
    parser.add_argument("--catch-up", action="store_true",
                        help="当天开始时间已过也立即补跑（默认跳过已过时间的日期）")
    parser.add_argument("--dry-run", action="store_true", help="只准备文件并打印命令，不采集")
    return parser.parse_args(argv)


def next_run_date(now: datetime, at: Tuple[int, int]) -> date:
    """下一个还没到点的运行日期：今天还没到 at 就是今天，否则明天。"""
    today_at = now.replace(hour=at[0], minute=at[1], second=0, microsecond=0)
    return now.date() if now < today_at else now.date() + timedelta(days=1)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    state_dir = args.state_dir.expanduser().resolve()
    logger = Logger(state_dir / "logs" / "driver.log")
    log = logger

    signal.signal(signal.SIGTERM, lambda *_: (_STOP.set(), log("收到 SIGTERM，准备退出")))
    signal.signal(signal.SIGINT, lambda *_: (_STOP.set(), log("收到 SIGINT，准备退出")))

    if args.config is None:
        base_config: dict = dict(CONFIG)
        action_profile = ACTION_PROFILE
        source_config = Path(__file__).resolve()
    else:
        module = load_config_module(args.config.expanduser().resolve())
        base_config = dict(module.CONFIG)
        action_profile = str(module.ACTION_PROFILE)
        source_config = args.config.expanduser().resolve()

    source_csv = (args.csv or Path(str(base_config["CSV_PATH"]))).expanduser().resolve()
    if not source_csv.is_file():
        log(f"FATAL: 任务 CSV 不存在: {source_csv}")
        return 2

    out_root = (args.out_root or resolve_out_root(str(base_config.get("BASE_DST", "")))).expanduser()
    out_root = out_root.resolve()

    state = State(state_dir / "state.json")

    # 重启续跑：已完成的天数从目标里扣掉，只继续跑剩余天数，不重新从第 1 天数满。
    done_days = 0 if args.ignore_history else state.count_status("done")
    if args.once:
        days = [args.date or date.today()]
        total_days = 1
        seq_base = 0
        if done_days:
            log(f"检测到已完成 {done_days} 天；--once 只跑指定单日，不参与天数扣减")
    else:
        total_days = max(int(args.days), 1)
        remaining = max(total_days - done_days, 0)
        if remaining <= 0:
            log(f"目标 {total_days} 天，state.json 中已完成 {done_days} 天，无需继续采集")
            log("全部计划执行完毕")
            return 0
        start = args.start_date or next_run_date(datetime.now(), args.at)
        days = [start + timedelta(days=offset) for offset in range(remaining)]
        seq_base = done_days
        if done_days:
            log(f"检测到已完成 {done_days} 天，本次继续跑剩余 {remaining} 天"
                f"（{days[0]:%Y%m%d} ~ {days[-1]:%Y%m%d}）")

    log(f"采集配置: {source_config}")
    log(f"任务 CSV: {source_csv}（{count_csv_rows(source_csv)} 行）")
    log(f"输出根目录: {out_root}")
    log(f"状态目录: {state_dir}")
    log(f"计划进度: 已完成 {seq_base}/{total_days} 天，本次执行 {len(days)} 天"
        f"（{days[0]:%Y%m%d} ~ {days[-1]:%Y%m%d}，每天 {args.at[0]:02d}:{args.at[1]:02d}）")

    exit_code = 0

    for index, day in enumerate(days, 1):
        if _STOP.is_set():
            break
        # 序号接着已完成的天数往下排（重启后不再是 [1/30] 重新开始）
        label = f"[{seq_base + index}/{total_days}]"
        plan = build_day_plan(day, out_root, state_dir, args.at, source_csv)
        entry = state.get(plan.day)

        if entry.get("status") == "done" and not args.force:
            log(f"{label} {plan.day} 已完成，跳过")
            continue
        if (entry.get("status") == "failed"
                and int(entry.get("attempts", 0)) >= MAX_ATTEMPTS_PER_DAY
                and not args.force):
            log(f"{label} {plan.day} 已失败 {entry.get('attempts')} 次，跳过")
            continue

        started_before = int(entry.get("attempts", 0)) > 0
        if not args.once and not args.dry_run:
            # 默认不补跑：没开跑过的日期一旦过了当天开始时间就跳过，等下一个 02:00。
            # 只有 --catch-up/--force，或该日期已经跑过一半（中断续跑）才立刻执行。
            if (not started_before and not args.catch_up and not args.force
                    and datetime.now() >= plan.run_at):
                log(f"{label} {plan.day} 已过 {plan.run_at:%H:%M}，"
                    "按默认策略不补跑，跳过")
                continue
            if not wait_until(plan.run_at, log, f"{label} {plan.day}"):
                break

        attempts = int(entry.get("attempts", 0)) + 1
        try:
            rows = prepare_work_csv(source_csv, plan.work_csv,
                                    reuse=int(entry.get("attempts", 0)) > 0, log=log)
            write_day_config(plan, base_config, action_profile, source_config, log)
        except Exception as exc:  # noqa: BLE001 - 准备失败要记录并继续下一天
            log(f"{label} {plan.day} 准备失败: {exc}")
            state.update(plan.day, status="failed", error=str(exc), attempts=attempts,
                         finished_at=datetime.now().isoformat(timespec="seconds"))
            exit_code = 1
            continue

        if args.dry_run:
            log(f"{label} {plan.day} 预演："
                f"{sys.executable} {SCHEDULER_ENTRY} {plan.config_path}")
            continue

        state.update(plan.day, status="running", attempts=attempts,
                     out_dir=str(plan.out_dir), rows=rows,
                     started_at=datetime.now().isoformat(timespec="seconds"))
        log(f"{label} {plan.day} 开始采集（第 {attempts} 次尝试，"
            f"{rows} 个任务，输出 {plan.out_dir}）")
        started = time.time()
        returncode = run_day(plan, log)
        elapsed = (time.time() - started) / 3600

        if _STOP.is_set() and returncode != 0:
            state.update(plan.day, status="interrupted",
                         finished_at=datetime.now().isoformat(timespec="seconds"))
            log(f"{label} {plan.day} 被中断，下次启动会续跑")
            exit_code = 130
            break

        status = "done" if returncode == 0 else "failed"
        state.update(plan.day, status=status, returncode=returncode,
                     hours=round(elapsed, 2),
                     finished_at=datetime.now().isoformat(timespec="seconds"))
        log(f"{label} {plan.day} 结束：退出码={returncode}，"
            f"耗时={elapsed:.2f} 小时，日志 {plan.log_path}")
        if returncode != 0:
            exit_code = 1

    if _STOP.is_set():
        log("已按停止信号退出")
    else:
        log("全部计划执行完毕")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
