#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
base_traffic_ingestor.py

流量采集器基类，封装 Docker 容器池管理、任务调度、文件处理等通用逻辑。
各具体采集脚本继承此基类，只需配置参数和实现差异部分。
"""

from __future__ import annotations
import csv
import hashlib
import ipaddress
import math
import os
import posixpath
import re
import stat
import sys
import time
import json
import signal
import queue
import subprocess
import shutil
import threading
import tempfile
from abc import ABC, abstractmethod
from collections import Counter
from pathlib import Path
from typing import Optional, List, Dict, Tuple, Any
from concurrent.futures import ThreadPoolExecutor

from host_scheduler.exit_ip_probe import query_container
from host_scheduler.serverchan_notify import send_notification
from host_scheduler.egress_cooldown import (
    CooldownTaskQueue,
    EgressCooldownGate,
    describe_container_ips,
    task_site_key,
)

try:
    from tqdm import tqdm
except ModuleNotFoundError:
    tqdm = None

# 添加源码根目录到路径，并单独保留仓库根目录用于配置、数据和运行目录。
CURRENT_DIR: str = os.path.dirname(os.path.abspath(__file__))
SOURCE_ROOT: str = os.path.dirname(CURRENT_DIR)
PROJECT_ROOT: str = os.path.dirname(SOURCE_ROOT)
for import_root in (PROJECT_ROOT, SOURCE_ROOT):
    if import_root not in sys.path:
        sys.path.insert(0, import_root)


def get_real_username() -> str:
    """获取当前登录用户名"""
    return os.environ.get('USER') or os.getlogin()


def get_default_uid() -> int:
    """Return the host uid, with a Windows-safe fallback for import-time defaults."""
    getuid = getattr(os, "getuid", None)
    return int(getuid()) if getuid is not None else 1000


def get_default_gid() -> int:
    """Return the host gid, with a Windows-safe fallback for import-time defaults."""
    getgid = getattr(os, "getgid", None)
    return int(getgid()) if getgid is not None else 1000


class FatalIngestorError(RuntimeError):
    """Stop scheduling immediately because continuing could corrupt shared state."""


class BaseTrafficIngestor(ABC):
    """
    流量采集器基类

    子类需要：
    1. 设置类属性（配置参数）
    2. 实现 fetch_jobs() 方法获取任务
    3. 可选：覆盖 process_result() 方法自定义结果处理
    4. 可选：覆盖 on_task_success() / on_task_failed() 方法
    """

    CURRENT_DIR: str = CURRENT_DIR
    SOURCE_ROOT: str = SOURCE_ROOT
    PROJECT_ROOT: str = PROJECT_ROOT

    # ============== 子类必须设置的配置 ==============
    BASE_NAME: str = ""
    CONTAINER_PREFIX: str = ""
    HOST_CODE_PATH: str = ""
    BASE_DST: str = ""

    # ============== 可选配置（有默认值）==============
    # 容器池规模。None 表示自动：开启站点冷却时按
    #   出口节点数 × ⌈网站数 × TASK_DURATION_ESTIMATE_SECONDS ÷ SITE_COOLDOWN_SECONDS⌉
    # 计算（默认即 15 × 网站数），关闭冷却时为 200；显式设置时作为上限。最终再与任务数取较小值。
    CONTAINER_COUNT: Optional[int] = None
    DOCKER_IMAGE = "chuanzhoupan/trace_spider_chrome:153_260909"
    BROWSER_NAME: str = "chrome"
    BROWSER_VERSION_COMMANDS: Tuple[Tuple[str, ...], ...] = (
        ("google-chrome", "--version"),
        ("google-chrome-stable", "--version"),
        ("chromium", "--version"),
        ("chromium-browser", "--version"),
    )
    ACTION_PROFILE: str = ""
    SYNC_DEFAULT_ACTION: bool = False
    CONTAINER_CODE_PATH: str = "/app"
    CONTAINER_TMPFS_MOUNTS: Tuple[str, ...] = (
        "/tmp:rw,size=512m,mode=1777,nr_inodes=65536",
        (
            "/root/.config/google-chrome/Crash Reports:"
            "rw,size=64m,mode=0700,nr_inodes=4096"
        ),
    )
    CREATE_WITH_TTY: bool = True
    DOCKER_EXEC_TIMEOUT: int = 6000
    HOST_CODE_CLEANUP_TIMEOUT: int = 600
    RETRY: int = 5
    FIRST_EXEC_INTERVAL: float = 1.0
    SAME_ID_EXEC_INTERVAL: float = 2.0
    DOCKER_NETWORK: Optional[str] = None
    CONTAINER_IP_START: Optional[str] = None
    DOCKER_DNS: Optional[str] = None
    DOCKER_NETWORK_SUBNET_PREFIX: int = 24
    DOCKER_NETWORK_GATEWAY: Optional[str] = None
    DOCKER_NETWORK_ATTACHMENT_WARN_THRESHOLD: Optional[int] = 900
    MOUNT_CODE_IN_CONTAINERS: bool = True
    CLEAN_AND_RECREATE_CONTAINERS: bool = True
    # 默认 bridge 上按序号逐个创建容器，使容器序号与 Docker 分配的 IP 一一对应；False 恢复 20 线程并发创建。
    SEQUENTIAL_CREATE_ON_DEFAULT_BRIDGE: bool = True
    DISABLE_OFFLOAD_DURING_POOL_PREPARE: bool = True
    DEFAULT_UID: int = get_default_uid()
    DEFAULT_GID: int = get_default_gid()
    CLEAR_HOST_CODE_SUBDIRS_AFTER_BATCH: bool = False
    VERIFY_BASE_DST_WRITABLE_ON_START: bool = True
    NORMALIZE_SUCCESS_OUTPUT_MODES: bool = True
    SUCCESS_OUTPUT_DIR_MODE: int = 0o775
    SUCCESS_OUTPUT_FILE_MODE: int = 0o664
    RESULT_DOMAIN_ROOT_DIR: str = "data"
    TASK_CSV_DATA_ROOT_LAYOUT: bool = True
    # 复制到输出目录的任务 CSV 留档是否按 (id, url, domain) 去重；批量采集依赖副本里的
    # 重复行做 manifest，BATCH_BY_DOMAIN 开启时始终保留原样。
    DEDUPE_TASK_CSV_COPY: bool = True
    SUCCESS_DELETE_GUARD_FIELD: str = "url"
    DELETE_CSV_RECORD_ON_SUCCESS: bool = True
    CLEANUP_WAIT_SECONDS_ON_INCOMPLETE: float = 60.0
    WORKER_QUEUE_WAIT_TIMEOUT: float = 0.0
    # 同一出口节点访问同一网站（CSV domain 列）的最小启动间隔（秒）；0 表示关闭。
    SITE_COOLDOWN_SECONDS: float = 180.0
    # 单个任务的预估耗时（秒），用于自动计算容器数。
    TASK_DURATION_ESTIMATE_SECONDS: float = 180.0
    # 自动计算的容器数上限：无论 CSV 中有多少个网站，自动容器数都不超过该值。
    AUTO_CONTAINER_COUNT_MAX: int = 210
    # 默认 bridge 网络的出口节点数；容器 IP 最后 8 位 % 节点数 相同的容器共用同一出口。
    DEFAULT_BRIDGE_OUTPUT_NODES: int = 15
    # 自建网络（设置了 DOCKER_NETWORK）的出口节点数；开启冷却时必须在配置中给出。
    DOCKER_NETWORK_OUTPUT_NODES: Optional[int] = None
    # 采集前只探测前 min(容器数, 网络出口节点数) 个容器。
    LOG_CONTAINER_EXIT_IPS: bool = True
    EXIT_IP_PROBE_TIMEOUT: int = 60
    SERVERCHAN_SENDKEY_ENV: str = "SERVERCHAN_SENDKEY"

    def __init__(self):
        self._runtime_entry_script = self.get_entry_script_path()
        self.configure_runtime_identity()
        self._stats_lock = threading.Lock()
        self._csv_lock = threading.Lock()
        self._task_success_context = threading.local()
        self._pbar = None
        self._first_exec_lock = threading.Lock()
        self._first_exec_next_ts = 0.0
        self._first_exec_done_containers = set()
        self._same_id_exec_lock = threading.Lock()
        self._same_id_next_ts: Dict[Tuple[str, str], float] = {}
        self._runtime_prepared = False
        self._browser_label = ""
        self._runtime_lock_handle = None
        self._runtime_lock_path = ""
        self._copied_task_csv_path = ""
        self._execution_task_log_lock = threading.Lock()
        self._execution_task_log_path = ""
        self._pending_console_log_lines: List[str] = []
        self._fatal_error_lock = threading.Lock()
        self._fatal_error: Optional[BaseException] = None
        self._stop_tasks_event = threading.Event()

        # 全局统计
        self._global_start_time = 0.0
        self._global_ok = 0
        self._global_fail = 0
        self._global_total_jobs = 0
        self._global_task_elapsed_total = 0.0
        self._resolved_container_count: Optional[int] = None
        # Containers that were forcibly removed after an execution timeout.
        # Their workers must stop pulling new tasks so retries cannot be sent
        # to a container that no longer exists.
        self._unusable_containers = set()
        # 出口节点 × 网站 冷却门控；容器池准备好后创建，SITE_COOLDOWN_SECONDS=0 时为 None
        self._egress_gate: Optional[EgressCooldownGate] = None
        self._exit_ip_failures: List[str] = []

    @staticmethod
    def estimate_remaining_eta_seconds(remaining: int, per_min: float) -> float:
        """按剩余任务数除以每分钟完成数估算剩余墙钟时间。"""
        if remaining <= 0 or per_min <= 0:
            return 0.0
        return remaining / per_min * 60.0

    @staticmethod
    def format_duration(seconds: float) -> str:
        """按时间跨度选择单位：不足 1 小时用分钟，不足 24 小时用小时+分钟，否则用天+小时+分钟。"""
        minutes = max(float(seconds), 0.0) / 60.0
        if minutes < 60.0:
            return f"{minutes:.1f}分钟"
        total_minutes = int(round(minutes))
        if total_minutes < 24 * 60:
            hours, remain_minutes = divmod(total_minutes, 60)
            return f"{hours}小时{remain_minutes}分钟"
        days, remain_minutes = divmod(total_minutes, 24 * 60)
        hours, minutes = divmod(remain_minutes, 60)
        return f"{days}天{hours}小时{minutes}分钟"

    def record_fatal_error(self, error: BaseException) -> None:
        """Record the first fatal error and stop workers from taking new tasks."""
        with self._fatal_error_lock:
            if self._fatal_error is None:
                self._fatal_error = error
        self._stop_tasks_event.set()

    # ============== 日志 ==============
    def log(self, *args) -> None:
        """打印带时间戳的日志，适配进度条"""
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        msg = f"[{ts}] " + " ".join(str(x) for x in args)
        if self._pbar is not None and tqdm is not None:
            tqdm.write(msg)
        else:
            print(msg, flush=True)
        self._append_console_log_line(msg)

    def _append_console_log_line(self, line: str) -> None:
        """Append one console line, buffering startup output until the log exists."""
        with self._execution_task_log_lock:
            if not self._execution_task_log_path:
                self._pending_console_log_lines.append(line)
                return
            with open(self._execution_task_log_path, "a", encoding="utf-8") as log_file:
                log_file.write(line)
                log_file.write("\n")
                log_file.flush()

    def initialize_execution_task_log(self) -> Optional[str]:
        """Create one console text log for the current execution."""
        csv_path = str(getattr(self, "CSV_PATH", "") or "").strip()
        if not csv_path:
            return None

        logs_dir = os.path.join(os.path.abspath(str(self.BASE_DST)), "logs")
        os.makedirs(logs_dir, exist_ok=True)
        self.chown_path(logs_dir)
        self.normalize_success_output_dirs(str(self.BASE_DST), logs_dir)

        timestamp = time.strftime("%Y%m%d_%H_%M_%S")
        csv_name = os.path.basename(csv_path)
        base_name = f"{timestamp}_{csv_name}"
        candidate = os.path.join(logs_dir, f"{base_name}.log")
        sequence = 1
        while True:
            try:
                with open(candidate, "x", encoding="utf-8"):
                    pass
                break
            except FileExistsError:
                sequence += 1
                candidate = os.path.join(logs_dir, f"{base_name}_{sequence}.log")

        self.chown_path(candidate)
        self.normalize_success_output_path(candidate)
        with self._execution_task_log_lock:
            self._execution_task_log_path = candidate
            with open(candidate, "a", encoding="utf-8") as log_file:
                for line in self._pending_console_log_lines:
                    log_file.write(line)
                    log_file.write("\n")
                log_file.flush()
            self._pending_console_log_lines.clear()
        self.log(f"任务执行日志: {candidate}")
        return candidate

    @staticmethod
    def compact_error(error: Any, limit: int = 1600) -> str:
        """Keep failure logs readable without hiding the useful part."""
        text = str(error or "")
        if len(text) <= limit:
            return text
        return f"{text[:limit]}...<truncated {len(text) - limit} chars>"

    # ============== 命令执行 ==============
    def run_cmd(self, cmd: List[str], timeout: Optional[int] = None) -> subprocess.CompletedProcess:
        """执行命令并返回结果"""
        return subprocess.run(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, timeout=timeout
        )

    def get_entry_script_path(self) -> Optional[Path]:
        """Return the current collector entry script path when available."""
        module = sys.modules.get(type(self).__module__)
        raw_path = getattr(module, "__file__", None) if module is not None else None
        if not raw_path:
            return None
        try:
            return Path(raw_path).resolve()
        except OSError:
            return Path(raw_path)

    @staticmethod
    def normalize_runtime_name(name: str, fallback: str = "collector") -> str:
        """Normalize arbitrary names into safe filesystem / Docker identifiers."""
        cleaned = re.sub(r"[^0-9A-Za-z_.-]+", "_", str(name or "").strip())
        cleaned = cleaned.strip("._-")
        return cleaned or fallback

    @staticmethod
    def shorten_runtime_name(name: str, max_length: int = 48) -> str:
        """Keep identifiers readable while staying within Docker naming limits."""
        if max_length <= 8 or len(name) <= max_length:
            return name
        digest = hashlib.sha1(name.encode("utf-8")).hexdigest()[:8]
        head = max_length - len(digest) - 1
        return f"{name[:head]}-{digest}"

    def build_runtime_name(self) -> str:
        """Derive a runtime name for container and workspace identity."""
        raw_name = str(getattr(type(self), "BASE_NAME", "") or "").strip()
        if not raw_name and self._runtime_entry_script is not None:
            raw_name = self._runtime_entry_script.stem
        if not raw_name and self.HOST_CODE_PATH:
            raw_name = Path(self.HOST_CODE_PATH).name
        if not raw_name:
            raw_name = type(self).__name__
        normalized = self.normalize_runtime_name(raw_name, fallback="traffic_ingestor")
        return self.shorten_runtime_name(normalized, max_length=48)

    def parse_browser_version_major(self, version_output: str) -> str:
        """Extract a browser major version from version command output."""
        matched = re.search(r"\d+", str(version_output or ""))
        return matched.group(0) if matched else ""

    def build_browser_artifact_label(self, version_output: str) -> str:
        """Build the stable artifact label used by all tasks in this run."""
        browser = self.normalize_runtime_name(self.BROWSER_NAME, fallback="browser").lower()
        major = self.parse_browser_version_major(version_output)
        if not browser or not major:
            raise RuntimeError(
                f"invalid browser label: browser={self.BROWSER_NAME!r}, version={version_output!r}"
            )
        return f"{browser}{major}"

    def detect_browser_label(self, container: str) -> str:
        """Probe browser version once inside a started container."""
        attempts: List[str] = []
        for version_cmd in self.BROWSER_VERSION_COMMANDS:
            if not version_cmd:
                continue
            cmd = ["docker", "exec", container, *version_cmd]
            cp = self.run_cmd(cmd, timeout=30)
            output = " ".join(
                part.strip()
                for part in (cp.stdout, cp.stderr)
                if part and part.strip()
            )
            if cp.returncode == 0:
                try:
                    label = self.build_browser_artifact_label(output)
                except RuntimeError as e:
                    attempts.append(f"{' '.join(version_cmd)} -> {e}")
                    continue
                self.log(
                    f"browser version detected: container={container}, "
                    f"browser={self.BROWSER_NAME}, version={output}, label={label}"
                )
                return label
            attempts.append(f"{' '.join(version_cmd)} -> rc={cp.returncode}, output={output or '<empty>'}")

        detail = " | ".join(attempts) if attempts else "no browser version command configured"
        self.log(f"FATAL: 浏览器版本探测失败: container={container}, {detail}")
        sys.exit(2)

    def configure_runtime_identity(self) -> None:
        """Populate BASE_NAME / CONTAINER_PREFIX / HOST_CODE_PATH when subclasses omit them."""
        runtime_name = self.build_runtime_name()
        self.BASE_NAME = runtime_name
        self.CONTAINER_PREFIX = f"{get_real_username()}_{runtime_name}"
        if not self.HOST_CODE_PATH:
            self.HOST_CODE_PATH = os.path.join(
                self.PROJECT_ROOT,
                "runtime",
                "workspaces",
                runtime_name,
            )

    def acquire_runtime_lock(self) -> None:
        """Reject a second collector process using the same runtime namespace."""
        if os.name != "posix":
            return

        import fcntl

        lock_path = Path("/tmp") / f"traffic_ingestor_{self.BASE_NAME}.lock"
        lock_handle = lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as e:
            lock_handle.seek(0)
            owner = lock_handle.read().strip() or "owner metadata unavailable"
            lock_handle.close()
            raise RuntimeError(
                f"runtime already active: namespace={self.BASE_NAME}, "
                f"lock={lock_path}, owner={owner}"
            ) from e

        lock_handle.seek(0)
        lock_handle.truncate()
        lock_handle.write(
            f"pid={os.getpid()} started={time.strftime('%Y-%m-%d %H:%M:%S')} "
            f"argv={' '.join(sys.argv)}\n"
        )
        lock_handle.flush()
        self._runtime_lock_handle = lock_handle
        self._runtime_lock_path = str(lock_path)
        self.log(f"runtime lock acquired: {lock_path}")

    def release_runtime_lock(self) -> None:
        """Release the current runtime namespace lock."""
        lock_handle = self._runtime_lock_handle
        if lock_handle is None:
            return

        if os.name == "posix":
            import fcntl

            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
        lock_handle.close()
        self._runtime_lock_handle = None

    # ============== Docker 容器管理 ==============
    def ensure_docker_available(self) -> None:
        """确保 Docker 可用"""
        try:
            self.run_cmd(["docker", "version"]).check_returncode()
        except Exception as e:
            self.log("FATAL: docker 不可用。", e)
            sys.exit(2)

    def container_exists(self, name: str) -> Optional[bool]:
        """检查容器是否存在，返回 None 表示不存在"""
        cp = self.run_cmd(["docker", "inspect", "-f", "{{.State.Running}}", name])
        if cp.returncode != 0:
            return None
        out = cp.stdout.strip().lower()
        return (out == "true") or (out == "false")

    def container_running(self, name: str) -> bool:
        """检查容器是否正在运行"""
        cp = self.run_cmd(["docker", "inspect", "-f", "{{.State.Running}}", name])
        return (cp.returncode == 0) and (cp.stdout.strip().lower() == "true")

    def build_container_ip(self, index: int) -> Optional[str]:
        """按容器序号生成固定 IP；未配置时返回 None。"""
        if not self.CONTAINER_IP_START:
            return None
        try:
            return str(ipaddress.IPv4Address(self.CONTAINER_IP_START) + index)
        except ValueError as e:
            self.log(f"FATAL: 非法的容器起始 IP：{self.CONTAINER_IP_START} -> {e}")
            sys.exit(2)

    def get_target_docker_network(self) -> str:
        """返回固定 IP 所在的目标 Docker 网络名。"""
        return self.DOCKER_NETWORK or "bridge"

    def get_docker_dns_args(self) -> List[str]:
        """Return optional explicit Docker DNS args when overriding daemon defaults."""
        dns_server = (self.DOCKER_DNS or "").strip()
        return ["--dns", dns_server] if dns_server else []

    def get_network_ipam_configs(self, network_info: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Normalize docker network IPAM Config to a safe list."""
        if not isinstance(network_info, dict):
            return []

        ipam = network_info.get("IPAM") or {}
        if not isinstance(ipam, dict):
            return []

        configs = ipam.get("Config") or []
        if not isinstance(configs, list):
            return []

        return [item for item in configs if isinstance(item, dict)]

    def inspect_target_network(self) -> Tuple[List[ipaddress.IPv4Network], Dict[str, str]]:
        """读取目标 Docker 网络上的 IPv4 子网与已分配地址。"""
        network_name = self.get_target_docker_network()
        cp = self.run_cmd(["docker", "network", "inspect", network_name])
        if cp.returncode != 0:
            detail = (cp.stderr or cp.stdout).strip() or "unknown error"
            self.log(f"WARN: 无法读取 Docker 网络 {network_name}：{detail}")
            return [], {}

        try:
            payload = json.loads(cp.stdout)
            network_info = payload[0] if payload else {}
        except (json.JSONDecodeError, IndexError, TypeError) as e:
            self.log(f"WARN: 解析 Docker 网络 {network_name} 失败：{e}")
            return [], {}

        subnets: List[ipaddress.IPv4Network] = []
        for item in self.get_network_ipam_configs(network_info):
            subnet = str(item.get("Subnet", "")).strip()
            if not subnet:
                continue
            try:
                subnets.append(ipaddress.ip_network(subnet, strict=False))
            except ValueError:
                self.log(f"WARN: 忽略非法 Docker 子网配置：{subnet}")

        allocated: Dict[str, str] = {}
        for container in (network_info.get("Containers") or {}).values():
            name = str(container.get("Name", "")).strip()
            ipv4 = str(container.get("IPv4Address", "")).split("/", 1)[0].strip()
            if not name or not ipv4:
                continue
            try:
                ipaddress.IPv4Address(ipv4)
            except ValueError:
                continue
            allocated[name] = ipv4

        return subnets, allocated

    def inspect_docker_network(
        self,
        network_name: str,
    ) -> Tuple[Optional[Dict[str, Any]], List[ipaddress.IPv4Network], Dict[str, str]]:
        """Read a Docker network and collect IPv4 subnet/allocation info."""
        cp = self.run_cmd(["docker", "network", "inspect", network_name])
        if cp.returncode != 0:
            return None, [], {}

        try:
            payload = json.loads(cp.stdout)
            network_info = payload[0] if payload else {}
        except (json.JSONDecodeError, IndexError, TypeError) as e:
            self.log(f"WARN: failed to parse docker network {network_name}: {e}")
            return None, [], {}

        subnets: List[ipaddress.IPv4Network] = []
        for item in self.get_network_ipam_configs(network_info):
            subnet = str(item.get("Subnet", "")).strip()
            if not subnet:
                continue
            try:
                subnets.append(ipaddress.ip_network(subnet, strict=False))
            except ValueError:
                self.log(f"WARN: ignore invalid docker subnet config: {subnet}")

        allocated: Dict[str, str] = {}
        for container in (network_info.get("Containers") or {}).values():
            name = str(container.get("Name", "")).strip()
            ipv4 = str(container.get("IPv4Address", "")).split("/", 1)[0].strip()
            if not name or not ipv4:
                continue
            try:
                ipaddress.IPv4Address(ipv4)
            except ValueError:
                continue
            allocated[name] = ipv4

        return network_info, subnets, allocated

    def get_docker_network_diagnostic(
        self,
        network_name: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Collect a concise diagnostic snapshot for a Docker network."""
        target_name = network_name or self.get_target_docker_network()
        network_info, subnets, allocated = self.inspect_docker_network(target_name)
        if network_info is None:
            return None

        options = network_info.get("Options", {}) or {}
        bridge_name = str(options.get("com.docker.network.bridge.name", "")).strip()
        return {
            "name": target_name,
            "subnets": [str(subnet) for subnet in subnets],
            "attached": len(allocated),
            "bridge_name": bridge_name,
        }

    def format_docker_network_diagnostic(
        self,
        diagnostic: Optional[Dict[str, Any]],
        planned_new: int = 0,
    ) -> str:
        """Format Docker network diagnostics for logs."""
        if not diagnostic:
            return ""

        subnet_desc = ", ".join(diagnostic.get("subnets") or []) or "unknown"
        parts = [
            f"network={diagnostic.get('name', 'unknown')}",
            f"subnets={subnet_desc}",
            f"attached_containers={diagnostic.get('attached', 'unknown')}",
        ]
        bridge_name = str(diagnostic.get("bridge_name", "")).strip()
        if bridge_name:
            parts.append(f"bridge={bridge_name}")
        if planned_new > 0:
            attached = diagnostic.get("attached", 0)
            parts.append(f"planned_pool={planned_new}")
            parts.append(f"projected_attached={attached + planned_new}")
        return "; ".join(parts)

    def log_target_network_usage(self, planned_new: int = 0) -> None:
        """Log current Docker network usage and warn on high attachment counts."""
        if not self.DOCKER_NETWORK:
            return

        diagnostic = self.get_docker_network_diagnostic()
        detail = self.format_docker_network_diagnostic(diagnostic, planned_new=planned_new)
        if detail:
            self.log(f"docker network status: {detail}")

        if not diagnostic:
            return

        threshold = self.DOCKER_NETWORK_ATTACHMENT_WARN_THRESHOLD
        if threshold is None:
            return

        projected_attached = int(diagnostic.get("attached", 0)) + max(int(planned_new), 0)
        if projected_attached >= threshold:
            self.log(
                "WARN: projected docker network attachment count is high: "
                f"{projected_attached} >= {threshold}. "
                "Linux bridge may fail with 'exchange full'; consider splitting collectors "
                "across separate Docker networks."
            )

    def find_overlapping_docker_networks(
        self,
        target_subnet: ipaddress.IPv4Network,
        ignore_network: Optional[str] = None,
    ) -> List[Tuple[str, List[ipaddress.IPv4Network]]]:
        """List existing docker networks whose IPv4 subnets overlap target_subnet."""
        overlaps: List[Tuple[str, List[ipaddress.IPv4Network]]] = []
        for network_name, subnets in self.list_docker_network_ipv4_subnets(ignore_network=ignore_network):
            matched = [subnet for subnet in subnets if subnet.overlaps(target_subnet)]
            if matched:
                overlaps.append((network_name, matched))
        return overlaps

    def list_docker_network_ipv4_subnets(
        self,
        ignore_network: Optional[str] = None,
    ) -> List[Tuple[str, List[ipaddress.IPv4Network]]]:
        """List all Docker networks with their IPv4 subnets."""
        cp = self.run_cmd(["docker", "network", "ls", "--format", "{{.Name}}"])
        if cp.returncode != 0:
            return []

        networks: List[Tuple[str, List[ipaddress.IPv4Network]]] = []
        for raw_name in cp.stdout.splitlines():
            network_name = raw_name.strip()
            if not network_name or network_name == ignore_network:
                continue
            _, subnets, _ = self.inspect_docker_network(network_name)
            networks.append((network_name, subnets))
        return networks

    def build_target_network_subnet(self) -> ipaddress.IPv4Network:
        """Build the user-defined bridge subnet from CONTAINER_IP_START."""
        if not self.CONTAINER_IP_START:
            raise RuntimeError("CONTAINER_IP_START is required for fixed-IP network setup")
        try:
            prefix = int(self.DOCKER_NETWORK_SUBNET_PREFIX)
            if prefix < 16 or prefix > 30:
                raise ValueError(f"invalid prefix: {prefix}")
            return ipaddress.ip_network(f"{self.CONTAINER_IP_START}/{prefix}", strict=False)
        except ValueError as e:
            self.log(
                "FATAL: invalid docker network subnet config: "
                f"CONTAINER_IP_START={self.CONTAINER_IP_START}, "
                f"prefix={self.DOCKER_NETWORK_SUBNET_PREFIX} -> {e}"
            )
            sys.exit(2)

    def build_target_network_gateway(self, subnet: ipaddress.IPv4Network) -> str:
        """Return the configured gateway or derive one from the target subnet."""
        if self.DOCKER_NETWORK_GATEWAY:
            try:
                gateway = ipaddress.IPv4Address(self.DOCKER_NETWORK_GATEWAY)
            except ValueError as e:
                self.log(
                    "FATAL: invalid docker network gateway config: "
                    f"{self.DOCKER_NETWORK_GATEWAY} -> {e}"
                )
                sys.exit(2)
            if gateway not in subnet:
                self.log(
                    "FATAL: docker network gateway is outside subnet: "
                    f"gateway={gateway} subnet={subnet}"
                )
                sys.exit(2)
            if gateway == subnet.network_address or gateway == subnet.broadcast_address:
                self.log(
                    "FATAL: docker network gateway cannot be the network/broadcast address: "
                    f"gateway={gateway} subnet={subnet}"
                )
                sys.exit(2)
            return str(gateway)

        if subnet.num_addresses < 4:
            self.log(f"FATAL: docker subnet is too small: {subnet}")
            sys.exit(2)
        gateway = ipaddress.IPv4Address(int(subnet.broadcast_address) - 1)
        if gateway == subnet.network_address:
            gateway = ipaddress.IPv4Address(int(subnet.network_address) + 1)
        return str(gateway)

    def ensure_target_network_ready(self) -> None:
        """Create the user-defined Docker network for fixed-IP containers if needed."""
        if not self.CONTAINER_IP_START:
            return

        network_name = self.get_target_docker_network()
        if network_name == "bridge":
            self.log(
                "FATAL: CONTAINER_IP_START is set but DOCKER_NETWORK is missing. "
                "Docker default bridge does not support explicit --ip."
            )
            sys.exit(2)

        network_info, subnets, _ = self.inspect_docker_network(network_name)
        if network_info is not None:
            if not subnets:
                self.log(f"FATAL: docker network {network_name} has no IPv4 subnet config")
                sys.exit(2)

            start_ip = ipaddress.IPv4Address(self.CONTAINER_IP_START)
            if not any(start_ip in subnet for subnet in subnets):
                subnet_desc = ", ".join(str(subnet) for subnet in subnets)
                self.log(
                    f"FATAL: fixed IP start {self.CONTAINER_IP_START} is outside docker network "
                    f"{network_name} IPv4 subnets: {subnet_desc}"
                )
                sys.exit(2)

            expected_gateway = self.build_target_network_gateway(subnets[0])
            existing_gateways = []
            for item in self.get_network_ipam_configs(network_info):
                gateway = str(item.get("Gateway", "")).strip()
                if gateway:
                    existing_gateways.append(gateway)
            if existing_gateways and expected_gateway not in existing_gateways:
                self.log(
                    f"FATAL: docker network {network_name} gateway mismatch: "
                    f"expected={expected_gateway}, actual={', '.join(existing_gateways)}"
                )
                sys.exit(2)
            return

        subnet = self.build_target_network_subnet()
        gateway = self.build_target_network_gateway(subnet)
        self.log(f"creating docker network: {network_name} subnet={subnet} gateway={gateway}")
        cp = self.run_cmd([
            "docker", "network", "create",
            "--driver", "bridge",
            "--subnet", str(subnet),
            "--gateway", gateway,
            network_name,
        ])
        if cp.returncode != 0:
            detail = (cp.stderr or cp.stdout).strip() or "unknown error"
            overlaps = self.find_overlapping_docker_networks(subnet, ignore_network=network_name)
            if overlaps:
                overlap_desc = ", ".join(
                    f"{name}({';'.join(str(item) for item in subnets)})"
                    for name, subnets in overlaps
                )
                detail = f"{detail}; overlapping networks: {overlap_desc}"
            self.log(f"FATAL: failed to create docker network {network_name}: {detail}")
            sys.exit(2)
        self.log(f"created docker network: {network_name} subnet={subnet}")

    def is_usable_container_ip(
        self,
        candidate: ipaddress.IPv4Address,
        subnets: List[ipaddress.IPv4Network]
    ) -> bool:
        """判断候选 IP 是否落在目标子网内且不是网络/广播地址。"""
        if not subnets:
            return True
        for subnet in subnets:
            if candidate not in subnet:
                continue
            if candidate == subnet.network_address:
                return False
            if subnet.num_addresses > 1 and candidate == subnet.broadcast_address:
                return False
            return True
        return False

    def build_container_specs(self, names: List[str]) -> List[Tuple[int, str, Optional[str]]]:
        """为容器池分配固定 IP，自动跳过已占用或不可用地址。"""
        specs = [(index, name, self.build_container_ip(index)) for index, name in enumerate(names)]
        if not specs or specs[0][2] is None:
            return specs

        try:
            start_ip = ipaddress.IPv4Address(self.CONTAINER_IP_START)
        except ValueError as e:
            self.log(f"FATAL: 非法的容器起始 IP：{self.CONTAINER_IP_START} -> {e}")
            sys.exit(2)

        subnets, allocated = self.inspect_target_network()
        used_ips = {
            ipaddress.IPv4Address(ip)
            for ip in allocated.values()
        }
        if self.DOCKER_NETWORK:
            gateway_ip = ipaddress.IPv4Address(
                self.build_target_network_gateway(self.build_target_network_subnet())
            )
            used_ips.add(gateway_ip)
        assigned: Dict[str, str] = {}
        reserved_ips: List[ipaddress.IPv4Address] = []

        for name in names:
            current_ip = allocated.get(name)
            if not current_ip:
                continue
            current_addr = ipaddress.IPv4Address(current_ip)
            if current_addr < start_ip:
                continue
            if not self.is_usable_container_ip(current_addr, subnets):
                continue
            assigned[name] = current_ip
            reserved_ips.append(current_addr)

        next_ip = start_ip
        if reserved_ips:
            next_ip = ipaddress.IPv4Address(max(int(ip) for ip in reserved_ips) + 1)

        for _, name, _ in specs:
            if name in assigned:
                continue
            while next_ip in used_ips or not self.is_usable_container_ip(next_ip, subnets):
                next_ip += 1
            assigned[name] = str(next_ip)
            used_ips.add(next_ip)
            next_ip += 1

        resolved_specs = [(index, name, assigned[name]) for index, name, _ in specs]
        if resolved_specs and resolved_specs[0][2] != specs[0][2]:
            self.log(
                f"WARN: 固定 IP 自动顺延，起始配置={specs[0][2]}，"
                f"实际首个可用地址={resolved_specs[0][2]}"
            )
        return resolved_specs

    def get_container_ipv4(self, name: str) -> Optional[str]:
        """获取容器当前 IPv4 地址。"""
        target_network = self.get_target_docker_network()
        if target_network != "bridge":
            inspect_expr = f'{{{{with index .NetworkSettings.Networks "{target_network}"}}}}{{{{.IPAddress}}}}{{{{end}}}}'
        else:
            inspect_expr = "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}"
        cp = self.run_cmd(["docker", "inspect", "-f", inspect_expr, name])
        if cp.returncode != 0:
            return None
        values = cp.stdout.strip().split()
        return values[0] if values else None

    def remove_container(self, name: str) -> None:
        """删除单个容器。"""
        cp = self.run_cmd(["docker", "rm", "-f", name])
        if cp.returncode != 0:
            self.log(f"FATAL: 删除容器失败: {name} -> {cp.stderr.strip()}")
            sys.exit(2)
        self.log(f"removed container: {name}")

    def force_remove_task_container(self, name: str) -> bool:
        """Best-effort remove a container whose docker exec timed out.

        This path must not call ``remove_container``: that method treats a
        removal error as fatal and exits the scheduler.  A timed-out exec can
        already have removed the container, so an idempotent, bounded cleanup
        is the appropriate behavior here.
        """
        try:
            cp = subprocess.run(
                ["docker", "rm", "-f", name],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=30,
                check=False,
            )
        except subprocess.TimeoutExpired:
            self.log(f"WARN: 超时容器清理也超时: {name}")
            return False
        except OSError as exc:
            self.log(f"WARN: 超时容器清理失败: {name} -> {exc}")
            return False

        if cp.returncode == 0:
            self.log(f"超时容器已强制清理: {name}")
            return True
        detail = (cp.stderr or cp.stdout or "").strip()
        self.log(f"WARN: 超时容器清理失败: {name} -> {detail or f'rc={cp.returncode}'}")
        return False

    def create_container(
        self,
        name: str,
        host_code_path: str,
        image: str,
        container_ip: Optional[str] = None
    ) -> None:
        """创建容器；按配置决定是否挂载代码目录和 tools 目录。"""
        self.log(f"creating container: {name}")
        cmd = [
            "docker", "run",
            "--init",
            "--dns", "172.17.0.1",  # 使用宿主机 dnsmasq 作为 DNS 缓存
        ]
        if self.MOUNT_CODE_IN_CONTAINERS:
            uid, gid = str(os.getuid()), str(os.getgid())
            tools_path = os.path.join(self.SOURCE_ROOT, 'tools')
            cmd += [
                "--volume", f"{host_code_path}:{self.CONTAINER_CODE_PATH}",
                "--volume", f"{tools_path}:{self.CONTAINER_CODE_PATH}/tools",
                "-e", f"HOST_UID={uid}",
                "-e", f"HOST_GID={gid}",
            ]
        cmd += ["--privileged"]
        for tmpfs_mount in self.CONTAINER_TMPFS_MOUNTS:
            cmd += ["--tmpfs", tmpfs_mount]
        dns_args = self.get_docker_dns_args()
        if dns_args:
            cmd[3:5] = dns_args
        else:
            del cmd[3:5]
        target_network = self.get_target_docker_network()
        if target_network != "bridge":
            cmd += ["--network", target_network]
        if container_ip:
            cmd += ["--ip", container_ip]
        if self.CREATE_WITH_TTY:
            cmd += ["-itd"]
        else:
            cmd += ["-d"]
        cmd += ["--name", name, image, "/bin/bash"]
        cp = self.run_cmd(cmd)
        if cp.returncode != 0:
            detail = (cp.stderr or cp.stdout).strip() or f"rc={cp.returncode}"
            network_detail = self.format_docker_network_diagnostic(
                self.get_docker_network_diagnostic()
            )
            if network_detail:
                detail = f"{detail}; {network_detail}"
            self.log(f"FATAL: 创建容器失败: {name} -> {detail}")
            sys.exit(2)
        if container_ip:
            self.log(f"created container: {name} ip={container_ip}")
        else:
            self.log(f"created container: {name}")

    def start_container(self, name: str) -> None:
        """启动容器"""
        cp = self.run_cmd(["docker", "start", name])
        if cp.returncode != 0:
            detail = (cp.stderr or cp.stdout).strip() or f"rc={cp.returncode}"
            network_detail = self.format_docker_network_diagnostic(
                self.get_docker_network_diagnostic()
            )
            if network_detail:
                detail = f"{detail}; {network_detail}"
            self.log(f"FATAL: 启动容器失败: {name} -> {detail}")
            sys.exit(2)
        self.log(f"started container: {name}")

    def disable_offload_once(self, name: str) -> None:
        """关闭容器的包合并（TSO/GSO/GRO），每次启动后都强制执行"""
        shell = r'''
            ethtool -K eth0 tso off gso off gro off
            exit $?
        '''
        cp = self.run_cmd(["docker", "exec", name, "sh", "-lc", shell])
        if cp.returncode == 0:
            self.log(f"{name}: offload disabled (TSO/GSO/GRO off)")
        else:
            msg = (cp.stderr or cp.stdout).strip()
            self.log(f"WARN: {name}: 关闭包合并失败：{msg if msg else 'unknown error'}")

    def get_target_bridge_interface(self) -> Optional[str]:
        """Return the host bridge interface name for the target Docker network."""
        network_name = self.get_target_docker_network()
        if network_name == "bridge":
            return "docker0"

        network_info, _, _ = self.inspect_docker_network(network_name)
        if network_info is None:
            return None

        network_id = str(network_info.get("Id", "")).strip()
        if len(network_id) < 12:
            return None
        return f"br-{network_id[:12]}"

    def disable_host_interface_offload(self, interface_name: str, *, fatal: bool, label: str) -> bool:
        """Disable TSO/GSO/GRO on a host interface."""
        shell = f'''
            set -e
            if ! command -v ethtool >/dev/null 2>&1; then
                echo "ethtool not found" >&2
                exit 1
            fi
            if ! ip link show "{interface_name}" >/dev/null 2>&1; then
                echo "interface not found: {interface_name}" >&2
                exit 1
            fi
            ethtool -K "{interface_name}" tso off gso off gro off
        '''
        cp = self.run_cmd(["sh", "-lc", shell])
        if cp.returncode != 0:
            detail = (cp.stderr or cp.stdout).strip() or "unknown error"
            if fatal:
                self.log(f"FATAL: failed to disable {label} offload: {detail}")
                sys.exit(2)
            self.log(f"WARN: failed to disable {label} offload: {detail}")
            return False
        self.log(f"{label}: offload disabled (TSO/GSO/GRO off)")
        return True

    def disable_target_bridge_offload(self) -> None:
        """Disable offload on the host bridge backing the current Docker network."""
        network_name = self.get_target_docker_network()
        if network_name == "bridge":
            self.log("skip docker0 offload disable; managed by systemd service")
            return

        interface_name = self.get_target_bridge_interface()
        if not interface_name:
            self.log(f"FATAL: failed to resolve bridge interface for docker network {network_name}")
            sys.exit(2)
        self.disable_host_interface_offload(
            interface_name,
            fatal=True,
            label=f"{network_name}/{interface_name}",
        )

    def find_host_interface_by_ifindex(self, ifindex: int) -> Optional[str]:
        """Resolve a host interface name from ifindex via /sys/class/net."""
        if ifindex <= 0:
            return None

        net_root = Path("/sys/class/net")
        if not net_root.is_dir():
            return None

        for entry in net_root.iterdir():
            try:
                value = int((entry / "ifindex").read_text(encoding="utf-8").strip())
            except (OSError, ValueError):
                continue
            if value == ifindex:
                return entry.name
        return None

    def disable_host_veth_offload_once(self, name: str) -> None:
        """Disable offload on the host-side veth peer of a container eth0."""
        cp = self.run_cmd(["docker", "exec", name, "cat", "/sys/class/net/eth0/iflink"])
        if cp.returncode != 0:
            detail = (cp.stderr or cp.stdout).strip() or "unknown error"
            self.log(f"WARN: {name}: failed to read eth0 iflink: {detail}")
            return

        try:
            ifindex = int(cp.stdout.strip())
        except ValueError:
            self.log(f"WARN: {name}: invalid eth0 iflink: {cp.stdout.strip()!r}")
            return

        interface_name = self.find_host_interface_by_ifindex(ifindex)
        if not interface_name:
            self.log(f"WARN: {name}: host veth peer not found for ifindex={ifindex}")
            return

        self.disable_host_interface_offload(
            interface_name,
            fatal=False,
            label=f"{name}/{interface_name}",
        )

    def list_runtime_container_names(self) -> List[str]:
        """List all Docker containers that belong to the current numeric namespace."""
        prefix = str(self.CONTAINER_PREFIX or "")
        if not prefix:
            return []

        cp = self.run_cmd(["docker", "ps", "-a", "--format", "{{.Names}}"], timeout=60)
        if cp.returncode != 0:
            detail = (cp.stderr or cp.stdout or "").strip()
            self.log(f"WARN: 列出现有容器失败，改用当前容器池名称清理: {detail}")
            return []

        pattern = re.compile(rf"^{re.escape(prefix)}\d+$")
        names = [
            line.strip()
            for line in (cp.stdout or "").splitlines()
            if pattern.fullmatch(line.strip())
        ]

        def sort_key(name: str) -> Tuple[int, str]:
            suffix = name[len(prefix):]
            return (int(suffix), name) if suffix.isdigit() else (10**12, name)

        return sorted(names, key=sort_key)

    def remove_containers(self) -> None:
        """删除当前运行命名空间下的数字后缀容器，包含旧动态池残留。"""
        removed = 0
        names = set(self.build_container_names())
        names.update(self.list_runtime_container_names())
        for name in sorted(names):
            if self.container_exists(name) is None:
                continue
            self.remove_container(name)
            removed += 1
        if removed:
            self.log(f"removed {removed} containers for current runtime namespace")

    def build_container_names(self) -> List[str]:
        """构建容器名列表"""
        return [f"{self.CONTAINER_PREFIX}{i}" for i in range(self.get_container_count())]

    def get_container_count(self) -> int:
        """Return the resolved container count, or the configured limit."""
        resolved = getattr(self, "_resolved_container_count", None)
        if resolved is not None:
            return max(int(resolved), 1)
        return self.get_container_count_limit()

    def get_container_count_limit(self) -> int:
        """Return CONTAINER_COUNT, defaulting to 200 when it is not configured."""
        configured = getattr(self, "CONTAINER_COUNT", None)
        if configured is None:
            return 200
        return max(int(configured), 1)

    def resolve_container_count(self, task_count: int) -> int:
        """Return min(CONTAINER_COUNT, task count) as the container pool size."""
        return min(max(int(task_count), 0), self.get_container_count_limit())

    def compute_auto_container_count(self, jobs: List[Dict[str, str]]) -> Optional[Tuple[int, str]]:
        """开启冷却时按网站数估算容器数：每个出口对每个网站每个冷却周期最多启动一个任务，
        每个任务占用一个容器约 TASK_DURATION_ESTIMATE_SECONDS 秒。返回 (容器数, 说明)。"""
        if not self.cooldown_enabled():
            return None
        nodes = self.get_output_node_count()
        sites = len({task_site_key(task) for task in jobs})
        estimate = float(self.TASK_DURATION_ESTIMATE_SECONDS)
        per_node = max(math.ceil(sites * estimate / float(self.SITE_COOLDOWN_SECONDS)), 1)
        detail = (f"出口节点={nodes} × ⌈网站数={sites} × 预估耗时={estimate:g}s ÷ "
                  f"冷却={float(self.SITE_COOLDOWN_SECONDS):g}s⌉={per_node}")
        count = nodes * per_node
        limit = int(self.AUTO_CONTAINER_COUNT_MAX)
        if count > limit:
            detail += f" = {count}，超过自动上限 {limit}"
            count = limit
        return count, detail

    def configure_container_count_for_jobs(self, jobs: List[Dict[str, str]]) -> int:
        """Resolve and retain the actual pool size after the first task batch is known."""
        auto = self.compute_auto_container_count(jobs)
        configured = getattr(self, "CONTAINER_COUNT", None)
        if auto is None:
            count = self.resolve_container_count(len(jobs))
            reason = f"上限={self.get_container_count_limit()}"
        else:
            auto_count, detail = auto
            count = min(auto_count, len(jobs))
            reason = f"自动={auto_count}（{detail}）"
            if configured is not None:
                count = min(count, self.get_container_count_limit())
                reason += f"，配置上限={self.get_container_count_limit()}"
        self._resolved_container_count = count
        self.log(f"容器数={count}（任务数={len(jobs)}，{reason}）")
        return count

    def get_default_action_source(self) -> Path:
        """Return the fallback action.py path."""
        return Path(self.SOURCE_ROOT) / "traffic_capture_single_csv" / "action.py"

    def ensure_host_code_path_ready(self, ensure_action: bool = True) -> Path:
        """Ensure HOST_CODE_PATH exists and optionally backfill action.py."""
        host_code = Path(self.HOST_CODE_PATH)
        if host_code.exists() and not host_code.is_dir():
            raise NotADirectoryError(f"HOST_CODE_PATH exists but is not a directory: {host_code}")

        if not host_code.exists():
            host_code.mkdir(parents=True, exist_ok=True)
            self.log(f"created HOST_CODE_PATH: {host_code}")

        if ensure_action:
            action_src = self.get_default_action_source()
            if not action_src.exists() or not action_src.is_file():
                raise FileNotFoundError(f"default action.py not found: {action_src}")

            action_dst = host_code / "action.py"
            if action_dst.exists() and not action_dst.is_file():
                raise IsADirectoryError(f"target action.py exists but is not a file: {action_dst}")
            should_copy = not action_dst.exists() or self.SYNC_DEFAULT_ACTION
            same_path = action_src.resolve() == action_dst.resolve()
            if should_copy and not same_path:
                shutil.copy2(action_src, action_dst)
                self.chown_recursive(str(action_dst))
                self.log(f"synchronized default action.py to: {action_dst}")

        return host_code

    def prepare_pool_once(self) -> List[str]:
        """准备容器池，返回容器名列表"""
        self.ensure_docker_available()

        host_code = None
        if self.MOUNT_CODE_IN_CONTAINERS:
            host_code = self.ensure_host_code_path_ready()
            if not host_code.exists():
                self.log(f"WARN: 宿主机代码目录不存在：{host_code}，仍会尝试挂载。")
            if not host_code.is_absolute():
                self.log(f"WARN: 建议使用绝对路径挂载，当前={host_code}")

        names = self.build_container_names()
        self.ensure_target_network_ready()
        if self.DISABLE_OFFLOAD_DURING_POOL_PREPARE:
            self.disable_target_bridge_offload()
        self.log_target_network_usage(planned_new=len(names))
        self.log("checking and creating containers...")
        self.log(f"容器池规模={len(names)}: {names[0]} … {names[-1]}")
        container_specs = self.build_container_specs(names)
        if container_specs and container_specs[0][2] is not None:
            self.log(f"固定 IP 范围={container_specs[0][2]} -> {container_specs[-1][2]}")

        created: List[str] = []
        created_lock = threading.Lock()

        def check_and_create(spec: Tuple[int, str, Optional[str]]) -> None:
            _, name, expected_ip = spec
            exists = self.container_exists(name)
            if exists is None:
                self.create_container(
                    name,
                    str(host_code) if host_code is not None else "",
                    self.DOCKER_IMAGE,
                    container_ip=expected_ip,
                )
                with created_lock:
                    created.append(name)
                return
            if expected_ip:
                current_ip = self.get_container_ipv4(name)
                if current_ip != expected_ip:
                    self.log(
                        f"WARN: {name} 当前 IP={current_ip or 'unknown'}，"
                        f"期望 IP={expected_ip}，将重建容器"
                    )
                    self.remove_container(name)
                    self.create_container(
                        name,
                        str(host_code) if host_code is not None else "",
                        self.DOCKER_IMAGE,
                        container_ip=expected_ip,
                    )
                    with created_lock:
                        created.append(name)

        # Pass 1：创建不存在的容器。默认 bridge 不支持 --ip，按序号逐个创建，
        # 让 Docker 依次分配地址，容器序号与 IP 一一对应；自建网络已用 --ip 固定，可并发创建。
        if self.get_target_docker_network() == "bridge" and self.SEQUENTIAL_CREATE_ON_DEFAULT_BRIDGE:
            for spec in container_specs:
                check_and_create(spec)
        else:
            with ThreadPoolExecutor(max_workers=min(len(names), 20)) as pool:
                pool.map(check_and_create, container_specs)

        # Pass 2：启动未运行的容器
        for n in names:
            if not self.container_running(n):
                self.start_container(n)

        time.sleep(5)
        self.verify_container_ip_order(names)

        # Pass 3：按配置对容器内 eth0 和宿主机 veth peer 关闭 offload
        if self.DISABLE_OFFLOAD_DURING_POOL_PREPARE:
            for n in names:
                self.disable_offload_once(n)
                self.disable_host_veth_offload_once(n)

        self._browser_label = self.detect_browser_label(names[0])
        return names

    def verify_container_ip_order(self, names: List[str]) -> None:
        """检查容器序号与 IP 是否一一对应（第 i 个容器 IP = 第 0 个容器 IP + i），只记录日志。"""
        ips = [self.get_container_ipv4(name) for name in names]
        if not names or not all(ips):
            missing = [name for name, ip in zip(names, ips) if not ip]
            self.log(f"WARN: 无法读取容器 IP，跳过序号与 IP 对应检查: {missing[:10]}")
            return
        base_ip = ipaddress.IPv4Address(ips[0])
        mismatched = [
            f"{name}={ip}(期望 {base_ip + index})"
            for index, (name, ip) in enumerate(zip(names, ips))
            if ipaddress.IPv4Address(ip) != base_ip + index
        ]
        if not mismatched:
            self.log(f"容器序号与 IP 一一对应: {names[0]}={ips[0]} … {names[-1]}={ips[-1]}")
            return
        preview = ", ".join(mismatched[:10]) + (f" ... (+{len(mismatched) - 10})" if len(mismatched) > 10 else "")
        self.log(f"WARN: {len(mismatched)} 个容器的 IP 与序号不对应（可能有其他容器同时创建或地址池有空洞）: {preview}")

    def prepare_existing_container_pool(self) -> List[str]:
        """Reuse the existing running container pool without creating or recreating it."""
        self.ensure_docker_available()
        if self.MOUNT_CODE_IN_CONTAINERS:
            self.ensure_host_code_path_ready()

        names = self.build_container_names()
        cp = self.run_cmd(["docker", "ps", "--format", "{{.Names}}"], timeout=60)
        if cp.returncode != 0:
            detail = (cp.stderr or cp.stdout).strip() or f"rc={cp.returncode}"
            raise RuntimeError(f"无法列出现有容器: {detail}")

        running = {line.strip() for line in (cp.stdout or "").splitlines() if line.strip()}
        missing = [name for name in names if name not in running]
        if missing:
            preview = ", ".join(missing[:10])
            suffix = "" if len(missing) <= 10 else f" ... (+{len(missing) - 10})"
            raise RuntimeError(
                "CLEAN_AND_RECREATE_CONTAINERS=False，但所需容器未运行: "
                f"required={len(names)}, unavailable={len(missing)}, "
                f"names={preview}{suffix}"
            )

        self._browser_label = self.detect_browser_label(names[0])
        self.log(f"复用现有容器池：{len(names)} 个")
        return names

    # ============== 文件操作 ==============
    def remove_host_code_subdirs_via_container(self, names: List[str]) -> bool:
        """Delete temporary HOST_CODE_PATH subdirs as root without traversing their files twice."""
        if not names:
            return True

        container_root = self.CONTAINER_CODE_PATH.rstrip("/") or "/"
        targets = [posixpath.join(container_root, name) for name in names]
        errors: List[str] = []
        for container in self.build_container_names():
            if not self.container_running(container):
                continue
            cp = self.run_cmd(
                ["docker", "exec", "-u", "0:0", container, "rm", "-rf", "--", *targets],
                timeout=self.HOST_CODE_CLEANUP_TIMEOUT,
            )
            if cp.returncode == 0:
                return True
            detail = (cp.stderr or cp.stdout).strip() or f"rc={cp.returncode}"
            errors.append(f"{container}: {detail}")

        detail = errors[0] if errors else "no running container available"
        self.log(f"WARN: HOST_CODE_PATH container cleanup failed: {detail}")
        return False

    def get_host_code_cleanup_preserved_subdirs(self) -> set[str]:
        """Return HOST_CODE_PATH subdirectories that runtime cleanup must preserve."""
        return {"tools"}

    def clear_host_code_subdirs(self) -> None:
        """清理 HOST_CODE_PATH 下的临时子目录，保留运行所需目录。"""
        base_path = self.ensure_host_code_path_ready()
        if not base_path.exists() or not base_path.is_dir():
            self.log(f"WARN: HOST_CODE_PATH 不存在或不是目录：{base_path}")
            return

        preserved = self.get_host_code_cleanup_preserved_subdirs()
        entries = [
            entry for entry in base_path.iterdir()
            if entry.is_dir() and not entry.is_symlink() and entry.name not in preserved
        ]
        if not entries:
            return

        names = [entry.name for entry in entries]
        self.log(f"HOST_CODE_PATH 清理开始：{len(names)} 个子目录")
        if self.MOUNT_CODE_IN_CONTAINERS and self.remove_host_code_subdirs_via_container(names):
            self.log(f"HOST_CODE_PATH 清理完成：{len(names)} 个子目录")
            return

        for entry in entries:
            if entry.is_dir() and entry.name not in preserved:
                try:
                    shutil.rmtree(entry)
                    self.log(f"删除子目录: {entry}")
                except Exception as e:
                    self.log(f"WARN: 删除子目录失败: {entry} -> {e}")
        self.log(f"HOST_CODE_PATH 清理完成：{len(names)} 个子目录")


    def chown_path(self, path: str, uid: int = None, gid: int = None) -> None:
        """Set one path owner when the current process is allowed to do so."""
        uid = self.DEFAULT_UID if uid is None else uid
        gid = self.DEFAULT_GID if gid is None else gid
        try:
            os.chown(path, uid, gid, follow_symlinks=False)
        except Exception:
            pass

    def chown_recursive(self, path: str, uid: int = None, gid: int = None) -> None:
        """递归设置文件/目录的所有者"""
        uid = self.DEFAULT_UID if uid is None else uid
        gid = self.DEFAULT_GID if gid is None else gid
        self.chown_path(path, uid, gid)
        if os.path.isdir(path):
            for root, dirs, files in os.walk(path, followlinks=False):
                for name in dirs:
                    p = os.path.join(root, name)
                    self.chown_path(p, uid, gid)
                for name in files:
                    p = os.path.join(root, name)
                    self.chown_path(p, uid, gid)

    @staticmethod
    def _chmod_no_follow(path: str, mode: int) -> None:
        if os.path.islink(path):
            return
        try:
            os.chmod(path, mode, follow_symlinks=False)
        except (NotImplementedError, TypeError):
            os.chmod(path, mode)

    def _success_output_dir_chain(self, root: str, leaf_dir: str) -> List[str]:
        root_abs = os.path.abspath(root)
        leaf_abs = os.path.abspath(leaf_dir)
        if leaf_abs != root_abs and not leaf_abs.startswith(root_abs + os.sep):
            return [leaf_abs]

        dirs = []
        current = leaf_abs
        while True:
            dirs.append(current)
            if current == root_abs:
                break
            parent = os.path.dirname(current)
            if parent == current:
                break
            current = parent
        return list(reversed(dirs))

    def normalize_success_output_dirs(self, root: str, leaf_dir: str) -> None:
        """Normalize only directories touched by the current result move."""
        if not self.NORMALIZE_SUCCESS_OUTPUT_MODES:
            return

        for path in self._success_output_dir_chain(root, leaf_dir):
            if not os.path.isdir(path) or os.path.islink(path):
                continue
            self.chown_path(path)
            self._chmod_no_follow(path, self.SUCCESS_OUTPUT_DIR_MODE)

    def normalize_success_output_path(self, path: str, raise_on_error: bool = True) -> None:
        """Normalize only the file or directory produced by the current move."""
        if not self.NORMALIZE_SUCCESS_OUTPUT_MODES or not path or not os.path.exists(path):
            return

        errors: List[str] = []

        def chmod_one(target: str, mode: int) -> None:
            try:
                self._chmod_no_follow(target, mode)
            except OSError as e:
                errors.append(f"{target}: {e}")

        if os.path.isdir(path) and not os.path.islink(path):
            for current_root, dirs, files in os.walk(path, topdown=False, followlinks=False):
                for name in files:
                    chmod_one(os.path.join(current_root, name), self.SUCCESS_OUTPUT_FILE_MODE)
                for name in dirs:
                    chmod_one(os.path.join(current_root, name), self.SUCCESS_OUTPUT_DIR_MODE)
                chmod_one(current_root, self.SUCCESS_OUTPUT_DIR_MODE)
        else:
            chmod_one(path, self.SUCCESS_OUTPUT_FILE_MODE)

        if errors:
            detail = "; ".join(errors[:3])
            if len(errors) > 3:
                detail += f"; ... {len(errors) - 3} more"
            message = f"failed to normalize success output path permissions: {detail}"
            if raise_on_error:
                raise PermissionError(message)
            self.log(f"WARN: {message}")

    def prepare_success_output_tree(self, dst: str) -> None:
        """Prepare one domain result directory before moving task outputs into it."""
        os.makedirs(dst, exist_ok=True)
        self.chown_path(dst)
        self.normalize_success_output_dirs(dst, dst)

    def ensure_base_dst_writable(self) -> None:
        """Fail fast when BASE_DST cannot accept result files."""
        if not self.VERIFY_BASE_DST_WRITABLE_ON_START:
            return

        base_dst = str(self.BASE_DST or "").strip()
        if not base_dst:
            self.log("FATAL: BASE_DST is empty; cannot save capture results.")
            sys.exit(2)

        try:
            os.makedirs(base_dst, exist_ok=True)
            self.chown_path(base_dst)
        except OSError as e:
            self.log(f"FATAL: BASE_DST is not writable or cannot be created: {base_dst} -> {e}")
            sys.exit(2)

        probe_path = os.path.join(base_dst, f".write_test_{os.getpid()}_{threading.get_ident()}")
        try:
            with open(probe_path, "w", encoding="utf-8") as probe:
                probe.write("ok\n")
            os.unlink(probe_path)
        except OSError as e:
            try:
                if os.path.exists(probe_path):
                    os.unlink(probe_path)
            except OSError:
                pass
            self.log(f"FATAL: BASE_DST is not writable: {base_dst} -> {e}")
            sys.exit(2)

        try:
            self._chmod_no_follow(base_dst, self.SUCCESS_OUTPUT_DIR_MODE)
        except OSError as e:
            self.log(f"WARN: cannot chmod BASE_DST to {oct(self.SUCCESS_OUTPUT_DIR_MODE)}: {base_dst} -> {e}")

    def build_task_csv_copy_target(
        self,
        source_path: str,
    ) -> str:
        """Resolve the task CSV destination while keeping legacy layout by default."""
        filename = os.path.basename(source_path)
        if not self.TASK_CSV_DATA_ROOT_LAYOUT:
            return os.path.join(os.path.abspath(str(self.BASE_DST)), filename)

        data_root = os.path.abspath(self.get_result_domain_base_dir())
        return os.path.join(data_root, filename)

    def copy_task_csv_to_base_dst(self) -> Optional[str]:
        """Copy CSV_PATH to its configured result location without overwriting it."""
        csv_path = str(getattr(self, "CSV_PATH", "") or "").strip()
        if not csv_path:
            return None

        source_path = os.path.abspath(csv_path)
        if not os.path.isfile(source_path):
            raise FileNotFoundError(f"task CSV does not exist: {source_path}")

        base_dst = os.path.abspath(str(self.BASE_DST))
        target_path = self.build_task_csv_copy_target(source_path)
        target_dir = os.path.dirname(target_path)
        os.makedirs(target_dir, exist_ok=True)
        self.normalize_success_output_dirs(base_dst, target_dir)
        if os.path.exists(target_path):
            self.log(f"任务 CSV 已存在，跳过复制: {target_path}")
            self.dedupe_task_csv_copy(target_path)
            return target_path

        temp_fd, temp_path = tempfile.mkstemp(
            dir=target_dir,
            prefix=f".{os.path.basename(source_path)}.",
            suffix=".tmp",
        )
        os.close(temp_fd)
        try:
            shutil.copy2(source_path, temp_path)
            try:
                os.link(temp_path, target_path)
            except FileExistsError:
                self.log(f"任务 CSV 已存在，跳过复制: {target_path}")
                return target_path
            except OSError:
                target_created = False
                try:
                    with open(temp_path, "rb") as source, open(target_path, "xb") as target:
                        target_created = True
                        shutil.copyfileobj(source, target)
                        target.flush()
                        os.fsync(target.fileno())
                    shutil.copystat(temp_path, target_path)
                except FileExistsError:
                    self.log(f"任务 CSV 已存在，跳过复制: {target_path}")
                    return target_path
                except Exception:
                    if target_created:
                        try:
                            os.unlink(target_path)
                        except FileNotFoundError:
                            pass
                    raise

            self.chown_path(target_path)
            self.normalize_success_output_path(target_path)
            self.log(f"已复制任务 CSV: {source_path} -> {target_path}")
            self.dedupe_task_csv_copy(target_path)
            return target_path
        finally:
            try:
                os.unlink(temp_path)
            except FileNotFoundError:
                pass

    def dedupe_task_csv_copy(self, target_path: str) -> None:
        """把已复制的任务 CSV 留档按 (id, url, domain) 去重，保留首次出现的顺序。"""
        if not self.DEDUPE_TASK_CSV_COPY or getattr(self, "BATCH_BY_DOMAIN", False):
            return
        path = os.path.abspath(str(target_path or ""))
        if not path or not os.path.isfile(path):
            return

        with open(path, "rb") as probe:
            encoding = "utf-8-sig" if probe.read(3) == b"\xef\xbb\xbf" else "utf-8"
        try:
            with open(path, "r", encoding=encoding, newline="") as source:
                reader = csv.DictReader(source)
                fieldnames = list(reader.fieldnames or [])
                if not {"id", "url", "domain"}.issubset(fieldnames):
                    return
                rows = list(reader)
        except (OSError, UnicodeDecodeError) as exc:
            self.log(f"WARNING: 任务 CSV 副本去重读取失败，保留原样: {path} ({exc})")
            return

        seen = set()
        kept: List[Dict[str, str]] = []
        for row in rows:
            key = tuple((row.get(name) or "").strip() for name in ("id", "url", "domain"))
            if key in seen:
                continue
            seen.add(key)
            kept.append(row)
        if len(kept) == len(rows):
            return

        try:
            original_stat = os.stat(path)
            temp_fd, temp_path = tempfile.mkstemp(
                dir=os.path.dirname(path),
                prefix=f".{os.path.basename(path)}.",
                suffix=".tmp",
            )
            try:
                with os.fdopen(temp_fd, "w", encoding=encoding, newline="") as target:
                    writer = csv.DictWriter(target, fieldnames=fieldnames)
                    writer.writeheader()
                    for row in kept:
                        writer.writerow({name: row.get(name, "") for name in fieldnames})
                self.chown_path(temp_path)
                os.chmod(temp_path, stat.S_IMODE(original_stat.st_mode))
                os.replace(temp_path, path)
            finally:
                try:
                    os.unlink(temp_path)
                except FileNotFoundError:
                    pass
        except OSError as exc:
            self.log(f"WARNING: 任务 CSV 副本去重失败，保留原样: {path} ({exc})")
            return

        self.log(
            f"任务 CSV 副本已去重: {path} 数据行 {len(rows)} -> {len(kept)}"
            f"（去掉 {len(rows) - len(kept)} 行重复）"
        )

    @staticmethod
    def _artifact_stems(directory: Path, suffix: str) -> set:
        """Return artifact filename stems after removing one known suffix."""
        if not directory.is_dir():
            return set()
        return {
            entry.name[:-len(suffix)]
            for entry in directory.iterdir()
            if entry.is_file() and entry.name.endswith(suffix)
        }

    def verify_task_completeness(self, csv_path: Optional[str] = None) -> Optional[Dict[str, Any]]:
        """Compare the copied task CSV with complete five-artifact result groups."""
        manifest_path = str(csv_path or self._copied_task_csv_path or "").strip()
        if not manifest_path:
            self.log("未配置任务 CSV，跳过任务完整度校验")
            return None
        if not os.path.isfile(manifest_path):
            raise FileNotFoundError(f"copied task CSV does not exist: {manifest_path}")

        _, rows = self._read_csv_records(Path(manifest_path))
        expected_counts: Counter = Counter()
        for row in rows:
            normalized = {
                str(key).strip().lower(): (value or "").strip()
                for key, value in row.items()
                if isinstance(key, str)
            }
            task_id = normalized.get("id", "")
            domain = normalized.get("domain", "")
            if not task_id or not domain:
                continue
            expected_counts[(task_id, domain)] += 1

        base_dst = Path(self.get_result_domain_base_dir()).resolve()
        actual_counts: Counter = Counter()
        required_artifacts = {
            "pcap": ".pcap",
            "ssl_key": "_ssl_key.log",
            "content": ".txt",
            "html": ".html",
            "screenshot": ".png",
        }
        artifact_counts = {
            artifact_name: Counter()
            for artifact_name in required_artifacts
        }

        for domain in sorted({domain for _, domain in expected_counts}):
            domain_root = base_dst / domain
            stem_sets = {
                artifact_name: self._artifact_stems(domain_root / artifact_name, suffix)
                for artifact_name, suffix in required_artifacts.items()
            }
            for artifact_name, stems in stem_sets.items():
                for stem in stems:
                    task_id, separator, _ = stem.partition("_")
                    if separator and task_id:
                        artifact_counts[artifact_name][(task_id, domain)] += 1

            complete_stems = set.intersection(*stem_sets.values()) if stem_sets else set()
            for stem in complete_stems:
                task_id, separator, _ = stem.partition("_")
                if separator and task_id:
                    actual_counts[(task_id, domain)] += 1

        matched_tasks = sum(
            min(expected_count, actual_counts.get(key, 0))
            for key, expected_count in expected_counts.items()
        )
        missing_items = []
        extra_items = []
        for key in sorted(set(expected_counts) | set(actual_counts)):
            task_id, domain = key
            expected_count = expected_counts.get(key, 0)
            actual_count = actual_counts.get(key, 0)
            if actual_count < expected_count:
                missing_items.append(
                    {
                        "id": task_id,
                        "domain": domain,
                        "expected": expected_count,
                        "complete": actual_count,
                        "missing": expected_count - actual_count,
                        "artifact_counts": {
                            name: counts.get(key, 0)
                            for name, counts in artifact_counts.items()
                        },
                    }
                )
            elif actual_count > expected_count:
                extra_items.append(
                    {
                        "id": task_id,
                        "domain": domain,
                        "expected": expected_count,
                        "complete": actual_count,
                        "extra": actual_count - expected_count,
                        "artifact_counts": {
                            name: counts.get(key, 0)
                            for name, counts in artifact_counts.items()
                        },
                    }
                )

        expected_tasks = sum(expected_counts.values())
        complete_groups = sum(actual_counts.values())
        missing_tasks = max(expected_tasks - matched_tasks, 0)
        extra_groups = sum(item["extra"] for item in extra_items)
        completeness_percent = (
            round(matched_tasks * 100.0 / expected_tasks, 4)
            if expected_tasks
            else 100.0
        )
        report = {
            "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "csv_path": str(Path(manifest_path).resolve()),
            "base_dst": str(base_dst),
            "required_artifacts": list(required_artifacts),
            "artifact_file_counts": {
                name: sum(counts.values())
                for name, counts in artifact_counts.items()
            },
            "expected_tasks": expected_tasks,
            "complete_artifact_groups": complete_groups,
            "matched_tasks": matched_tasks,
            "missing_tasks": missing_tasks,
            "extra_complete_groups": extra_groups,
            "completeness_percent": completeness_percent,
            "missing": missing_items,
            "extra": extra_items,
        }

        self.log(
            "任务完整度校验: "
            f"expected={expected_tasks}, matched={matched_tasks}, "
            f"missing={missing_tasks}, extra={extra_groups}, "
            f"completeness={completeness_percent:.4f}%"
        )
        return report

    def chown_container_result_paths(self, container: str, paths: List[str]) -> None:
        """Let the host user move files created by root inside the container."""
        targets: List[str] = []
        seen = set()
        container_prefix = f"{self.CONTAINER_CODE_PATH.rstrip('/')}/"

        for raw_path in paths:
            path = str(raw_path or "").strip()
            if not path.startswith(container_prefix):
                continue
            parent = posixpath.dirname(path)
            for target in (parent, path):
                if target and target not in seen:
                    targets.append(target)
                    seen.add(target)

        if not targets:
            return

        owner = f"{self.DEFAULT_UID}:{self.DEFAULT_GID}"
        cp = self.run_cmd(["docker", "exec", container, "chown", owner, *targets], timeout=60)
        if cp.returncode != 0:
            detail = (cp.stderr or cp.stdout).strip() or f"rc={cp.returncode}"
            raise PermissionError(
                f"failed to chown container result paths for host move: "
                f"container={container} owner={owner} detail={detail}"
            )

    def move_and_chown(self, src: str, dst_dir: str, result_root: Optional[str] = None) -> str:
        """移动文件并设置所有者"""
        os.makedirs(dst_dir, exist_ok=True)
        self.chown_path(dst_dir)
        self.normalize_success_output_dirs(result_root or dst_dir, dst_dir)
        target_path = os.path.join(dst_dir, os.path.basename(src))
        if os.path.exists(target_path):
            raise FileExistsError(f"result target already exists: {target_path}")
        new_path = shutil.move(src, target_path)
        self.chown_recursive(new_path)
        self.normalize_success_output_path(new_path)
        return new_path

    @staticmethod
    def preflight_result_moves(move_plan: List[Tuple[str, str]]) -> None:
        """Validate all required sources and targets before moving any result."""
        targets = set()
        for src_path, dst_dir in move_plan:
            if not src_path or not os.path.isfile(src_path):
                raise FileNotFoundError(f"result source missing: {src_path or '<empty>'}")

            target_path = os.path.join(dst_dir, os.path.basename(src_path))
            if target_path in targets:
                raise RuntimeError(f"duplicate result target in move plan: {target_path}")
            targets.add(target_path)
            if os.path.exists(target_path):
                raise FileExistsError(f"result target already exists: {target_path}")

    # ============== CSV 操作 ==============
    @staticmethod
    def _get_csv_field_index(header_fields: List[str], field_name: str) -> Optional[int]:
        target = field_name.strip().lower()
        for index, header in enumerate(header_fields):
            if str(header).strip().lower() == target:
                return index
        return None

    def _repair_csv_row_values(self, header_fields: List[str], row_values: List[str]) -> List[str]:
        """Repair common unquoted commas inside the URL field.

        Some input files contain rows like:
        id,https://example/wiki/3,3-title,example.com
        for a 3-column id,url,domain CSV. The stdlib csv reader must split this
        into four values because the URL field is not quoted. Treat surplus
        values as part of the URL and keep the last logical fields aligned.
        """
        header_count = len(header_fields)
        values = ["" if value is None else str(value) for value in row_values]
        if len(values) <= header_count:
            return values + [""] * max(header_count - len(values), 0)

        url_index = self._get_csv_field_index(header_fields, "url")
        if url_index is None:
            return values[:header_count - 1] + [",".join(values[header_count - 1:])]

        extra_count = len(values) - header_count
        repaired: List[str] = []
        source_index = 0
        for header_index in range(header_count):
            if header_index == url_index:
                url_end = source_index + extra_count + 1
                repaired.append(",".join(values[source_index:url_end]))
                source_index = url_end
                continue
            repaired.append(values[source_index] if source_index < len(values) else "")
            source_index += 1
        return repaired

    def _csv_row_to_dict(self, header_fields: List[str], row_values: List[str]) -> Dict[str, str]:
        repaired_values = self._repair_csv_row_values(header_fields, row_values)
        return {
            header_fields[index]: (repaired_values[index] if index < len(repaired_values) else "")
            for index in range(len(header_fields))
        }

    def _read_csv_records(self, p: Path) -> Tuple[List[str], List[Dict[str, str]]]:
        with p.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            try:
                raw_header = next(reader)
            except StopIteration:
                return [], []

            header_fields = [str(h).strip() for h in raw_header]
            rows = [
                self._csv_row_to_dict(header_fields, row)
                for row in reader
                if row
            ]
        return header_fields, rows

    def read_jobs_from_csv(self, csv_path: str) -> Tuple[List[Dict[str, str]], List[str]]:
        """从 CSV 读取任务"""
        p = Path(csv_path)
        if not p.exists():
            return [], ["id", "url", "domain"]

        header_fields, rows = self._read_csv_records(p)
        if not header_fields:
            return [], ["id", "url", "domain"]

        def get_case_insensitive(row: Dict[str, str], key: str) -> str:
            for k, v in row.items():
                if isinstance(k, str) and k.lower() == key:
                    return (v or "").strip()
            return ""

        jobs: List[Dict[str, str]] = []
        for r in rows:
            rid = get_case_insensitive(r, "id")
            url = get_case_insensitive(r, "url")
            dom = get_case_insensitive(r, "domain")
            if not url:
                continue
            jobs.append({"row_id": rid, "url": url, "domain": dom})

        return jobs, header_fields

    def _legacy_remove_from_csv_unused(self, csv_path: str, row_id: str) -> None:
        """从 CSV 中删除指定记录（原子操作，一次只删除一条）"""
        target_id = str(row_id).strip()
        if not target_id:
            return

        with self._csv_lock:
            p = Path(csv_path)
            if not p.exists():
                return
            original_stat = p.stat()

            header_fields, rows = self._read_csv_records(p)
            if not header_fields:
                return

            def get_id(row: Dict[str, str]) -> str:
                for k, v in row.items():
                    if isinstance(k, str) and k.lower() == "id":
                        return (v or "").strip()
                return ""

            # 只删除第一条匹配的记录
            remaining_rows = []
            removed = False
            for r in rows:
                if not removed and get_id(r) == target_id:
                    removed = True  # 跳过第一条匹配的记录
                else:
                    remaining_rows.append(r)

            if not removed:
                return

            tmp_fd, tmp_path = tempfile.mkstemp(dir=p.parent, suffix=".tmp", prefix=".csv_")
            try:
                with os.fdopen(tmp_fd, "w", encoding="utf-8-sig", newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=header_fields, extrasaction="ignore")
                    writer.writeheader()
                    writer.writerows(remaining_rows)
                os.chmod(tmp_path, stat.S_IMODE(original_stat.st_mode))
                if hasattr(os, "chown"):
                    os.chown(tmp_path, original_stat.st_uid, original_stat.st_gid)
                os.replace(tmp_path, csv_path)
                self.log(f"已从 CSV 删除记录 row_id={row_id}，剩余 {len(remaining_rows)} 条")
            except Exception:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                raise

    def remove_first_matching_row_from_csv(
        self,
        csv_path: str,
        match_fields: Dict[str, str],
    ) -> None:
        """Remove the first CSV row whose selected fields all match."""
        normalized_fields = [
            (str(key).strip().lower(), (value or "").strip())
            for key, value in match_fields.items()
            if str(key).strip()
        ]
        if not normalized_fields:
            return

        with self._csv_lock:
            p = Path(csv_path)
            if not p.exists():
                return
            original_stat = p.stat()

            header_fields, rows = self._read_csv_records(p)
            if not header_fields:
                return

            def row_matches(row: Dict[str, str]) -> bool:
                for expected_key, expected_value in normalized_fields:
                    actual_value = ""
                    for actual_key, actual_raw_value in row.items():
                        if isinstance(actual_key, str) and actual_key.lower() == expected_key:
                            actual_value = (actual_raw_value or "").strip()
                            break
                    if actual_value != expected_value:
                        return False
                return True

            remaining_rows = []
            removed = False
            for row in rows:
                if not removed and row_matches(row):
                    removed = True
                else:
                    remaining_rows.append(row)

            if not removed:
                return

            tmp_fd, tmp_path = tempfile.mkstemp(dir=p.parent, suffix=".tmp", prefix=".csv_")
            try:
                with os.fdopen(tmp_fd, "w", encoding="utf-8-sig", newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=header_fields, extrasaction="ignore")
                    writer.writeheader()
                    writer.writerows(remaining_rows)
                os.chmod(tmp_path, stat.S_IMODE(original_stat.st_mode))
                if hasattr(os, "chown"):
                    os.chown(tmp_path, original_stat.st_uid, original_stat.st_gid)
                os.replace(tmp_path, csv_path)
                match_desc = ", ".join(f"{key}={value}" for key, value in normalized_fields)
                self.log(
                    f"已从 CSV 删除记录 row={match_desc}，剩余 {len(remaining_rows)} 条"
                    f"{self.build_success_csv_remove_log_suffix()}"
                )
            except Exception:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                raise

    def get_current_success_paths(self) -> Dict[str, str]:
        """Return paths for the task currently inside on_task_success()."""
        context = getattr(self, "_task_success_context", None)
        if context is None:
            return {}
        paths = getattr(context, "paths", None)
        return paths if isinstance(paths, dict) else {}

    def build_success_csv_remove_log_suffix(self) -> str:
        """Append moved pcap path to CSV deletion logs after successful captures."""
        pcap_path = str(self.get_current_success_paths().get("pcap", "")).strip()
        return f"，pcap保存到{pcap_path}" if pcap_path else ""

    def get_result_domain_base_dir(self) -> str:
        """Return the directory that contains per-domain result folders."""
        subdir = str(self.RESULT_DOMAIN_ROOT_DIR or "").strip().strip("/\\")
        if not subdir:
            return self.BASE_DST
        return os.path.join(self.BASE_DST, subdir)

    def _wait_before_first_exec(self, container: str) -> None:
        """仅在每个容器第一次执行 docker exec 前做全局节流。"""
        interval = max(float(self.FIRST_EXEC_INTERVAL), 0.0)
        with self._first_exec_lock:
            if container in self._first_exec_done_containers:
                return
            now = time.monotonic()
            scheduled = max(now, self._first_exec_next_ts)
            self._first_exec_next_ts = scheduled + interval
            self._first_exec_done_containers.add(container)

        wait = scheduled - now
        if wait > 0:
            time.sleep(wait)

    def _wait_before_same_id_exec(self, task: Dict[str, str]) -> None:
        """确保同一 ID + domain 的相邻 docker exec 启动时间满足最小间隔。"""
        task_id = str(task.get("row_id", "") or "").strip()
        task_domain = str(task.get("domain", "") or "").strip().lower()
        task_key = (task_id, task_domain)
        interval = max(float(self.SAME_ID_EXEC_INTERVAL), 0.0)
        if not task_id or interval <= 0:
            return

        with self._same_id_exec_lock:
            now = time.monotonic()
            scheduled = max(now, self._same_id_next_ts.get(task_key, now))
            self._same_id_next_ts[task_key] = scheduled + interval

        wait = scheduled - now
        if wait > 0:
            self.log(f"同 ID/domain 任务启动节流: id={task_id}, domain={task_domain or '<empty>'}，等待 {wait:.2f} 秒")
            time.sleep(wait)

    # ============== 进度条 ==============
    def _update_progress(self, ok: bool, task_elapsed: float = 0.0) -> None:
        """更新全局进度条"""
        with self._stats_lock:
            if ok:
                self._global_ok += 1
            else:
                self._global_fail += 1

            total_done = self._global_ok + self._global_fail
            elapsed = time.time() - self._global_start_time
            elapsed_min = elapsed / 60.0
            self._global_task_elapsed_total += max(float(task_elapsed), 0.0)

            # 计算统计数据
            per_min = total_done / elapsed_min if elapsed_min > 0 else 0
            avg_time = (
                self._global_task_elapsed_total / total_done
                if total_done > 0
                else 0
            )
            total_jobs = self._global_total_jobs or total_done
            remaining = max(total_jobs - total_done, 0)
            eta_seconds = self.estimate_remaining_eta_seconds(remaining, per_min)
            eta_text = self.format_duration(eta_seconds)

            if self._pbar is not None:
                self._pbar.set_description(
                    f"任务进度: {total_done}/{total_jobs}个 [剩余: {remaining} | 预计剩余: {eta_text} | "
                    f"运行: {self.format_duration(elapsed)} | "
                    f"成功: {self._global_ok} | 失败: {self._global_fail} | "
                    f"每分钟: {per_min:.2f} | 平均耗时: {avg_time:.1f}秒]"
                )
                self._pbar.update(1)

    # ============== 任务执行 ==============
    def get_docker_exec_env(self, task: Dict[str, str]) -> Dict[str, str]:
        """Return environment variables passed to docker exec for one task."""
        del task
        if not self.ACTION_PROFILE:
            return {}
        return {"TRAFFIC_ACTION_PROFILE": self.ACTION_PROFILE}

    def exec_once(self, task: Dict[str, str]) -> Tuple[bool, str]:
        """执行单个任务"""
        container = task["container"]
        self._wait_before_first_exec(container)
        self._wait_before_same_id_exec(task)
        self.mark_egress_started(task)
        if self._browser_label:
            task["browser_label"] = self._browser_label
        payload = json.dumps(task, ensure_ascii=False)
        exec_env_args = []
        for key, value in self.get_docker_exec_env(task).items():
            if key and value is not None:
                exec_env_args.extend(["-e", f"{key}={value}"])
        cmd = [
            "docker", "exec", *exec_env_args, container,
            "python", "-u", f"{self.CONTAINER_CODE_PATH}/action.py",
            payload
        ]
        self.log("执行命令", cmd)
        cp = self.run_cmd(cmd, timeout=self.DOCKER_EXEC_TIMEOUT)

        if cp.returncode == 0:
            try:
                return self.process_result(task, container)
            except (json.JSONDecodeError, FileNotFoundError, OSError) as e:
                return False, f"post-processing error: {e}"
        stderr = (cp.stderr or "").strip()
        stdout = (cp.stdout or "").strip()
        if stderr or stdout:
            detail = stderr or stdout
        else:
            detail = "stdout/stderr empty"
        return False, f"docker exec rc={cp.returncode}: {detail}"

    def container_path_to_host_path(self, path: str) -> str:
        """Convert a container /app path to the mounted host path for diagnostics."""
        if not path:
            return ""
        return str(path).replace("/app", self.HOST_CODE_PATH, 1)

    def build_missing_result_paths_error(
        self,
        result: Dict[str, Any],
        meta_path: str,
        required_fields: List[str],
    ) -> str:
        """Build a detailed host-side error when action result paths are incomplete."""
        missing_fields = [field for field in required_fields if not result.get(field)]
        parts = [
            f"result JSON missing required paths: missing={','.join(missing_fields) or 'none'}",
            f"meta={meta_path}",
        ]

        failure_reason = str(result.get("failure_reason", "") or "").strip()
        if failure_reason:
            parts.append(f"reason={failure_reason}")

        failure_details = result.get("failure_details", [])
        if isinstance(failure_details, list):
            detail_text = " | ".join(str(item) for item in failure_details[:8] if item)
        else:
            detail_text = str(failure_details or "")
        if detail_text:
            parts.append(f"details={detail_text[:800]}")

        log_path = str(result.get("log_path", "") or "").strip()
        if log_path:
            parts.append(f"log={self.container_path_to_host_path(log_path)}")

        current_url = str(result.get("current_url", "") or "").strip()
        if current_url:
            parts.append(f"current_url={current_url[:300]}")

        attempted_paths = result.get("attempted_paths", {})
        if not isinstance(attempted_paths, dict):
            attempted_paths = {}
        path_diagnostics = result.get("path_diagnostics", {})
        if not isinstance(path_diagnostics, dict):
            path_diagnostics = {}

        path_parts = []
        for field in required_fields:
            diagnostic = path_diagnostics.get(field, {})
            if not isinstance(diagnostic, dict):
                diagnostic = {}
            raw_path = (
                diagnostic.get("path")
                or attempted_paths.get(field)
                or result.get(field)
                or ""
            )
            path = self.container_path_to_host_path(str(raw_path))
            exists = diagnostic.get("exists", "unknown")
            size = diagnostic.get("size", "unknown")
            path_parts.append(f"{field}=path:{path or '<empty>'},exists:{exists},size:{size}")
        if path_parts:
            parts.append("paths=[" + "; ".join(path_parts) + "]")

        return "; ".join(parts)

    def process_result(self, task: Dict[str, str], container: str) -> Tuple[bool, str]:
        """处理任务执行结果，子类可覆盖"""
        meta_path = os.path.join(self.HOST_CODE_PATH, "meta", f"{container}_last.json")
        with open(meta_path, "r", encoding="utf-8") as f:
            result = json.load(f)

        self.log('result', result)

        pcap_path = result.get("pcap_path")
        ssl_key_file_path = result.get("ssl_key_file_path")
        content_path = result.get("content_path")
        html_path = result.get("html_path")
        screenshot_path = result.get("screenshot_path")
        current_url = result.get("current_url", "")

        required_fields = [
            "pcap_path",
            "ssl_key_file_path",
            "content_path",
            "html_path",
            "screenshot_path",
        ]
        if not all([pcap_path, ssl_key_file_path, content_path, html_path, screenshot_path]):
            return False, self.build_missing_result_paths_error(result, meta_path, required_fields)

        container_result_paths = [
            pcap_path,
            ssl_key_file_path,
            content_path,
            html_path,
            screenshot_path,
        ]
        extra_move_items = []
        for key, (src_path, dst_subdir) in self.build_additional_result_moves(task, result, "").items():
            if not src_path:
                continue
            extra_move_items.append((key, src_path, dst_subdir))
            if str(src_path).startswith("/app"):
                container_result_paths.append(src_path)
        self.chown_container_result_paths(container, container_result_paths)

        # 转换容器路径为宿主机路径
        pcap_path = pcap_path.replace("/app", self.HOST_CODE_PATH)
        ssl_key_file_path = ssl_key_file_path.replace("/app", self.HOST_CODE_PATH)
        content_path = content_path.replace("/app", self.HOST_CODE_PATH)
        html_path = html_path.replace("/app", self.HOST_CODE_PATH)
        screenshot_path = screenshot_path.replace("/app", self.HOST_CODE_PATH)

        # 构建目标目录
        domain = task.get('domain', 'unknown')
        dst = os.path.join(self.get_result_domain_base_dir(), domain)
        extra_move_items = [
            (key, self.container_path_to_host_path(src_path), dst_subdir)
            for key, src_path, dst_subdir in extra_move_items
        ]

        move_plan = [
            (pcap_path, os.path.join(dst, 'pcap')),
            (ssl_key_file_path, os.path.join(dst, 'ssl_key')),
            (content_path, os.path.join(dst, 'content')),
            (html_path, os.path.join(dst, 'html')),
            (screenshot_path, os.path.join(dst, 'screenshot')),
        ]
        move_plan.extend(
            (src_path, os.path.join(dst, dst_subdir))
            for _, src_path, dst_subdir in extra_move_items
        )
        self.preflight_result_moves(move_plan)
        self.prepare_success_output_tree(dst)

        # 移动文件
        new_pcap = self.move_and_chown(pcap_path, os.path.join(dst, 'pcap'), result_root=dst)
        new_ssl = self.move_and_chown(ssl_key_file_path, os.path.join(dst, 'ssl_key'), result_root=dst)
        new_content = self.move_and_chown(content_path, os.path.join(dst, 'content'), result_root=dst)
        new_html = self.move_and_chown(html_path, os.path.join(dst, 'html'), result_root=dst)
        new_screenshot = self.move_and_chown(screenshot_path, os.path.join(dst, 'screenshot'), result_root=dst)

        extra_saved_paths: Dict[str, str] = {}
        for key, src_path, dst_subdir in extra_move_items:
            if not os.path.exists(src_path):
                self.log(f"WARNING: extra result file missing: {key} -> {src_path}")
                continue
            extra_saved_paths[key] = self.move_and_chown(
                src_path,
                os.path.join(dst, dst_subdir),
                result_root=dst,
            )

        # 调用成功回调
        success_paths = {
            'pcap': new_pcap,
            'ssl_key': new_ssl,
            'content': new_content,
            'html': new_html,
            'screenshot': new_screenshot,
            'current_url': current_url
        }
        success_paths.update(extra_saved_paths)
        self._task_success_context.paths = success_paths
        try:
            self.on_task_success(task, success_paths)
        finally:
            self._task_success_context.paths = {}

        return True, ""

    def build_additional_result_moves(
        self,
        task: Dict[str, str],
        result: Dict[str, Any],
        dst: str,
    ) -> Dict[str, Tuple[str, str]]:
        """Return extra host files to persist as key -> (src_path, dst_subdir)."""
        return {}

    def on_task_success(self, task: Dict[str, str], paths: Dict[str, str]) -> None:
        """任务成功回调，子类可覆盖（如写数据库）"""
        pass

    def on_task_failed(self, task: Dict[str, str], error: str) -> None:
        """任务失败回调，子类可覆盖（如标记数据库）"""
        pass

    def is_non_retryable_error(self, error: str) -> bool:
        """Return True when retrying the same task cannot change the result."""
        return False

    def _handle_final_failure(self, task: Dict[str, str], err: str,
                               stats: Dict[str, Any], task_start_time: float) -> None:
        """处理最终失败的任务"""
        row_id = task.get("row_id", "")
        url = task.get("url", "")
        container = task.get("container", "unknown")
        task_elapsed = time.time() - task_start_time
        attempts = int(task.get("_retry_count", 0)) + 1

        self.log(f"{container} -> give up [{row_id}] {url} after {attempts} attempts")
        self.on_task_failed(task, err)
        with self._stats_lock:
            stats["fail"] += 1
            stats["errors"].append((task, err))
        self._update_progress(ok=False, task_elapsed=task_elapsed)

    # ============== 出口节点 × 网站 冷却 ==============
    def get_output_node_count(self) -> int:
        """默认 bridge 使用 DEFAULT_BRIDGE_OUTPUT_NODES；自建网络必须配置 DOCKER_NETWORK_OUTPUT_NODES。"""
        if self.get_target_docker_network() == "bridge":
            return int(self.DEFAULT_BRIDGE_OUTPUT_NODES)
        nodes = self.DOCKER_NETWORK_OUTPUT_NODES
        if isinstance(nodes, bool) or not isinstance(nodes, int) or nodes <= 0:
            raise FatalIngestorError(
                f"DOCKER_NETWORK={self.DOCKER_NETWORK} 的出口节点数无效，"
                "必须在配置中给出正整数 DOCKER_NETWORK_OUTPUT_NODES，"
                f"当前为 {nodes!r}"
            )
        return nodes

    def cooldown_enabled(self) -> bool:
        if hasattr(self, "CLASH_HOST_PATH"):
            # Clash 采集器的出口由每个容器分配的 Clash 节点决定，按 IP 分组不成立，暂不支持冷却
            return False
        return float(self.SITE_COOLDOWN_SECONDS or 0) > 0

    def validate_egress_cooldown_config(self) -> None:
        """在创建容器之前校验，配置缺失时尽早失败。"""
        if not isinstance(self.LOG_CONTAINER_EXIT_IPS, bool):
            raise FatalIngestorError("LOG_CONTAINER_EXIT_IPS 必须是布尔值")
        if self.LOG_CONTAINER_EXIT_IPS:
            self.get_output_node_count()
            timeout = self.EXIT_IP_PROBE_TIMEOUT
            if isinstance(timeout, bool) or not isinstance(timeout, int) or timeout <= 0:
                raise FatalIngestorError("EXIT_IP_PROBE_TIMEOUT 必须是正整数")
        value = self.SITE_COOLDOWN_SECONDS
        if isinstance(value, bool) or not isinstance(value, (int, float)) or value < 0:
            raise FatalIngestorError(f"SITE_COOLDOWN_SECONDS 必须是非负数（秒），当前为 {value!r}")
        limit = self.AUTO_CONTAINER_COUNT_MAX
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise FatalIngestorError(f"AUTO_CONTAINER_COUNT_MAX 必须是正整数，当前为 {limit!r}")
        estimate = self.TASK_DURATION_ESTIMATE_SECONDS
        if isinstance(estimate, bool) or not isinstance(estimate, (int, float)) or estimate <= 0:
            raise FatalIngestorError(f"TASK_DURATION_ESTIMATE_SECONDS 必须是正数（秒），当前为 {estimate!r}")
        if self.cooldown_enabled():
            self.get_output_node_count()

    def log_container_exit_ips(self, names: List[str]) -> None:
        """在抓包前探测代表容器，结果只代表本次检测时的实际出口。"""
        if not self.LOG_CONTAINER_EXIT_IPS or not names:
            return
        node_count = self.get_output_node_count()
        selected = names[:node_count]
        self.log(
            f"出口 IP 检测: 网络={self.get_target_docker_network()} "
            f"节点数={node_count} 容器数={len(names)} 检测数={len(selected)}"
        )
        with ThreadPoolExecutor(max_workers=min(len(selected), 20)) as pool:
            results = pool.map(
                lambda name: query_container(self, name, self.EXIT_IP_PROBE_TIMEOUT),
                selected,
            )
            for name, internal_ip, external_ip, error in results:
                if error:
                    self._exit_ip_failures.append(
                        f"container={name}, internal_ipv4={internal_ip or '-'}, error={error}"
                    )
                self.log(
                    f"{'WARN: ' if error else ''}容器出口 IP: container={name} "
                    f"internal_ipv4={internal_ip or '-'} external_ipv4={external_ip or '-'} "
                    f"status={error or 'OK'}"
                )
        if self._exit_ip_failures:
            self.notify_serverchan(
                "采集出口 IP 检测失败",
                "\n".join(self._exit_ip_failures),
                "服务器报警|出口IP",
            )

    def notify_serverchan(self, title: str, desp: str, tags: str) -> None:
        """发送 Server酱通知；通知失败只记录日志，不改变采集结果。"""
        try:
            response = send_notification(
                title,
                desp,
                tags,
                sendkey_env=self.SERVERCHAN_SENDKEY_ENV,
            )
        except Exception as exc:
            self.log(f"WARN: Server酱推送失败: {exc}")
            return
        if response is None:
            self.log("Server酱未配置 SendKey，跳过推送")
        else:
            self.log(f"Server酱推送完成: title={title}")

    def setup_egress_cooldown(self, names: List[str]) -> None:
        """读取容器实际 IP，按出口节点分组，建立冷却门控。"""
        if not self.cooldown_enabled():
            self._egress_gate = None
            reason = "Clash 采集器暂不支持" if hasattr(self, "CLASH_HOST_PATH") else "SITE_COOLDOWN_SECONDS=0"
            self.log(f"站点冷却已关闭（{reason}）")
            return
        node_count = self.get_output_node_count()
        ips: Dict[str, str] = {}
        for name in names:
            ip = self.get_container_ipv4(name)
            if not ip:
                raise FatalIngestorError(f"读取容器 IP 失败，无法计算出口分组: {name}")
            ips[name] = ip
        lines, groups = describe_container_ips(ips, node_count)
        for line in lines:
            self.log(line)
        self._egress_gate = EgressCooldownGate(self.SITE_COOLDOWN_SECONDS, groups, self.log)
        self.log(f"站点冷却已开启: 同一出口节点访问同一网站间隔 >= {self.SITE_COOLDOWN_SECONDS}s，"
                 f"出口节点数={node_count}，网络={self.get_target_docker_network()}")

    def create_task_queue(self) -> "queue.Queue[Dict[str, str]]":
        """开启冷却时返回按 (出口组, 网站) 挑选任务的队列，否则返回普通 FIFO 队列。"""
        if self._egress_gate is not None:
            return CooldownTaskQueue(self._egress_gate)
        return queue.Queue()

    def mark_egress_started(self, task: Dict[str, str]) -> None:
        """docker exec 真正启动前调用，按实际启动时间顺延冷却。"""
        if self._egress_gate is not None:
            self._egress_gate.mark_started(task)

    def worker_loop(self, container: str, q: "queue.Queue[Dict[str, str]]",
                    stats: Dict[str, Any], retry: int) -> None:
        """Worker 循环，失败任务放回队列由其他容器重试"""
        while not self._stop_tasks_event.is_set():
            if container in self._unusable_containers:
                return
            try:
                wait_timeout = max(float(self.WORKER_QUEUE_WAIT_TIMEOUT), 0.0)
                if getattr(self, "_retry_container_pool", ()):
                    # 保留空闲 worker，等待在途任务失败后交给其它容器。
                    wait_timeout = max(wait_timeout, 0.1)
                if isinstance(q, CooldownTaskQueue):
                    # 冷却模式：只取本容器出口组可执行的任务；等待上限 1 秒避免空转扫描
                    task = q.get_for_container(container, timeout=max(wait_timeout, 1.0))
                elif wait_timeout > 0:
                    task = q.get(timeout=wait_timeout)
                else:
                    task = q.get_nowait()
            except queue.Empty:
                if self.should_wait_for_more_tasks():
                    continue
                if isinstance(q, CooldownTaskQueue) and self.get_unfinished_task_count(q) > 0:
                    # 队列里的任务可能都在冷却中，或在途任务失败后还会放回
                    continue
                if (
                    getattr(self, "_retry_container_pool", ())
                    and self.get_unfinished_task_count(q) > 0
                ):
                    continue
                return

            try:
                if self._stop_tasks_event.is_set():
                    return
                row_id = task.get("row_id", "")
                url = task.get("url", "")
                container_history = task.setdefault("_container_history", [])
                retry_pool = getattr(self, "_retry_container_pool", ())
                if (
                    not isinstance(q, CooldownTaskQueue)
                    and container_history
                    and container in container_history
                    and any(name not in container_history for name in retry_pool)
                ):
                    q.put(task)
                    time.sleep(0.05)
                    continue
                task["container"] = container
                container_history.append(container)
                task["container_attempt"] = len(container_history)
                task["container_history"] = list(container_history)

                # 记录重试次数和首次开始时间
                attempt = task.get("_retry_count", 0)
                if "_start_time" not in task:
                    task["_start_time"] = time.time()
                task_start_time = task["_start_time"]

                if attempt == 0:
                    self.log(f"{container} -> start [{row_id}] {url}")
                else:
                    self.log(f"{container} -> retry {attempt}/{retry} [{row_id}] {url}")

                try:
                    ok, err = self.exec_once(task)
                except subprocess.TimeoutExpired:
                    err = f"timeout>{self.DOCKER_EXEC_TIMEOUT}s"
                    self.log(f"{container} -> timeout [{row_id}] {url}")
                    # docker exec timeout only terminates the host-side
                    # command.  Remove the container so a stuck browser
                    # cannot survive into a retry or receive later tasks.
                    self._unusable_containers.add(container)
                    self.force_remove_task_container(container)
                    if attempt < retry:
                        task["_retry_count"] = attempt + 1
                        time.sleep(2)
                        q.put(task)
                    else:
                        self._handle_final_failure(task, err, stats, task_start_time)
                    continue
                except FatalIngestorError as e:
                    self.record_fatal_error(e)
                    self.log(f"FATAL: {container} -> {row_id} {e}")
                    raise
                except Exception as e:
                    err = repr(e)
                    self.log(f"{container} -> error [{row_id}] {err}")
                    if attempt < retry:
                        task["_retry_count"] = attempt + 1
                        time.sleep(2)
                        q.put(task)
                    else:
                        self._handle_final_failure(task, err, stats, task_start_time)
                    continue

                if ok:
                    task_elapsed = time.time() - task_start_time
                    self.log(f"{container} -> done  [{row_id}] {url} ({task_elapsed:.1f}s)")
                    with self._stats_lock:
                        stats["ok"] += 1
                    self._update_progress(ok=True, task_elapsed=task_elapsed)
                else:
                    self.log(f"{container} -> fail  [{row_id}] {self.compact_error(err)}")
                    non_retryable = self.is_non_retryable_error(err)
                    if non_retryable:
                        self.log(f"{container} -> no retry [{row_id}] {self.compact_error(err)}")
                        self._handle_final_failure(task, err, stats, task_start_time)
                    # 失败后放回队列，让其他容器重试
                    elif attempt < retry:
                        task["_retry_count"] = attempt + 1
                        time.sleep(2)
                        q.put(task)
                    else:
                        self._handle_final_failure(task, err, stats, task_start_time)

            finally:
                q.task_done()

    def should_wait_for_more_tasks(self) -> bool:
        """动态生产任务的子类可覆盖；默认队列为空时立即退出。"""
        return False

    @staticmethod
    def get_unfinished_task_count(q: "queue.Queue[Dict[str, str]]") -> int:
        """Return Queue unfinished task count without blocking indefinitely."""
        with q.all_tasks_done:
            return int(q.unfinished_tasks)

    # ============== 信号处理 ==============
    def _force_remove_runtime_containers(self) -> None:
        """Best-effort stop containers after SIGINT/SIGTERM.

        Signal handling must not depend on the tqdm/logger locks: a signal can
        arrive while another thread owns those locks.  Containers are detached
        Docker processes, so exiting the scheduler alone would otherwise leave
        all active browser tasks running.
        """
        prefix = str(getattr(self, "CONTAINER_PREFIX", "") or "")
        if not prefix:
            return
        try:
            listed = subprocess.run(
                ["docker", "ps", "-aq", "--filter", f"name=^{prefix}[0-9]+$"],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=15,
                check=False,
            )
            container_ids = [line.strip() for line in listed.stdout.splitlines() if line.strip()]
            if container_ids:
                subprocess.run(
                    ["docker", "rm", "-f", *container_ids],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=60,
                    check=False,
                )
        except Exception:
            # The process is exiting; cleanup is best effort and must not block it.
            pass

    def _signal_handler(self, signum, _frame) -> None:
        """Stop current containers and exit without taking logger locks."""
        if getattr(self, "_signal_exit_started", False):
            return
        self._signal_exit_started = True
        message = f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] 收到中断信号({signum})，清理容器后退出。\n"
        try:
            os.write(2, message.encode("utf-8", errors="replace"))
        finally:
            self._force_remove_runtime_containers()
            os._exit(128 + signum)

    # ============== 抽象方法 ==============
    @abstractmethod
    def fetch_jobs(self) -> List[Dict[str, str]]:
        """获取任务列表，子类必须实现"""
        pass

    # ============== 主运行逻辑 ==============
    def run_once(self, names: List[str], jobs: List[Dict[str, str]]) -> Dict[str, Any]:
        """执行一批任务"""
        q: "queue.Queue[Dict[str, str]]" = self.create_task_queue()
        self._unusable_containers.clear()
        for t in jobs:
            q.put(t)

        stats: Dict[str, Any] = {"ok": 0, "fail": 0, "errors": []}
        self.log(f"开始执行：jobs={len(jobs)}，并发容器={len(names)}，镜像={self.DOCKER_IMAGE}")
        self._retry_container_pool = tuple(names)

        try:
            with ThreadPoolExecutor(max_workers=len(names)) as pool:
                futures = [
                    pool.submit(self.worker_loop, n, q, stats, self.RETRY)
                    for n in names
                ]
                while True:
                    unfinished = self.get_unfinished_task_count(q)
                    for name, future in zip(names, futures):
                        if future.done():
                            exc = future.exception()
                            if exc is not None:
                                self._stop_tasks_event.set()
                                if isinstance(exc, FatalIngestorError):
                                    self.record_fatal_error(exc)
                                    raise exc
                                raise RuntimeError(
                                    f"worker {name} 异常退出，队列未完成任务数={unfinished}: {exc!r}"
                                ) from exc
                    if unfinished == 0:
                        break
                    if all(future.done() for future in futures):
                        raise RuntimeError(
                            f"所有 worker 已退出，但队列仍有 {unfinished} 个未完成任务"
                        )
                    time.sleep(1.0)
                for future in futures:
                    future.result()
        finally:
            self._retry_container_pool = ()

        return stats

    def run(self) -> bool:
        """主运行入口"""
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        # 初始化（子类可覆盖 setup 方法）
        self.setup()
        self.validate_egress_cooldown_config()
        self.ensure_base_dst_writable()
        self._copied_task_csv_path = self.copy_task_csv_to_base_dst() or ""
        self.initialize_execution_task_log()

        # 准备容器池
        names: List[str] = []

        self._global_start_time = time.time()
        self._global_ok = 0
        self._global_fail = 0
        self._global_total_jobs = 0
        self._global_task_elapsed_total = 0.0
        self._runtime_prepared = False
        batch_num = 0

        # 创建常驻进度条（total=None 表示未知总数）
        if tqdm is None:
            self.log("FATAL: 缺少 Python 依赖 tqdm，请先安装后再运行采集器。")
            sys.exit(2)
        self._pbar = tqdm(total=None, unit="个", position=0, leave=True,
                         bar_format='{desc}')
        self._pbar.set_description("任务进度: 0个 [初始化中...]")

        try:
            while True:
                jobs = self.fetch_jobs()
                self.log(f"fetched jobs: {len(jobs)}")
                if not jobs:
                    self.log("没有可处理的任务，退出。")
                    break

                with self._stats_lock:
                    total_done = self._global_ok + self._global_fail
                    self._global_total_jobs = total_done + len(jobs)
                    remaining = max(self._global_total_jobs - total_done, 0)
                    if self._pbar is not None:
                        self._pbar.set_description(
                            f"任务进度: {total_done}/{self._global_total_jobs}个 "
                            f"[剩余: {remaining} | 预计剩余: 计算中 | 初始化中...]"
                        )

                if not self._runtime_prepared:
                    self.configure_container_count_for_jobs(jobs)
                    if self.CLEAN_AND_RECREATE_CONTAINERS:
                        self.remove_containers()
                        names = self.prepare_pool_once()
                        self.clear_host_code_subdirs()
                    else:
                        names = self.prepare_existing_container_pool()
                    self._runtime_prepared = True
                    self.log_container_exit_ips(names)
                    self.setup_egress_cooldown(names)

                batch_num += 1
                self.log(f"===== 批次 {batch_num}: 共 {len(jobs)} 条任务 =====")

                stats = self.run_once(names, jobs)

                self.log(f"[批次 {batch_num} 汇总] success={stats['ok']} fail={stats['fail']} total={len(jobs)}")
                if stats["errors"]:
                    self.log("失败样例：")
                    for task, err in stats["errors"][:10]:
                        self.log(
                            f" - id={task.get('row_id','')} url={task.get('url','')} "
                            f"err={self.compact_error(err, limit=1000)}"
                        )

                # 默认只在启动容器池后清理上一次残留；批次结束后保留本次现场用于排查失败。
                if self.CLEAR_HOST_CODE_SUBDIRS_AFTER_BATCH:
                    self.clear_host_code_subdirs()

                # 如果只需要运行一次，跳出循环
                if not self.should_continue():
                    break

        except FatalIngestorError as e:
            self.record_fatal_error(e)
            self.log(f"FATAL: 事务一致性异常，停止调度: {e}")
            raise
        except Exception as e:
            self.log(f"WARN: 执行异常：{e}")
        finally:
            # 关闭进度条
            if self._pbar is not None:
                self._pbar.close()
                self._pbar = None
            if self._fatal_error is not None:
                self.log("FATAL: 跳过完整度校验和 cleanup，保留 pending/journal 与容器现场")
            else:
                if self._runtime_prepared or batch_num > 0:
                    try:
                        self.verify_task_completeness()
                    except Exception as e:
                        self.log(f"WARN: 任务完整度校验失败：{e}")
                else:
                    self.log("运行时尚未完成初始化，跳过任务完整度校验")
                if self._runtime_prepared or self.should_cleanup_when_idle():
                    self.cleanup()

        # 最终汇总
        elapsed = time.time() - self._global_start_time
        elapsed_min = elapsed / 60.0
        total_done = self._global_ok + self._global_fail
        total_jobs = self._global_total_jobs or total_done
        remaining = max(total_jobs - total_done, 0)
        per_min = total_done / elapsed_min if elapsed_min > 0 else 0
        avg_time = (
            self._global_task_elapsed_total / total_done
            if total_done > 0
            else 0
        )
        eta_seconds = self.estimate_remaining_eta_seconds(remaining, per_min)
        eta_text = self.format_duration(eta_seconds)
        self.log(f"[最终汇总] 批次={batch_num} | 运行时间={self.format_duration(elapsed)} | 总数={total_jobs} | "
                 f"完成={total_done} | 剩余={remaining} | 预计剩余={eta_text} | "
                 f"成功={self._global_ok} | 失败={self._global_fail} | 每分钟={per_min:.2f} | 平均耗时={avg_time:.1f}秒")
        self.notify_serverchan(
            f"{os.path.basename(str(self.CSV_PATH))}采集完成",
            f"BASE_DST={self.BASE_DST}\n批次={batch_num}\n总数={total_jobs}\n完成={total_done}\n剩余={remaining}\n"
            f"成功={self._global_ok}\n失败={self._global_fail}\n"
            f"运行时间={self.format_duration(elapsed)}\n出口 IP 检测失败数={len(self._exit_ip_failures)}",
            "采集完成",
        )
        return batch_num > 0

    def setup(self) -> None:
        """初始化设置，子类可覆盖"""
        pass

    def cleanup(self) -> None:
        """清理容器；成功完成全部任务时不额外等待。"""
        if not self.CLEAN_AND_RECREATE_CONTAINERS:
            self.log("CLEAN_AND_RECREATE_CONTAINERS=False，保留现有容器")
            return
        wait_seconds = self.get_cleanup_wait_seconds()
        if wait_seconds > 0:
            self.log(f"等待任务现场稳定 {wait_seconds:g} 秒后清理容器")
            time.sleep(wait_seconds)
        self.remove_containers()

    def get_cleanup_wait_seconds(self) -> float:
        """Return cleanup delay; skip the old fixed wait when all tasks finished."""
        total_done = self._global_ok + self._global_fail
        total_jobs = self._global_total_jobs or total_done
        remaining = max(total_jobs - total_done, 0)
        if total_done > 0 and remaining == 0 and self._global_fail == 0:
            return 0.0
        return max(float(self.CLEANUP_WAIT_SECONDS_ON_INCOMPLETE), 0.0)

    def should_continue(self) -> bool:
        """是否继续下一批次，子类可覆盖"""
        return True

    def should_cleanup_when_idle(self) -> bool:
        """空任务直接退出时，是否仍执行 cleanup。"""
        return type(self).setup is not BaseTrafficIngestor.setup

    @classmethod
    def main(cls) -> bool:
        """入口方法"""
        ingestor = cls()
        try:
            ingestor.acquire_runtime_lock()
        except RuntimeError as e:
            ingestor.log(f"FATAL: {e}")
            raise SystemExit(2) from e

        try:
            processed_any = ingestor.run()
        finally:
            ingestor.release_runtime_lock()
        if processed_any and cls.has_pending_jobs():
            time.sleep(300)
        return processed_any

    @classmethod
    def has_pending_jobs(cls) -> bool:
        """Quickly check whether another outer retry round has work to do."""
        ingestor = cls()
        try:
            return bool(ingestor.fetch_jobs())
        except FatalIngestorError:
            raise
        except Exception as e:
            ingestor.log(f"WARN: failed to check pending jobs after run: {e}")
            return True
