"""
BaseAction基类 - 抽取action.py中的公共方法
各目录的action.py继承此基类，只需实现差异部分
"""
import json
import os
import shutil
import sys
import subprocess
import time
import threading
from datetime import datetime
from abc import ABC, abstractmethod

# 添加项目根目录到路径
_current_dir: str = os.path.dirname(os.path.abspath(__file__))
_project_root: str = os.path.dirname(_current_dir)
if _project_root not in sys.path:
    sys.path.insert(0, _project_root)

from tools.capture import capture, stop_capture, kill_tcpdump_processes
from tools.browsers.chrome import (
    build_browser_error_diagnostics,
    create_chrome_driver,
    kill_chrome_processes,
    open_url_and_save_content,
)
from tools.logger import setup_logging
from tools.pcap_validation import validate_pcap_structure


HUMAN_VERIFICATION_TITLE_MARKERS = (
    "just a moment",
    "attention required",
    "security check",
    "verify you are human",
    "checking your browser",
    "captcha",
    "人机验证",
    "安全验证",
    "访问验证",
    "验证码",
    "请稍候",
)
HUMAN_VERIFICATION_TEXT_MARKERS = (
    "verify you are human",
    "verifying you are human",
    "confirm you are human",
    "verify that you are not a robot",
    "checking your browser before accessing",
    "complete the security check",
    "enable javascript and cookies to continue",
    "unusual traffic from your computer network",
    "are you a robot",
    "press and hold to confirm you are a human",
    "请完成安全验证",
    "请完成验证",
    "正在验证您是否是真人",
    "验证您是否是真人",
    "请验证您是人类",
    "正在执行安全验证",
    "拖动滑块完成验证",
    "请输入验证码",
    "请确认您不是机器人",
    "当前访问疑似异常",
)
HUMAN_VERIFICATION_HTML_MARKERS = (
    "cf-chl-",
    "/challenge-platform/",
    "g-recaptcha",
    "h-captcha",
    "data-sitekey",
    "challenges.cloudflare.com/turnstile",
)


class TaskScopedLogger:
    """Buffer info/debug task logs until the task outcome is known."""

    def __init__(self, base_logger):
        self._base_logger = base_logger
        self._buffer = []
        self._failure_mode = False

    def _render(self, msg, args):
        if not args:
            return str(msg)
        try:
            return str(msg) % args
        except Exception:
            parts = [str(msg)]
            parts.extend(str(arg) for arg in args)
            return " ".join(parts)

    def _flush_buffer(self):
        if not self._buffer:
            return
        for level, rendered in self._buffer:
            getattr(self._base_logger, level)(rendered)
        self._buffer.clear()

    def debug(self, msg, *args, **kwargs):
        self._buffer.append(("debug", self._render(msg, args)))

    def info(self, msg, *args, **kwargs):
        self._buffer.append(("info", self._render(msg, args)))

    def warning(self, msg, *args, **kwargs):
        if not self._failure_mode:
            self._flush_buffer()
            self._failure_mode = True
        self._base_logger.warning(msg, *args, **kwargs)

    def error(self, msg, *args, **kwargs):
        if not self._failure_mode:
            self._flush_buffer()
            self._failure_mode = True
        self._base_logger.error(msg, *args, **kwargs)

    def critical(self, msg, *args, **kwargs):
        if not self._failure_mode:
            self._flush_buffer()
            self._failure_mode = True
        self._base_logger.critical(msg, *args, **kwargs)

    def exception(self, msg, *args, **kwargs):
        if not self._failure_mode:
            self._flush_buffer()
            self._failure_mode = True
        self._base_logger.exception(msg, *args, **kwargs)

    def emit_success_summary(self, message):
        self._buffer.clear()
        self._base_logger.info(message)

    def __getattr__(self, item):
        return getattr(self._base_logger, item)


class BaseAction(ABC):
    """
    Action基类，封装流量捕获任务的公共逻辑
    """

    # 默认阈值，子类可覆盖
    pcap_lowest_size = 100000
    ssl_key_lowest_size = 1000
    browser_name = "Chrome"
    delete_invalid_files_on_fail = True
    # 软拦截页判定：站点可能返回 HTTP 200 但正文只有十几字节（例如 CNN 的
    # "Unknown Error"）。正文和 HTML 同时低于阈值时按失败处理，避免假成功。
    min_page_text_chars = 200
    min_page_html_bytes = 2048
    # 落盘正文与 DOM 正文差异过大（例如只抓到同意墙弹层）时的最小比较基数。
    min_saved_text_compare_chars = 2000

    def __init__(self):
        self.allowed_domain = ""
        self.container_name = ""
        self.logger = None  # 延迟初始化，等获取到容器名称后再设置
        self._last_pcap_validation_error = ""
        self._last_page_validation = {}
        self._start_reaper()

    def _start_reaper(self):
        """启动僵尸进程收割器"""
        def _loop():
            while True:
                try:
                    while True:
                        pid, _ = os.waitpid(-1, os.WNOHANG)
                        if pid == 0:
                            break
                except ChildProcessError:
                    pass
                time.sleep(1)
        threading.Thread(target=_loop, daemon=True).start()

    def traffic(self, index=0, formatted_time=None, artifact_label=None):
        """启动流量捕获"""
        capture(
            self.allowed_domain,
            formatted_time,
            f"{index}",
            data_base_dir=_project_root,
            logger=self.logger,
            exclude_hosts=self.get_capture_exclude_hosts(),
            artifact_label=artifact_label,
        )

    def kill_browser_processes(self):
        """清理浏览器进程，子类可覆盖为其他浏览器实现。"""
        kill_chrome_processes()

    def create_browser_driver(self, formatted_time, row_id, artifact_label=None):
        """创建浏览器驱动，子类可覆盖。"""
        return create_chrome_driver(
            self.allowed_domain, formatted_time, f"{row_id}",
            data_base_dir=_project_root,
            proxy_server=self.get_browser_proxy_server(),
            proxy_bypass_list=self.get_browser_proxy_bypass_list(),
            logger=self.logger,
            artifact_label=artifact_label,
        )

    def open_and_save_content(self, browser, url, ssl_key_file_path):
        """打开页面并保存内容，子类可覆盖。"""
        return open_url_and_save_content(
            browser, url, ssl_key_file_path,
            data_base_dir=_project_root,
            logger=self.logger,
        )

    def finalize_ssl_key_file(self, browser, ssl_key_file_path):
        """Copy a browser-held SSL keylog source to the stable result path."""
        source_path = getattr(browser, "_traffic_ingestor_ssl_key_source_path", ssl_key_file_path)
        final_path = getattr(browser, "_traffic_ingestor_ssl_key_final_path", ssl_key_file_path)
        if not source_path or not final_path or source_path == final_path:
            return ssl_key_file_path

        if not os.path.exists(source_path):
            raise FileNotFoundError(f"SSL keylog source file missing: {source_path}")

        os.makedirs(os.path.dirname(final_path), exist_ok=True)
        shutil.copy2(source_path, final_path)
        try:
            os.remove(source_path)
        except OSError as e:
            if self.logger is not None:
                self.logger.warning(f"删除临时 SSL keylog 失败: {source_path} -> {e}")
        return final_path

    def get_capture_exclude_hosts(self):
        """返回需要从抓包中排除的主机列表，子类可覆盖。"""
        return ()

    def get_browser_proxy_server(self):
        """返回浏览器代理地址；默认不启用浏览器级代理。"""
        return None

    def get_browser_proxy_bypass_list(self):
        """返回浏览器代理绕过列表；默认不设置。"""
        return None

    def get_browser_startup_settle_seconds(self):
        return 0.0

    def use_task_scoped_logger(self):
        return False

    @staticmethod
    def _read_page_text(path, limit=2_000_000):
        if not path:
            return ""
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as file:
                return file.read(limit)
        except OSError:
            return ""

    @staticmethod
    def detect_human_verification(title, body_text, html):
        """Conservatively identify a page-level bot challenge."""
        normalized_title = " ".join(str(title or "").lower().split())
        normalized_body = " ".join(str(body_text or "").lower().split())
        normalized_html = str(html or "").lower()
        signals = []
        score = 0

        title_marker = next(
            (marker for marker in HUMAN_VERIFICATION_TITLE_MARKERS if marker in normalized_title),
            "",
        )
        if title_marker:
            signals.append(f"title:{title_marker}")
            score += 1

        text_marker = next(
            (marker for marker in HUMAN_VERIFICATION_TEXT_MARKERS if marker in normalized_body),
            "",
        )
        if text_marker:
            signals.append(f"text:{text_marker}")
            score += 3

        html_marker = next(
            (marker for marker in HUMAN_VERIFICATION_HTML_MARKERS if marker in normalized_html),
            "",
        )
        if html_marker:
            signals.append(f"html:{html_marker}")
            score += 3

        if normalized_body and len(normalized_body) <= 3000:
            signals.append(f"short_body:{len(normalized_body)}")
            score += 1

        return score >= 3, signals

    def inspect_loaded_page(self, browser, requested_url, current_url, content_path, html_path,
                            page_html=None):
        """Collect final-navigation status and page-level challenge signals.

        ``page_html`` lets callers that do not persist HTML (for example the
        grouped capture) still reuse the same challenge detection.
        """
        navigation = {}
        try:
            navigation = browser.execute_script(
                """
                const entries = performance.getEntriesByType('navigation');
                const nav = entries.length ? entries[entries.length - 1] : null;
                return {
                    responseStatus: nav && Number.isFinite(nav.responseStatus) ? nav.responseStatus : 0,
                    name: nav && nav.name ? nav.name : window.location.href,
                    title: document.title || '',
                    bodyText: document.body ? (document.body.innerText || '').slice(0, 200000) : '',
                    documentURI: document.documentURI || '',
                    hasErrorPage: !!document.querySelector('#main-frame-error')
                };
                """
            ) or {}
        except Exception as exc:
            self.logger.warning(f"页面状态检查失败: {type(exc).__name__}: {exc}")

        try:
            http_status = int(navigation.get("responseStatus") or 0)
        except (TypeError, ValueError):
            http_status = 0
        response_url = str(navigation.get("name") or current_url or requested_url or "")
        document_uri = str(navigation.get("documentURI") or "")
        # 导航失败的两种落点：
        # 1) Chrome 内置错误页：documentURI 是 chrome-error://chromewebdata/，带 #main-frame-error；
        # 2) 导航被中断后回落到 chrome://new-tab-page 等内部页，正文为 0。
        # 这两类页面 HTML 都有上百 KB、正文几乎没有，只能靠 documentURI 识别。
        error_page = (
            bool(navigation.get("hasErrorPage"))
            or document_uri.startswith("chrome-error://")
            or document_uri.startswith("chrome://")
        )
        title = str(navigation.get("title") or "")
        body_text = str(navigation.get("bodyText") or "")
        saved_text = self._read_page_text(content_path, limit=200_000)
        if not body_text:
            body_text = saved_text
        html = page_html if page_html is not None else self._read_page_text(html_path)
        human_verification, verification_signals = self.detect_human_verification(
            title,
            body_text,
            html,
        )

        failure_reason = ""
        if error_page:
            failure_reason = "navigation_error"
        elif http_status >= 400:
            failure_reason = "http_error"
        elif human_verification:
            failure_reason = "human_verification"

        return {
            "failure_reason": failure_reason,
            "http_status": http_status,
            "response_url": response_url,
            "title": title[:300],
            "human_verification": human_verification,
            "human_verification_signals": verification_signals,
            "text_length": len(body_text),
            "html_length": len(html),
            "saved_text_length": len(saved_text),
            "document_uri": document_uri[:300],
            "navigation_error": error_page,
        }

    def evaluate_content_quality(self, page_validation):
        """识别 HTTP 200 但没有真实正文的软拦截页，返回 (ok, reason, detail)。"""
        text_length = int(page_validation.get("text_length") or 0)
        html_length = int(page_validation.get("html_length") or 0)
        saved_text_length = int(page_validation.get("saved_text_length") or 0)
        if (
            text_length >= self.min_page_text_chars
            or html_length >= self.min_page_html_bytes
        ):
            # 页面有内容，但落盘正文可能只抓到弹层（例如同意墙），按提取失败处理。
            if (
                text_length >= self.min_saved_text_compare_chars
                and saved_text_length * 10 < text_length
            ):
                return (
                    False,
                    "content_truncated",
                    f"text_length={text_length}, saved_text_length={saved_text_length}",
                )
            return True, "", ""

        detail = (
            f"text_length={text_length}<{self.min_page_text_chars}, "
            f"html_length={html_length}<{self.min_page_html_bytes}"
        )
        mime_type = str(page_validation.get("document_mime_type", "") or "")
        if mime_type:
            detail += f", mime_type={mime_type}"
        return False, "empty_page", detail

    @staticmethod
    def is_unhealthy_browser_error(error_text):
        """Return True when further WebDriver calls are likely to hang."""
        text = error_text or ""
        return any(
            marker in text
            for marker in (
                "Timed out receiving message from renderer",
                "TimeoutException",
                "截图失败",
                "首屏截图失败",
                "Page.captureScreenshot",
            )
        )

    def clean_old_files(self, meta_path):
        """清理旧文件"""
        if os.path.exists(meta_path):
            size = os.path.getsize(meta_path)
            if size != 0:
                try:
                    with open(meta_path, "r", encoding="utf-8") as f:
                        old_result = json.load(f)

                    paths_to_delete = [
                        old_result.get("pcap_path"),
                        old_result.get("ssl_key_file_path"),
                        old_result.get("content_path"),
                        old_result.get("html_path"),
                        old_result.get("screenshot_path"),
                    ]

                    for path in paths_to_delete:
                        if path and os.path.exists(path):
                            os.remove(path)
                except Exception as e:
                    self.logger.error(f"删除旧文件失败: {e}")

    def delete_invalid_files(self, pcap_path, ssl_key_file_path, content_path, html_path, screenshot_path):
        """删除不合格的文件"""
        try:
            for path in [pcap_path, ssl_key_file_path, content_path, html_path, screenshot_path]:
                if path and os.path.exists(path):
                    os.remove(path)
        except Exception as e:
            self.logger.error(f"删除不合格文件失败: {e}")

    @staticmethod
    def describe_file(path):
        """Return compact diagnostics for an output file path."""
        info = {
            "path": path or "",
            "exists": False,
            "size": -1,
        }
        if not path:
            return info
        try:
            info["exists"] = os.path.exists(path)
            if info["exists"]:
                info["size"] = os.path.getsize(path)
        except OSError as e:
            info["error"] = f"{type(e).__name__}: {e}"
        return info

    def build_path_diagnostics(self, pcap_path, ssl_key_file_path, content_path, html_path, screenshot_path):
        """Describe task output files before optional cleanup removes them."""
        return {
            "pcap_path": self.describe_file(pcap_path),
            "ssl_key_file_path": self.describe_file(ssl_key_file_path),
            "content_path": self.describe_file(content_path),
            "html_path": self.describe_file(html_path),
            "screenshot_path": self.describe_file(screenshot_path),
        }

    def build_failure_details(self, open_url_error, page_not_found, path_diagnostics):
        """Build reasons that can be written to meta JSON and surfaced by the host."""
        reasons = []
        if page_not_found:
            reasons.append("page_not_found")
        if open_url_error:
            reasons.append(f"open_url_error={open_url_error[:300]}")
        if self._last_pcap_validation_error:
            reasons.append(f"pcap_invalid={self._last_pcap_validation_error[:300]}")
        page_validation = self._last_page_validation
        http_status = page_validation.get("http_status", 0)
        if http_status:
            reasons.append(f"http_status={http_status}")
        response_url = str(page_validation.get("response_url", "") or "")
        if response_url:
            reasons.append(f"response_url={response_url[:300]}")
        verification_signals = page_validation.get("human_verification_signals", [])
        if page_validation.get("human_verification") and verification_signals:
            reasons.append("human_verification=" + ",".join(verification_signals[:6]))
        if page_validation.get("failure_reason") == "empty_page":
            reasons.append(
                "EMPTY_PAGE="
                + str(page_validation.get("content_quality_detail", "") or "")
            )
        if page_validation.get("failure_reason") == "content_truncated":
            reasons.append(
                "CONTENT_TRUNCATED="
                + str(page_validation.get("content_quality_detail", "") or "")
            )
        if page_validation.get("failure_reason") == "navigation_error":
            reasons.append(
                "NAVIGATION_ERROR=document_uri="
                + str(page_validation.get("document_uri", "") or "")
            )

        pcap = path_diagnostics["pcap_path"]
        ssl_key = path_diagnostics["ssl_key_file_path"]
        content = path_diagnostics["content_path"]
        html = path_diagnostics["html_path"]
        screenshot = path_diagnostics["screenshot_path"]

        if not pcap["exists"]:
            reasons.append("pcap_missing")
        elif pcap["size"] <= self.pcap_lowest_size:
            reasons.append(f"pcap_too_small={pcap['size']}<={self.pcap_lowest_size}")

        if not ssl_key["exists"]:
            reasons.append("ssl_key_missing")
        elif ssl_key["size"] <= self.ssl_key_lowest_size:
            reasons.append(f"ssl_key_too_small={ssl_key['size']}<={self.ssl_key_lowest_size}")

        if not content["exists"]:
            reasons.append("content_missing")
        if not html["exists"]:
            reasons.append("html_missing")
        if not screenshot["exists"]:
            reasons.append("screenshot_missing")

        return reasons

    def get_current_log_path(self, container):
        """Return the action log path created by tools.logger.setup_logging()."""
        return os.path.join(os.getcwd(), "logs", f"{datetime.now().strftime('%Y%m%d')}_{container}.log")

    def validate_files(self, pcap_path, ssl_key_file_path, content_path, html_path):
        """
        验证文件是否有效
        子类可覆盖此方法实现自定义验证逻辑

        Returns:
            bool: 文件是否有效
        """
        pcap_exists = bool(pcap_path) and os.path.exists(pcap_path)
        ssl_exists = bool(ssl_key_file_path) and os.path.exists(ssl_key_file_path)
        content_exists = bool(content_path) and os.path.exists(content_path)
        html_exists = bool(html_path) and os.path.exists(html_path)

        if not pcap_exists or not ssl_exists:
            self.logger.info(
                f"基础文件缺失: pcap_exists={pcap_exists}, ssl_key_exists={ssl_exists}, "
                f"content_exists={content_exists}, html_exists={html_exists}"
            )
            return False

        pcap_file_size = os.path.getsize(pcap_path)
        ssl_key_file_size = os.path.getsize(ssl_key_file_path)
        self._last_pcap_validation_error = ""
        pcap_structure_ok = False
        if pcap_file_size > self.pcap_lowest_size:
            pcap_structure_ok, self._last_pcap_validation_error = validate_pcap_structure(
                pcap_path
            )
            if not pcap_structure_ok:
                self.logger.warning(f"pcap结构校验失败: {self._last_pcap_validation_error}")
        pcap_ok = pcap_file_size > self.pcap_lowest_size and pcap_structure_ok
        ssl_ok = ssl_key_file_size > self.ssl_key_lowest_size

        self.logger.info(f"pcap文件大小：{pcap_file_size}，ssl_key文件大小：{ssl_key_file_size}")

        if pcap_ok and ssl_ok and content_exists and html_exists:
            return True

        self.logger.info(
            "校验详情: "
            f"pcap_ok={pcap_ok}({pcap_file_size}>{self.pcap_lowest_size}, "
            f"structure_ok={pcap_structure_ok}), "
            f"ssl_key_ok={ssl_ok}({ssl_key_file_size}>{self.ssl_key_lowest_size}), "
            f"content_exists={content_exists}, html_exists={html_exists}"
        )
        return False

    def check_page_not_found(self, html_path, domain):
        """
        检查页面是否为404
        子类可覆盖此方法实现自定义检测逻辑

        Returns:
            bool: 是否为404页面
        """
        return False

    def write_result(self, meta_path, result):
        """写入结果到meta文件"""
        meta_dir = os.path.dirname(meta_path)
        if not os.path.exists(meta_dir):
            os.makedirs(meta_dir)
        with open(meta_path, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2)

    def start_capture_thread(self, row_id, formatted_time, artifact_label=None):
        """启动抓包线程并等待 tcpdump 就绪。"""
        traffic_thread = threading.Thread(
            target=self.traffic,
            kwargs={
                "index": row_id,
                "formatted_time": formatted_time,
                "artifact_label": artifact_label,
            }
        )
        traffic_thread.start()
        time.sleep(1)
        return traffic_thread

    def start_task(self, payload):
        """
        启动任务的主方法（不含重试逻辑，重试由调用方处理）

        Args:
            payload: 任务参数，包含container, row_id, url, domain
        """
        container = payload["container"]
        row_id = payload["row_id"]
        url = payload["url"]
        self.allowed_domain = payload["domain"]
        self.container_name = container

        # 初始化 logger（使用容器名称区分日志文件）
        if self.logger is None:
            self.logger = setup_logging(container_name=container)
        base_logger = self.logger
        use_task_scoped_logger = self.use_task_scoped_logger()
        if use_task_scoped_logger:
            self.logger = TaskScopedLogger(base_logger)

        # 清理旧文件
        meta_path = os.path.join(_project_root, "meta", f"{container}_last.json")
        self.clean_old_files(meta_path)

        formatted_time = datetime.now().strftime("%Y%m%d_%H_%M_%S")
        artifact_label = str(payload.get("browser_label", "") or "").strip()
        self.kill_browser_processes()
        kill_tcpdump_processes()
        time.sleep(1)

        # 初始化变量
        content_path = ""
        html_path = ""
        screenshot_path = ""
        pcap_path = ""
        current_url = ""
        page_validation = {}
        open_url_error = ""
        ssl_key_file_path = ""
        browser = None
        traffic_thread = None

        try:
            traffic_thread = self.start_capture_thread(row_id, formatted_time, artifact_label)
        except Exception as e:
            open_url_error = repr(e).replace("\n", " ")
            self.logger.error(f"抓包初始化异常: {e}")

        if traffic_thread is not None:
            settle_seconds = max(float(self.get_browser_startup_settle_seconds()), 0.0)
            try:
                self.logger.info(f"创建{self.browser_name}浏览器")
                browser, ssl_key_file_path = self.create_browser_driver(
                    formatted_time,
                    row_id,
                    artifact_label,
                )
                if settle_seconds > 0:
                    self.logger.info(f"等待{self.browser_name}启动稳定 {settle_seconds:.1f} 秒")
                    time.sleep(settle_seconds)
            except Exception as e:
                open_url_error = repr(e).replace("\n", " ")
                self.logger.error(f"浏览器初始化异常: {e}")

        if browser is not None:
            self.logger.info(f"开始访问第{row_id}的词条：{url}")
            skip_browser_quit = False
            try:
                content_path, html_path, screenshot_path, current_url = self.open_and_save_content(
                    browser, url, ssl_key_file_path
                )
                page_validation = self.inspect_loaded_page(
                    browser,
                    url,
                    current_url,
                    content_path,
                    html_path,
                )
                skip_browser_quit = bool(getattr(browser, "_traffic_ingestor_skip_quit", False))
                open_url_error = ""
            except Exception as e:
                open_url_error = repr(e).replace("\n", " ")
                skip_browser_quit = self.is_unhealthy_browser_error(open_url_error)
                self.logger.error(f"open_url_and_save_content 异常: {e}")
                if skip_browser_quit:
                    self.logger.error("open_url_and_save_content 诊断: skipped because browser renderer is unhealthy")
                else:
                    try:
                        diagnostic = build_browser_error_diagnostics(browser, url)
                    except Exception as diag_error:
                        diagnostic = f"collect_diagnostic_failed={type(diag_error).__name__}: {diag_error}"
                    self.logger.error(f"open_url_and_save_content 诊断: {diagnostic}")
            finally:
                if skip_browser_quit:
                    self.logger.warning("跳过 browser.quit()，交由进程兜底清理")
                else:
                    try:
                        browser.quit()
                    except Exception as e:
                        self.logger.warning(f"browser.quit() 异常: {e}")

        self.logger.info("清理浏览器进程(兜底)")
        self.kill_browser_processes()
        browser_cleanup = getattr(browser, "_traffic_ingestor_cleanup", None)
        if callable(browser_cleanup):
            try:
                browser_cleanup()
            except Exception as e:
                self.logger.warning(f"清理浏览器任务临时目录异常: {e}")

        if browser is not None and ssl_key_file_path:
            try:
                ssl_key_file_path = self.finalize_ssl_key_file(browser, ssl_key_file_path)
            except Exception as e:
                open_url_error = repr(e).replace("\n", " ")
                self.logger.error(f"SSL keylog 最终复制异常: {e}")

        # 检查页面是否为404
        page_not_found = self.check_page_not_found(html_path, self.allowed_domain)
        self._last_page_validation = page_validation
        page_failure_reason = str(page_validation.get("failure_reason", "") or "")
        http_status = int(page_validation.get("http_status", 0) or 0)
        if http_status in (404, 410):
            page_not_found = True
        if page_not_found and not page_failure_reason:
            page_failure_reason = "page_not_found"
        if not page_failure_reason and not open_url_error and page_validation:
            content_ok, quality_reason, quality_detail = self.evaluate_content_quality(
                page_validation
            )
            if not content_ok:
                page_failure_reason = quality_reason
                page_validation["failure_reason"] = quality_reason
                page_validation["content_quality_detail"] = quality_detail
        page_rejected = bool(page_failure_reason)

        if traffic_thread is not None:
            if page_rejected or open_url_error:
                self.logger.info("页面采集未成功，跳过等待TCP结束挥手完成")
            else:
                self.logger.info("等待TCP结束挥手完成，耗时60秒")
                time.sleep(60)

            # 关流量收集
            self.logger.info("关流量收集")
            pcap_path = stop_capture()
        else:
            self.logger.info("抓包未启动，跳过停止抓包")

        # 验证文件
        validation_passed = False
        path_diagnostics = self.build_path_diagnostics(
            pcap_path,
            ssl_key_file_path,
            content_path,
            html_path,
            screenshot_path,
        )
        if page_rejected:
            if page_failure_reason == "http_error":
                self.logger.warning(f"HTTP 主文档状态码校验失败: {http_status}")
            elif page_failure_reason == "human_verification":
                signals = page_validation.get("human_verification_signals", [])
                self.logger.warning(f"检测到人机验证页面: {', '.join(signals)}")
            elif page_failure_reason == "empty_page":
                self.logger.warning(
                    "页面正文为空或过短（疑似软拦截）: "
                    f"{page_validation.get('content_quality_detail', '')}"
                )
            elif page_failure_reason == "content_truncated":
                self.logger.warning(
                    "落盘正文远少于页面正文（疑似被弹层/同意墙挡住）: "
                    f"{page_validation.get('content_quality_detail', '')}"
                )
            elif page_failure_reason == "navigation_error":
                self.logger.warning(
                    "浏览器导航失败（Chrome 错误页）: "
                    f"{page_validation.get('document_uri', '')}"
                )
            else:
                self.logger.warning("页面不存在")
        elif self.validate_files(pcap_path, ssl_key_file_path, content_path, html_path) and path_diagnostics["screenshot_path"]["exists"]:
            self.logger.info("数据文件校验通过")
            validation_passed = True
        else:
            self.logger.warning("数据文件校验失败")

        # 校验不通过时按配置决定是否删除失败文件
        if not validation_passed:
            if self.delete_invalid_files_on_fail:
                self.delete_invalid_files(pcap_path, ssl_key_file_path, content_path, html_path, screenshot_path)
            else:
                self.logger.info("数据文件校验失败，按配置保留失败文件")

        # 构建结果
        if validation_passed:
            result = {
                "pcap_path": pcap_path or "",
                "ssl_key_file_path": ssl_key_file_path or "",
                "content_path": content_path or "",
                "html_path": html_path or "",
                "row_id": row_id,
                "screenshot_path": screenshot_path or "",
                "current_url": current_url or "",
                "success": True,
                "page_validation": page_validation,
            }
        else:
            failure_details = self.build_failure_details(open_url_error, page_not_found, path_diagnostics)
            failure_reason = page_failure_reason or "file_validation_failed"
            result = {
                "pcap_path": "",
                "ssl_key_file_path": "",
                "content_path": "",
                "html_path": "",
                "row_id": row_id,
                "screenshot_path": "",
                "current_url": current_url or "",
                "success": False,
                "failure_reason": failure_reason,
                "failure_details": failure_details,
                "attempted_paths": {
                    "pcap_path": pcap_path or "",
                    "ssl_key_file_path": ssl_key_file_path or "",
                    "content_path": content_path or "",
                    "html_path": html_path or "",
                    "screenshot_path": screenshot_path or "",
                },
                "path_diagnostics": path_diagnostics,
                "open_url_error": open_url_error[:1000] if open_url_error else "",
                "log_path": self.get_current_log_path(container),
                "requested_url": url,
                "page_validation": page_validation,
            }
            if page_rejected:
                self.logger.warning(
                    f"页面校验失败，任务失败: row_id={row_id}, reason={failure_reason}"
                )
            else:
                reason_text = f" | {', '.join(failure_details)}" if failure_details else ""
                self.logger.warning(f"文件校验失败，任务失败: row_id={row_id}{reason_text}")

        self.write_result(meta_path, result)

        if validation_passed and use_task_scoped_logger:
            pcap_size = os.path.getsize(pcap_path) if pcap_path and os.path.exists(pcap_path) else -1
            ssl_key_size = os.path.getsize(ssl_key_file_path) if ssl_key_file_path and os.path.exists(ssl_key_file_path) else -1
            self.logger.emit_success_summary(
                f"任务成功: row_id={row_id} | requested_url={url} | current_url={current_url} | "
                f"pcap_size={pcap_size} | ssl_key_size={ssl_key_size}"
            )

        time.sleep(1)
        if use_task_scoped_logger:
            self.logger = base_logger

    @classmethod
    def run_from_argv(cls):
        """从命令行参数运行任务"""
        if len(sys.argv) < 2:
            print("Usage: python action.py '<json_payload>'")
            sys.exit(1)

        payload = json.loads(sys.argv[1])
        action = cls()
        action.start_task(payload)
