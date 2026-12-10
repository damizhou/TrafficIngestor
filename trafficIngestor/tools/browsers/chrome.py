"""基础 Chrome 驱动与采集工具。"""
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.common.exceptions import TimeoutException, WebDriverException
import os
import sys
import base64
import json
import shutil
import subprocess
import re
import tempfile
import time
import math
import queue
import threading
from pathlib import Path
from datetime import datetime
from typing import Optional

# 添加项目根目录到路径
_current_dir: str = os.path.dirname(os.path.abspath(__file__))
_project_root: str = os.path.dirname(os.path.dirname(_current_dir))
if _project_root not in sys.path:
    sys.path.insert(0, _project_root)

from tools.artifact_naming import build_artifact_filename_stem

# JavaScript代码：全选并复制页面内容（模拟 Ctrl+A + Ctrl+C）
JS_SELECT_ALL_AND_COPY_CAPTURE = r"""
function __select_all_and_copy_capture(){
  try {
    const sel = window.getSelection();

    // 备份原选区
    const saved = [];
    for (let i = 0; i < sel.rangeCount; i++) saved.push(sel.getRangeAt(i).cloneRange());

    // 全选整个文档（模拟 Ctrl+A）
    sel.removeAllRanges();
    const range = document.createRange();
    range.selectNodeContents(document.documentElement);
    sel.addRange(range);

    // 获取纯文本（等同于 Ctrl+C 复制后粘贴的效果）
    const plain = sel.toString();

    // 获取 HTML
    const box = document.createElement('div');
    box.appendChild(range.cloneContents());
    const html = box.innerHTML;

    // 恢复选区
    sel.removeAllRanges();
    for (const r of saved) sel.addRange(r);

    return { plain, html };
  } catch(e) {
    return { error: String(e) };
  }
}
"""

# 站点常用 inert 把正文从"可选中内容"里摘出去（例如 CNN 美国站的 CCPA 同意墙）。
# 全选复制依赖可选中性，所以在抓取前先解除 inert，等价于用户点掉弹层后的页面状态。
JS_RELEASE_INERT = r"""
function __release_inert_for_capture(){
  let removed = 0;
  document.querySelectorAll('[inert]').forEach(function (el) {
    el.removeAttribute('inert');
    removed += 1;
  });
  return removed;
}
"""

CHROME_BACKGROUND_BLOCKED_HOSTS = (
    "www.google.com",
    "accounts.google.com",
    "clients2.google.com",
    "android.clients.google.com",
    "mtalk.google.com",
)
# 截图只是留证据，不需要高清：整页截图按 1/4 降采样输出（4K 视口保持不变，
# 高清媒体资源依赖视口本身）。输出像素预算按降采样后的图像计算。
MAX_SCREENSHOT_DEVICE_DIMENSION = 16384
MAX_SCREENSHOT_DEVICE_PIXELS = 8_000_000
SCREENSHOT_CAPTURE_SCALE = 0.25
FULL_PAGE_SCREENSHOT_TIMEOUT_SECS = 300
VIEWPORT_SCREENSHOT_TIMEOUT_SECS = 120
CHROME_VIEWPORT_WIDTH = 3840
CHROME_VIEWPORT_HEIGHT = 2160
CHROME_DEVICE_SCALE_FACTOR = 1.0
# 每次创建驱动时的任务临时目录前缀（profile、TMPDIR 都在其中，quit 时整体删除）。
CHROME_TASK_TMP_PREFIX = "trafficIngestor-ingestor-chrome-task-"

# 页面加载完成后的采集窗口（秒）：期间保持页面活动，用于抓全流量与视频。
POST_LOAD_CAPTURE_WAIT_SECS = 60

def _host_matches_domain(host, domain):
    normalized_host = (host or "").strip(".").lower()
    normalized_domain = (domain or "").strip(".").lower()
    if not normalized_host or not normalized_domain:
        return False
    host_labels = normalized_host.split(".")
    domain_labels = normalized_domain.split(".")
    return (
        normalized_host == normalized_domain
        or normalized_host.endswith(f".{normalized_domain}")
        or normalized_domain.endswith(f".{normalized_host}")
        or (
            len(host_labels) >= 2
            and len(domain_labels) >= 2
            and host_labels[-2:] == domain_labels[-2:]
        )
    )


def get_chrome_background_blocked_hosts(allowed_domain=None):
    """Return Chrome background endpoints blocked at browser startup."""
    return tuple(
        host
        for host in CHROME_BACKGROUND_BLOCKED_HOSTS
        if not _host_matches_domain(host, allowed_domain)
    )


def _env_flag_enabled(name):
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


# 无头 Chrome 的默认 UA 带 "HeadlessChrome/"，部分站点（例如 CNN/Fastly）会把这种
# 客户端判定成爬虫，直接返回 HTTP 200 但正文只有十几字节的空壳响应。默认把 UA 换成
# 标准桌面标识，并用真实版本号重建一致的 Client Hints，避免 UA 与 Sec-CH-UA 矛盾。
DESKTOP_UA_ENV = "CHROME_DESKTOP_UA"


def desktop_user_agent_enabled():
    """CHROME_DESKTOP_UA 未设置时默认开启，显式设为 0/false/no/off 时关闭。"""
    raw_value = os.environ.get(DESKTOP_UA_ENV)
    if raw_value is None or not str(raw_value).strip():
        return True
    return str(raw_value).strip().lower() not in {"0", "false", "no", "off"}


def build_desktop_user_agent(raw_user_agent):
    """去掉 UA 里的 headless 标记，其余部分保持不变。"""
    return str(raw_user_agent or "").replace("HeadlessChrome/", "Chrome/").strip()


# 语言只在这里定义一次，避免三处各写一份后漂移。注意 Chrome 会把
# intl.accept_languages 按逗号切分后原样作为 navigator.languages 暴露出来，
# 所以页面脚本读到的数组就是 "zh-CN,zh;q=0.9" 切分的结果，二者天然一致。
ACCEPT_LANGUAGE_HEADER = "zh-CN,zh;q=0.9"
ACCEPT_LANGUAGES_PREF = ACCEPT_LANGUAGE_HEADER
LANG_PRIMARY = "zh-CN"
NAVIGATOR_LANGUAGES = [item.strip()
                       for item in ACCEPT_LANGUAGE_HEADER.split(",") if item.strip()]

# CDP 注入的反检测脚本。每个属性单独 try/catch：navigator.webdriver 的可配置性
# 随 Chrome 版本变化，一次 defineProperty 抛错会让整段脚本中断（之前就是这样，
# 结果 navigator.webdriver 一直是 true，等于没做伪装）。
STEALTH_INIT_SCRIPT_TEMPLATE = """
(() => {
  const descriptors = {
    webdriver: {get: () => undefined},
    language: {get: () => __LANG__},
    languages: {get: () => __LANGUAGES__},
  };
  for (const [key, descriptor] of Object.entries(descriptors)) {
    try {
      Object.defineProperty(Navigator.prototype, key,
        Object.assign({configurable: true}, descriptor));
    } catch (e) {}
  }
})();
""".strip()


def build_stealth_init_script():
    """把语言常量注入脚本模板，保证 JS 侧与请求头/浏览器设置同源。"""
    return (STEALTH_INIT_SCRIPT_TEMPLATE
            .replace("__LANG__", json.dumps(LANG_PRIMARY))
            .replace("__LANGUAGES__", json.dumps(NAVIGATOR_LANGUAGES)))


def install_stealth_script(browser, logger=None):
    """注入反检测脚本，返回 CDP 分配的 identifier（失败返回 None）。

    Page 域必须先启用，否则 addScriptToEvaluateOnNewDocument 即使成功也不会
    作用到后续文档上；两条命令都要检查返回值，不能静默失败。
    """
    try:
        browser.execute_cdp_cmd("Page.enable", {})
    except Exception as e:
        _log_driver_warning(
            logger, f"Page.enable 失败，反检测脚本可能不生效: {type(e).__name__}: {e}")

    try:
        result = browser.execute_cdp_cmd(
            "Page.addScriptToEvaluateOnNewDocument",
            {"source": build_stealth_init_script()})
    except Exception as e:
        _log_driver_warning(logger, f"反检测脚本注入失败: {type(e).__name__}: {e}")
        return None

    identifier = (result or {}).get("identifier")
    if not identifier:
        _log_driver_warning(logger, "反检测脚本注入未返回 identifier，可能未生效")
    return identifier


def verify_stealth_script(browser, logger=None):
    """在 about:blank 上回读 navigator.webdriver，确认注入确实生效。"""
    try:
        browser.execute_cdp_cmd("Page.navigate", {"url": "about:blank"})
        webdriver_flag = browser.execute_script("return navigator.webdriver;")
        languages = browser.execute_script("return navigator.languages;")
    except Exception as e:
        _log_driver_warning(logger, f"反检测脚本自检失败: {type(e).__name__}: {e}")
        return False
    if webdriver_flag not in (None, False):
        _log_driver_warning(logger, f"反检测脚本未生效: navigator.webdriver={webdriver_flag!r}")
        return False
    if logger is not None:
        logger.info(f"反检测脚本已生效: navigator.webdriver 已隐藏, languages={languages}")
    return True


def build_static_user_agent_metadata(product):
    """用 Chrome 真实版本构造与桌面 Chrome 一致的 UA-CH 元数据。"""
    full_version = str(product or "").split("/", 1)[-1].strip()
    major_version = full_version.split(".")[0] if full_version else ""
    if not major_version:
        return {}
    return {
        "brands": [
            {"brand": "Google Chrome", "version": major_version},
            {"brand": "Not_A Brand", "version": "8"},
            {"brand": "Chromium", "version": major_version},
        ],
        "fullVersionList": [
            {"brand": "Google Chrome", "version": full_version},
            {"brand": "Not_A Brand", "version": "8.0.0.0"},
            {"brand": "Chromium", "version": full_version},
        ],
        "fullVersion": full_version,
        "platform": "Linux",
        "platformVersion": "",
        "architecture": "x86",
        "bitness": "64",
        "model": "",
        "mobile": False,
        "wow64": False,
        "formFactors": ["Desktop"],
    }


def apply_desktop_user_agent(browser, logger=None):
    """把 headless UA 换成桌面标识；UA 与 Client Hints 必须同时改，否则更可疑。"""
    if not desktop_user_agent_enabled():
        return

    try:
        info = browser.execute_cdp_cmd("Browser.getVersion", {}) or {}
        raw_user_agent = str(info.get("userAgent", "") or "")
        desktop_user_agent = build_desktop_user_agent(raw_user_agent)
        if not desktop_user_agent or desktop_user_agent == raw_user_agent:
            return

        params = {"userAgent": desktop_user_agent}
        metadata = build_static_user_agent_metadata(info.get("product", ""))
        if metadata:
            params["userAgentMetadata"] = metadata
        browser.execute_cdp_cmd("Emulation.setUserAgentOverride", params)
        if logger is not None:
            logger.info(f"Chrome UA 已覆盖为桌面标识: {desktop_user_agent}")
    except Exception as e:
        _log_driver_warning(
            logger,
            f"Chrome UA 覆盖失败，继续使用默认 UA: {type(e).__name__}: {e}",
        )


INERT_RELEASE_ENV = "CHROME_RELEASE_INERT"


def inert_release_enabled():
    """CHROME_RELEASE_INERT 未设置时默认开启，显式设为 0/false/no/off 时关闭。"""
    raw_value = os.environ.get(INERT_RELEASE_ENV)
    if raw_value is None or not str(raw_value).strip():
        return True
    return str(raw_value).strip().lower() not in {"0", "false", "no", "off"}


def release_inert_content(driver, logger=None):
    """解除页面上的 inert 标记，让被弹层挡住的正文重新进入可选中内容。"""
    if not inert_release_enabled():
        return 0

    try:
        removed = driver.execute_script(
            JS_RELEASE_INERT + "\nreturn __release_inert_for_capture();"
        )
        removed = int(removed or 0)
    except Exception as e:
        _log_driver_warning(
            logger,
            f"解除 inert 失败，按原样抓取: {type(e).__name__}: {e}",
        )
        return 0

    if removed and logger is not None:
        logger.info(f"已解除 inert 元素 {removed} 个（恢复正文可选中）")
    return removed


def _normalize_hosts(hosts):
    normalized_hosts = []
    seen = set()
    for host in hosts or ():
        normalized_host = str(host).strip().strip(".").lower()
        if not normalized_host or "/" in normalized_host or normalized_host in seen:
            continue
        seen.add(normalized_host)
        normalized_hosts.append(normalized_host)
    return tuple(normalized_hosts)


def _build_host_resolver_rules(blocked_hosts):
    return ",".join(
        f"MAP {host} ^NOTFOUND"
        for host in _normalize_hosts(blocked_hosts)
    )


def _build_blocked_url_patterns(blocked_hosts):
    return [
        f"*://{host}/*"
        for host in _normalize_hosts(blocked_hosts)
    ]


def _log_driver_warning(logger, message):
    if logger:
        logger.warning(message)
    else:
        print(message)


class ChromeDriverFactory:
    """创建基础 Chrome 采集驱动。"""

    DISABLED_FEATURES = (
        "AsyncDns",
        "AutofillServerCommunication",
        "MediaRouter",
        "OptimizationHints",
    )

    def build_managed_policy(self):
        return {
            "AutofillAddressEnabled": False,
            "AutofillCreditCardEnabled": False,
            "BackgroundModeEnabled": False,
            "BrowserSignin": 0,
            "ComponentUpdatesEnabled": False,
            "DefaultNotificationsSetting": 2,
            "DnsOverHttpsMode": "off",
            "MetricsReportingEnabled": False,
            "NetworkPredictionOptions": 2,
            "PasswordManagerEnabled": False,
            "PaymentMethodQueryEnabled": False,
            "SafeBrowsingProtectionLevel": 0,
            "SearchSuggestEnabled": False,
            "SyncDisabled": True,
            "TranslateEnabled": False,
            "UrlKeyedAnonymizedDataCollectionEnabled": False,
        }

    def build_profile_local_state(self):
        return {
            "background_mode": {"enabled": False},
            "browser": {"enabled_labs_experiments": []},
            "dns_over_https": {"mode": "off"},
            "signin": {"allowed": False},
        }

    def get_disabled_features(self, context):
        return self.DISABLED_FEATURES

    def get_startup_arguments(self, context):
        return ()

    def get_feature_arguments(self, context):
        return ()

    def configure_created_driver(self, browser, task_name, context):
        """在首次导航前设置固定的4K桌面虚拟视口。"""
        browser.execute_cdp_cmd("Emulation.setDeviceMetricsOverride", {
            "mobile": False,
            "width": CHROME_VIEWPORT_WIDTH,
            "height": CHROME_VIEWPORT_HEIGHT,
            "deviceScaleFactor": CHROME_DEVICE_SCALE_FACTOR,
            "screenOrientation": {"type": "landscapePrimary", "angle": 0},
        })

    def create_driver(self, task_name=None, formatted_time=None, parsers=None,
                      enable_ssl_key_log=True, data_base_dir=None,
                      proxy_server=None, proxy_bypass_list=None, logger=None,
                      blocked_hosts=None, chrome_binary_path=None,
                      chromedriver_path=None, artifact_label=None, context=None):
        return _create_chrome_driver(
            self,
            task_name=task_name,
            formatted_time=formatted_time,
            parsers=parsers,
            enable_ssl_key_log=enable_ssl_key_log,
            data_base_dir=data_base_dir,
            proxy_server=proxy_server,
            proxy_bypass_list=proxy_bypass_list,
            logger=logger,
            blocked_hosts=blocked_hosts,
            chrome_binary_path=chrome_binary_path,
            chromedriver_path=chromedriver_path,
            artifact_label=artifact_label,
            context=context,
        )


_FACTORY = ChromeDriverFactory()


def create_chrome_driver(task_name=None, formatted_time=None, parsers=None,
                         enable_ssl_key_log=True, data_base_dir=None,
                         proxy_server=None, proxy_bypass_list=None, logger=None,
                         blocked_hosts=None, chrome_binary_path=None,
                         chromedriver_path=None, artifact_label=None):
    return _FACTORY.create_driver(
        task_name=task_name,
        formatted_time=formatted_time,
        parsers=parsers,
        enable_ssl_key_log=enable_ssl_key_log,
        data_base_dir=data_base_dir,
        proxy_server=proxy_server,
        proxy_bypass_list=proxy_bypass_list,
        logger=logger,
        blocked_hosts=blocked_hosts,
        chrome_binary_path=chrome_binary_path,
        chromedriver_path=chromedriver_path,
        artifact_label=artifact_label,
    )


def _install_chrome_managed_policy(policy, logger=None):
    """在容器内写入 Chrome policy，尽量从源头关闭后台联网服务。"""
    if not is_docker():
        return

    policy_path = Path("/etc/opt/chrome/policies/managed/trafficIngestor-ingestor-disable-background.json")
    content = json.dumps(policy, ensure_ascii=False, indent=2, sort_keys=True) + "\n"

    try:
        policy_path.parent.mkdir(parents=True, exist_ok=True)
        if policy_path.exists() and policy_path.read_text(encoding="utf-8") == content:
            return
        policy_path.write_text(content, encoding="utf-8")
    except OSError as e:
        _log_driver_warning(logger, f"写入 Chrome 后台联网禁用 policy 失败: {e}")


def _create_chrome_task_tmp_dir():
    return tempfile.mkdtemp(prefix=CHROME_TASK_TMP_PREFIX)


def _create_chrome_profile_dir(local_state, logger=None, task_tmp_dir=None):
    """为每次采集创建干净 profile，避免复用状态触发账号/同步/推送后台服务。"""
    profile_dir = tempfile.mkdtemp(
        prefix="trafficIngestor-ingestor-chrome-profile-",
        dir=task_tmp_dir,
    )
    try:
        Path(profile_dir, "Local State").write_text(
            json.dumps(local_state, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
    except OSError as e:
        _log_driver_warning(logger, f"写入 Chrome 临时 profile Local State 失败: {e}")
    return profile_dir


def _remove_chrome_task_tmp_dir(task_tmp_dir):
    if task_tmp_dir:
        shutil.rmtree(task_tmp_dir, ignore_errors=True)


def _set_chrome_task_tmp_env(task_tmp_dir):
    previous_env = {
        name: os.environ.get(name)
        for name in ("TMPDIR", "TMP", "TEMP")
    }
    for name in previous_env:
        os.environ[name] = task_tmp_dir
    return previous_env


def _restore_chrome_task_tmp_env(previous_env):
    for name, value in previous_env.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value


def _remove_chrome_crash_reports():
    if not is_docker():
        return
    shutil.rmtree(
        "/root/.config/google-chrome/Crash Reports",
        ignore_errors=True,
    )


def _attach_chrome_cleanup(browser, task_tmp_dir, previous_env):
    cleaned = False

    def cleanup():
        nonlocal cleaned
        if cleaned:
            return
        cleaned = True
        _restore_chrome_task_tmp_env(previous_env)
        _remove_chrome_task_tmp_dir(task_tmp_dir)
        _remove_chrome_crash_reports()

    original_quit = browser.quit

    def quit_and_cleanup():
        try:
            return original_quit()
        finally:
            cleanup()

    browser.quit = quit_and_cleanup
    browser._traffic_ingestor_cleanup = cleanup
    return browser


def is_docker():
    """检测是否在Docker环境中运行"""
    # 检查cgroup文件
    try:
        with open('/proc/1/cgroup', 'r') as f:
            for line in f:
                if 'docker' in line or 'kubepods' in line:
                    return True
    except FileNotFoundError:
        pass

    # 检查环境变量
    if os.path.exists('/.dockerenv'):
        return True

    return False


def _create_chrome_driver(factory, task_name=None, formatted_time=None, parsers=None,
                          enable_ssl_key_log=True, data_base_dir=None,
                          proxy_server=None, proxy_bypass_list=None, logger=None,
                          blocked_hosts=None, chrome_binary_path=None,
                          chromedriver_path=None, artifact_label=None, context=None):
    """
    创建Chrome浏览器驱动

    Args:
        task_name: 任务名称，用于生成文件名
        formatted_time: 格式化的时间字符串
        parsers: 解析器名称/前缀
        enable_ssl_key_log: 是否启用SSL密钥日志（默认True）
        data_base_dir: 数据基础目录，默认为项目根目录下的相对路径
        proxy_server: 可选的浏览器代理地址，如 http://127.0.0.1:7890
        proxy_bypass_list: 可选的代理绕过列表，如 127.0.0.1;localhost

    Returns:
        browser: WebDriver实例
        ssl_key_file_path: SSL密钥日志文件路径（如果启用）
    """
    context = dict(context or {})

    # 确定数据基础目录（使用相对路径）
    if data_base_dir is None:
        data_base_dir = _project_root

    ssl_key_file_path = None
    raw_ssl_key_file_path = None

    if enable_ssl_key_log and task_name and formatted_time:
        current_time = datetime.now()
        current_data = current_time.strftime("%Y%m%d")
        ssl_key_dir = os.path.join(data_base_dir, "ssl_key", current_data)
        raw_ssl_key_dir = os.path.join(data_base_dir, "ssl_key_tmp", current_data)
        os.makedirs(ssl_key_dir, exist_ok=True)
        os.makedirs(raw_ssl_key_dir, exist_ok=True)

        filename_stem = build_artifact_filename_stem(
            parsers,
            formatted_time,
            task_name,
            artifact_label=artifact_label,
        )
        ssl_key_filename = f"{filename_stem}_ssl_key.log"
        ssl_key_file_path = os.path.join(ssl_key_dir, ssl_key_filename)
        raw_ssl_key_file_path = os.path.join(raw_ssl_key_dir, ssl_key_filename)

    # 在当前目录中创建download文件夹
    download_folder = os.path.join(os.getcwd(), 'download')
    os.makedirs(download_folder, exist_ok=True)

    os.environ["SE_OFFLINE"] = "true"
    _install_chrome_managed_policy(factory.build_managed_policy(), logger)
    chrome_task_tmp_dir = _create_chrome_task_tmp_dir()
    try:
        chrome_profile_dir = _create_chrome_profile_dir(
            factory.build_profile_local_state(),
            logger,
            task_tmp_dir=chrome_task_tmp_dir,
        )
    except Exception:
        _remove_chrome_task_tmp_dir(chrome_task_tmp_dir)
        raise
    if blocked_hosts is None:
        blocked_hosts = (
            get_chrome_background_blocked_hosts(task_name)
            if _env_flag_enabled("CHROME_BACKGROUND_BLOCK_HOSTS")
            else ()
        )
    normalized_blocked_hosts = _normalize_hosts(blocked_hosts)

    _DISABLED_CHROME_FEATURES = ",".join(factory.get_disabled_features(context))

    # 创建 ChromeOptions 实例
    chrome_options = Options()

    # Docker环境设置
    resolved_chrome_binary_path = chrome_binary_path
    if resolved_chrome_binary_path is None and is_docker():
        resolved_chrome_binary_path = "/usr/bin/google-chrome"
    if resolved_chrome_binary_path:
        chrome_options.binary_location = resolved_chrome_binary_path

    chrome_options.add_argument('--headless=new')  # 无界面模式
    chrome_options.add_argument(f"--user-data-dir={chrome_profile_dir}")
    chrome_options.add_argument(
        f"--window-size={CHROME_VIEWPORT_WIDTH},{CHROME_VIEWPORT_HEIGHT}"
    )
    chrome_options.add_argument("--disable-gpu")  # 禁用 GPU 加速
    chrome_options.add_argument(f"--disable-features={_DISABLED_CHROME_FEATURES}")  # 降低后台服务联网
    chrome_options.add_argument("--no-sandbox")  # 禁用沙盒
    chrome_options.add_argument("--disable-dev-shm-usage")  # 限制使用/dev/shm
    chrome_options.add_argument("--mute-audio")
    chrome_options.add_argument("--disable-notifications")
    chrome_options.add_argument("--disable-breakpad")
    chrome_options.add_argument("--disable-component-extensions-with-background-pages")
    chrome_options.add_argument("--disable-component-update")
    chrome_options.add_argument("--disable-crash-reporter")
    chrome_options.add_argument("--disable-default-apps")
    chrome_options.add_argument("--disable-domain-reliability")
    chrome_options.add_argument("--disable-extensions")  # 禁用扩展
    chrome_options.add_argument("--disable-print-preview")
    chrome_options.add_argument("--disable-software-rasterizer")  # 禁用软件光栅化
    chrome_options.add_argument("--disable-sync")
    chrome_options.add_argument("--autoplay-policy=no-user-gesture-required")  # 允许自动播放
    chrome_options.add_argument(f"--lang={LANG_PRIMARY}")  # 启动语言
    chrome_options.add_argument("--disable-background-networking")  # 降低背景"噪音"联网
    chrome_options.add_argument("--metrics-recording-only")
    for argument in factory.get_startup_arguments(context):
        chrome_options.add_argument(argument)
    chrome_options.add_argument("--no-first-run")
    chrome_options.add_argument("--no-default-browser-check")
    chrome_options.add_argument("--no-pings")
    chrome_options.add_argument("--homepage=about:blank")
    for argument in factory.get_feature_arguments(context):
        chrome_options.add_argument(argument)
    if proxy_server:
        chrome_options.add_argument(f"--proxy-server={proxy_server}")
    if proxy_bypass_list:
        chrome_options.add_argument(f"--proxy-bypass-list={proxy_bypass_list}")
    if normalized_blocked_hosts:
        chrome_options.add_argument(
            f"--host-resolver-rules={_build_host_resolver_rules(normalized_blocked_hosts)}"
        )

    # SSL密钥日志
    if ssl_key_file_path:
        chrome_options.add_argument(f"--ssl-key-log-file={raw_ssl_key_file_path or ssl_key_file_path}")

    # 设置实验性首选项
    prefs = {
        "alternate_error_pages.enabled": False,
        "autofill.credit_card_enabled": False,
        "autofill.profile_enabled": False,
        "profile.default_content_settings.popups": 0,
        "credentials_enable_service": False,  # 禁用密码管理器弹窗
        "dns_prefetching.enabled": False,
        "profile.password_manager_enabled": False,  # 禁用密码管理器
        "profile.password_manager_leak_detection": False,
        "download.default_directory": download_folder,  # 默认下载目录
        "download.prompt_for_download": False,  # 不提示下载
        "download.directory_upgrade": True,  # 升级下载目录
        "net.network_prediction_options": 2,
        "safebrowsing.disable_download_protection": True,
        "safebrowsing.enabled": False,
        "signin.allowed_on_next_startup": False,
        "translate.enabled": False,
        "intl.accept_languages": ACCEPT_LANGUAGES_PREF,  # 首选语言（navigator.languages 同源）
    }
    chrome_options.add_experimental_option("prefs", prefs)

    # 启用性能日志记录
    chrome_options.set_capability("goog:loggingPrefs", {"performance": "ALL"})

    # 创建 WebDriver 实例
    service_executable_path = chromedriver_path
    if service_executable_path is None and is_docker():
        service_executable_path = "/usr/local/bin/chromedriver"
    if service_executable_path:
        service = Service(executable_path=service_executable_path)
    else:
        service = Service()

    previous_tmp_env = _set_chrome_task_tmp_env(chrome_task_tmp_dir)
    browser = None
    try:
        browser = webdriver.Chrome(service=service, options=chrome_options)
        factory.configure_created_driver(browser, task_name, context)
    except Exception:
        if browser is not None:
            try:
                browser.quit()
            except Exception:
                pass
        _restore_chrome_task_tmp_env(previous_tmp_env)
        _remove_chrome_task_tmp_dir(chrome_task_tmp_dir)
        _remove_chrome_crash_reports()
        raise
    _attach_chrome_cleanup(browser, chrome_task_tmp_dir, previous_tmp_env)
    try:
        browser.execute_cdp_cmd('Network.enable', {})
        if normalized_blocked_hosts:
            try:
                browser.execute_cdp_cmd(
                    'Network.setBlockedURLs',
                    {'urls': _build_blocked_url_patterns(normalized_blocked_hosts)}
                )
            except Exception as e:
                _log_driver_warning(logger, f"设置 Chrome URL 拦截规则失败: {e}")
        browser.execute_cdp_cmd(
            'Network.setExtraHTTPHeaders',
            {'headers': {'Accept-Language': ACCEPT_LANGUAGE_HEADER}})
        install_stealth_script(browser, logger)
    except Exception:
        try:
            browser.quit()
        except Exception:
            pass
        raise

    # 首次导航前统一替换 UA，避免站点按 "HeadlessChrome" 判定爬虫。
    apply_desktop_user_agent(browser, logger)
    # 自检：反检测脚本没挂上时页面会看到 navigator.webdriver=true，站点直接 403，
    # 而现象看起来像"站点封 IP"，排查成本很高，所以这里回读一次并打日志。
    verify_stealth_script(browser, logger)

    if ssl_key_file_path:
        browser._traffic_ingestor_ssl_key_source_path = raw_ssl_key_file_path or ssl_key_file_path
        browser._traffic_ingestor_ssl_key_final_path = ssl_key_file_path
        return browser, ssl_key_file_path
    return browser


def _safe_driver_value(getter):
    try:
        return getter(), None
    except Exception as e:
        return None, f"{type(e).__name__}: {str(e).splitlines()[0]}"


def _parse_performance_entries(perf_entries):
    request_meta = {}
    responses = []
    failures = []
    loading_finished_count = 0

    for entry in perf_entries or ():
        try:
            message = json.loads(entry["message"]).get("message", {})
        except Exception:
            continue

        method = message.get("method")
        params = message.get("params", {})
        request_id = params.get("requestId")

        if method == "Network.requestWillBeSent" and request_id:
            request = params.get("request", {})
            request_meta[request_id] = {
                "url": request.get("url", ""),
                "method": request.get("method", ""),
            }
        elif method == "Network.responseReceived" and request_id:
            response = params.get("response", {})
            meta = request_meta.get(request_id, {})
            responses.append({
                "url": meta.get("url", "") or response.get("url", ""),
                "method": meta.get("method", ""),
                "type": params.get("type", ""),
                "status": response.get("status", ""),
                "mimeType": response.get("mimeType", ""),
                "protocol": response.get("protocol", ""),
                "remoteIPAddress": response.get("remoteIPAddress", ""),
                "fromDiskCache": response.get("fromDiskCache", False),
                "fromServiceWorker": response.get("fromServiceWorker", False),
            })
        elif method == "Network.loadingFailed":
            meta = request_meta.get(request_id, {})
            failures.append({
                "url": meta.get("url", ""),
                "method": meta.get("method", ""),
                "type": params.get("type", ""),
                "errorText": params.get("errorText", ""),
                "canceled": params.get("canceled", False),
                "blockedReason": params.get("blockedReason", ""),
            })
        elif method == "Network.loadingFinished":
            loading_finished_count += 1

    return responses, failures, loading_finished_count


def build_performance_log_summary(perf_entries, requested_url="", max_events=5):
    responses, failures, loading_finished_count = _parse_performance_entries(perf_entries)
    summary = {
        "response_count": len(responses),
        "loading_finished_count": loading_finished_count,
        "failure_count": len(failures),
    }

    document_responses = [item for item in responses if item.get("type") == "Document"]
    if requested_url:
        matched_document_responses = [
            item for item in document_responses
            if item.get("url") == requested_url
        ]
        if matched_document_responses:
            document_responses = matched_document_responses
    if document_responses:
        summary["document_responses"] = document_responses[-max_events:]

    http_error_responses = []
    for item in responses:
        status = item.get("status")
        try:
            status_code = int(status)
        except (TypeError, ValueError):
            continue
        if status_code >= 400:
            http_error_responses.append(item)
    if http_error_responses:
        summary["http_error_responses"] = http_error_responses[-max_events:]

    if failures:
        summary["network_failures"] = failures[-max_events:]

    return summary


def get_driver_performance_log_summary(driver, requested_url="", max_events=5):
    perf_entries, perf_err = _safe_driver_value(lambda: driver.get_log("performance"))
    if perf_entries is None:
        return {"performance_log_error": perf_err} if perf_err else {}
    return build_performance_log_summary(
        perf_entries,
        requested_url=requested_url,
        max_events=max_events,
    )


def get_main_document_response(driver, requested_url="", current_url=""):
    """Return the final main-document response from Chromium performance logs."""
    perf_entries = driver.get_log("performance")
    responses, _, _ = _parse_performance_entries(perf_entries)
    document_responses = [item for item in responses if item.get("type") == "Document"]
    if not document_responses:
        return {}

    for target_url in (current_url, requested_url):
        if not target_url:
            continue
        matched = [item for item in document_responses if item.get("url") == target_url]
        if matched:
            return matched[-1]
    return document_responses[-1]


def build_browser_error_diagnostics(driver, requested_url, max_events=3):
    """构建导航失败时的浏览器诊断信息。"""
    details = [f"requested_url={requested_url}"]

    current_url, current_url_err = _safe_driver_value(lambda: driver.current_url)
    if current_url:
        details.append(f"current_url={current_url}")
    elif current_url_err:
        details.append(f"current_url_error={current_url_err}")

    title, title_err = _safe_driver_value(lambda: driver.title)
    if title:
        details.append(f"title={title[:120]!r}")
    elif title_err:
        details.append(f"title_error={title_err}")

    ready_state, ready_state_err = _safe_driver_value(
        lambda: driver.execute_script("return document.readyState")
    )
    if ready_state:
        details.append(f"ready_state={ready_state}")
    elif ready_state_err:
        details.append(f"ready_state_error={ready_state_err}")

    body_excerpt, body_excerpt_err = _safe_driver_value(
        lambda: driver.execute_script(
            "return document.body ? (document.body.innerText || '').slice(0, 300) : ''"
        )
    )
    if body_excerpt:
        body_excerpt = " ".join(str(body_excerpt).split())
        details.append(f"body_excerpt={body_excerpt[:200]!r}")
    elif body_excerpt_err:
        details.append(f"body_excerpt_error={body_excerpt_err}")

    perf_entries, perf_err = _safe_driver_value(lambda: driver.get_log("performance"))
    if perf_entries is not None:
        perf_summary = build_performance_log_summary(
            perf_entries,
            requested_url=requested_url,
            max_events=max_events,
        )
        if perf_summary:
            details.append(
                "performance_summary="
                + json.dumps(perf_summary, ensure_ascii=False, separators=(",", ":"))
            )
    elif perf_err:
        details.append(f"performance_log_error={perf_err}")

    return " | ".join(details)


def _log_warning(logger, message):
    if logger is not None:
        logger.warning(message)


def _mark_driver_skip_quit(driver):
    try:
        driver._traffic_ingestor_skip_quit = True
    except Exception:
        pass


def _call_with_worker_timeout(timeout_secs, timeout_message, func):
    if not timeout_secs:
        return func()

    result_queue = queue.Queue(maxsize=1)

    def _run():
        try:
            result_queue.put(("result", func()))
        except Exception as e:
            result_queue.put(("error", e))

    worker = threading.Thread(target=_run, daemon=True)
    worker.start()
    worker.join(timeout_secs)
    if worker.is_alive():
        raise TimeoutError(timeout_message)

    kind, value = result_queue.get_nowait()
    if kind == "error":
        raise value
    return value


def _stop_page_loading(driver, logger, reason):
    try:
        driver.execute_script("window.stop();")
    except Exception as e:
        _log_warning(logger, f"{reason}后停止页面加载失败: {type(e).__name__}: {e}")


def _load_url_and_wait(driver, url, wait_secs, logger):
    page_load_timeout = max(int(wait_secs or 0), 60)
    page_loaded = True
    try:
        driver.set_page_load_timeout(page_load_timeout)
    except Exception as e:
        _log_warning(logger, f"设置页面加载超时失败: {type(e).__name__}: {e}")

    try:
        driver.get(url)
    except TimeoutException as e:
        page_loaded = False
        _log_warning(
            logger,
            f"页面加载超过{page_load_timeout}秒，停止加载并继续保存已加载内容: {type(e).__name__}: {e}",
        )
        _stop_page_loading(driver, logger, "页面加载超时")
    except WebDriverException as e:
        if "Timed out receiving message from renderer" not in str(e):
            raise
        page_loaded = False
        _log_warning(
            logger,
            f"渲染进程响应超时，停止加载并继续保存已加载内容: {type(e).__name__}: {e}",
        )
        _stop_page_loading(driver, logger, "渲染进程响应超时")

    try:
        WebDriverWait(driver, wait_secs).until(
            lambda d: d.execute_script("return document.readyState") == "complete"
        )
    except TimeoutException:
        try:
            ready_state = driver.execute_script("return document.readyState")
        except Exception as e:
            ready_state = f"unknown({type(e).__name__}: {e})"
        _log_warning(
            logger,
            f"页面readyState等待超过{wait_secs}秒，当前状态={ready_state}，停止加载并继续保存已加载内容",
        )
        _stop_page_loading(driver, logger, "页面readyState等待超时")
        page_loaded = False

    return page_loaded


def _save_selenium_viewport_screenshot(driver, viewport_tmp_path, screenshot_path, logger):
    try:
        saved = _call_with_worker_timeout(
            VIEWPORT_SCREENSHOT_TIMEOUT_SECS,
            f"Selenium首屏截图超过{VIEWPORT_SCREENSHOT_TIMEOUT_SECS}秒",
            lambda: driver.save_screenshot(viewport_tmp_path),
        )
        if (
            saved
            and os.path.exists(viewport_tmp_path)
            and os.path.getsize(viewport_tmp_path) > 0
        ):
            os.replace(viewport_tmp_path, screenshot_path)
            return True
        _log_warning(logger, "Selenium首屏截图失败: driver.save_screenshot returned False")
    except Exception as selenium_viewport_error:
        if isinstance(selenium_viewport_error, TimeoutError):
            _mark_driver_skip_quit(driver)
        _log_warning(
            logger,
            f"Selenium首屏截图失败: {type(selenium_viewport_error).__name__}: {selenium_viewport_error}",
        )
    finally:
        try:
            if os.path.exists(viewport_tmp_path):
                os.remove(viewport_tmp_path)
        except OSError as e:
            _log_warning(logger, f"删除临时视口截图失败: {viewport_tmp_path} -> {e}")

    return False


def _save_screenshot_with_fallback(driver, screenshot_path, logger, prefer_full_page=True):
    viewport_tmp_path = f"{screenshot_path}.viewport.tmp"
    full_page_tmp_path = f"{screenshot_path}.full.tmp"

    if prefer_full_page:
        try:
            _call_with_worker_timeout(
                FULL_PAGE_SCREENSHOT_TIMEOUT_SECS,
                f"整页截图超过{FULL_PAGE_SCREENSHOT_TIMEOUT_SECS}秒",
                lambda: screenshot_full_page(
                    driver,
                    Path(full_page_tmp_path),
                    dpr=CHROME_DEVICE_SCALE_FACTOR,
                    logger=logger,
                ),
            )
            if os.path.exists(full_page_tmp_path) and os.path.getsize(full_page_tmp_path) > 0:
                os.replace(full_page_tmp_path, screenshot_path)
                return True
            _log_warning(logger, "整页截图失败: Page.captureScreenshot returned empty file")
        except Exception as full_page_error:
            if isinstance(full_page_error, TimeoutError):
                _mark_driver_skip_quit(driver)
                _log_warning(logger, f"整页截图失败: {type(full_page_error).__name__}: {full_page_error}")
                return False
            _log_warning(
                logger,
                f"整页截图失败，尝试首屏兜底: {type(full_page_error).__name__}: {full_page_error}",
            )
        finally:
            try:
                if os.path.exists(full_page_tmp_path):
                    os.remove(full_page_tmp_path)
            except OSError as e:
                _log_warning(logger, f"删除临时整页截图失败: {full_page_tmp_path} -> {e}")
    else:
        _log_warning(logger, "页面加载未完整完成，跳过CDP截图，直接尝试Selenium首屏截图")

    if _save_selenium_viewport_screenshot(driver, viewport_tmp_path, screenshot_path, logger):
        return True

    _mark_driver_skip_quit(driver)
    _log_warning(logger, "截图保存失败，任务将按截图缺失处理")
    return False


class ChromeAction:
    """Chrome 采集动作基类：加载页面、保存内容与截图。

    站点相关的额外处理（例如 consent 弹层、视频起播）由子类覆写
    after_page_load 扩展，基类保持纯采集逻辑。
    """

    POST_LOAD_CAPTURE_WAIT_SECS = POST_LOAD_CAPTURE_WAIT_SECS

    def after_page_load(self, driver, logger=None):
        """页面加载完成后的扩展点，基类不做事。"""
        return None

    def open_url_and_save_content(self, driver, url, ssl_key_file_path, wait_secs=8,
                                  save_screenshot=True, data_base_dir=None, logger=None):
        """
        打开URL并保存内容

        Args:
            driver: WebDriver实例
            url: 要访问的URL
            ssl_key_file_path: SSL密钥日志文件路径
            wait_secs: 等待页面加载的超时时间
            save_screenshot: 是否保存截图
            data_base_dir: 数据基础目录

        Returns:
            content_path: 文本内容文件路径
            html_path: HTML文件路径
            screenshot_path: 截图文件路径（如果启用）
            current_url: 重定向后的真实URL
        """
        if data_base_dir is None:
            data_base_dir = _project_root

        page_loaded = _load_url_and_wait(driver, url, wait_secs, logger)
        self.after_page_load(driver, logger)
        time.sleep(self.POST_LOAD_CAPTURE_WAIT_SECS)

        # 同意墙等弹层会把正文标成 inert，导致全选复制拿不到正文，抓取前先解除。
        release_inert_content(driver, logger)

        script = JS_SELECT_ALL_AND_COPY_CAPTURE + "\nreturn __select_all_and_copy_capture();"
        res = driver.execute_script(script)
        if not isinstance(res, dict) or res.get("error"):
            raise RuntimeError(f"JS失败: {res}")

        plain = re.sub(r'(?:[ \t\f\u00A0\u3000\u200B\u200C\u200D\uFEFF\u2060\u00AD\v]*\r?\n)+', '\n', res.get("plain", ""))
        content_path = ssl_key_file_path.replace("_ssl_key.log", ".txt").replace("/ssl_key/", "/content/")
        html_path = ssl_key_file_path.replace("_ssl_key.log", ".html").replace("/ssl_key/", "/html/")

        os.makedirs(os.path.dirname(content_path), exist_ok=True)
        with open(content_path, "w", encoding="utf-8") as f:
            f.write(plain)

        html = driver.page_source  # 此刻的 DOM（包含已渲染的动态内容）
        os.makedirs(os.path.dirname(html_path), exist_ok=True)
        with open(html_path, "w", encoding="utf-8") as f:
            f.write(html)

        # 获取重定向后的真实URL
        current_url = driver.current_url

        screenshot_path = None
        if save_screenshot:
            screenshot_path = ssl_key_file_path.replace("_ssl_key.log", ".png").replace("/ssl_key/", "/screenshot/")
            os.makedirs(os.path.dirname(screenshot_path), exist_ok=True)
            _save_screenshot_with_fallback(driver, screenshot_path, logger, prefer_full_page=page_loaded)

        return content_path, html_path, screenshot_path, current_url


_DEFAULT_ACTION = ChromeAction()


def open_url_and_save_content(driver, url, ssl_key_file_path, wait_secs=8,
                               save_screenshot=True, data_base_dir=None, logger=None):
    """模块级入口，保持与既有 action.py 的调用约定一致。"""
    return _DEFAULT_ACTION.open_url_and_save_content(
        driver, url, ssl_key_file_path, wait_secs=wait_secs,
        save_screenshot=save_screenshot, data_base_dir=data_base_dir, logger=logger,
    )


def screenshot_full_page(driver: webdriver.Chrome, out_path: Path, dpr: Optional[float] = None,
                         logger=None) -> None:
    """
    整页长截图：通过 CDP 按 clip 直接捕获，并按 SCREENSHOT_CAPTURE_SCALE 降采样输出。

    视口保持 4K 不修改（高清媒体资源依赖该视口），只对截图做缩放，
    避免把视口撑到整页高度导致整页重排、渲染进程崩溃。

    Args:
        driver: WebDriver实例
        out_path: 输出文件路径
        dpr: 设备像素比
    """
    out_path.parent.mkdir(parents=True, exist_ok=True)

    # 计算页面内容尺寸
    metrics = driver.execute_cdp_cmd("Page.getLayoutMetrics", {})
    content_size = metrics.get("contentSize", {})
    width = int(math.ceil(content_size.get("width", 0) or 0))
    height = int(math.ceil(content_size.get("height", 0) or 0))

    if width == 0 or height == 0:
        # 退路：用 JS 获取 body 尺寸
        width = int(driver.execute_script(
            "return Math.ceil(document.documentElement.scrollWidth||document.body.scrollWidth||0);"
        ))
        height = int(driver.execute_script(
            "return Math.ceil(document.documentElement.scrollHeight||document.body.scrollHeight||0);"
        ))

    device_scale = float(dpr) if dpr and dpr > 0 else 1.0
    capture_scale = SCREENSHOT_CAPTURE_SCALE if SCREENSHOT_CAPTURE_SCALE > 0 else 1.0
    # 输出图像里 1 CSS px 对应的像素数
    output_scale = device_scale * capture_scale

    max_css_width = max(1, int(MAX_SCREENSHOT_DEVICE_DIMENSION / output_scale))
    capture_width = min(width, max_css_width)
    max_css_height_by_dimension = max(1, int(MAX_SCREENSHOT_DEVICE_DIMENSION / output_scale))
    max_css_height_by_pixels = max(
        1,
        int(MAX_SCREENSHOT_DEVICE_PIXELS / max(capture_width * output_scale * output_scale, 1.0)),
    )
    capture_height = min(height, max_css_height_by_dimension, max_css_height_by_pixels)

    if capture_width != width or capture_height != height:
        _log_warning(
            logger,
            "整页截图超过输出上限，"
            f"从 {width}x{height} 截断为 {capture_width}x{capture_height}"
            f"（输出约 {round(capture_width * output_scale)}x{round(capture_height * output_scale)}）",
        )

    # 不修改设备度量：captureBeyondViewport 本身即可截视口外的区域。
    data = driver.execute_cdp_cmd("Page.captureScreenshot", {
        "fromSurface": True,
        "captureBeyondViewport": True,
        "clip": {
            "x": 0,
            "y": 0,
            "width": capture_width,
            "height": capture_height,
            "scale": capture_scale,
        },
    })
    png_b64 = data.get("data")
    if not png_b64:
        raise RuntimeError("Page.captureScreenshot returned no data")
    out_path.write_bytes(base64.b64decode(png_b64))


def kill_chrome_processes():
    """清除浏览器进程"""
    try:
        subprocess.run(['pkill', '-f', 'chromedriver'], check=False,
                      stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        subprocess.run(['pkill', '-f', 'google-chrome'], check=False,
                      stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except subprocess.CalledProcessError as e:
        print(f"Error occurred: {e.stderr.decode('utf-8')}")


def add_cookies(browser, cookie_file):
    """
    添加cookies到浏览器

    Args:
        browser: WebDriver实例
        cookie_file: cookie文件路径
    """
    with open(cookie_file, "r", encoding="utf-8") as f:
        raw_cookies = json.load(f)

    for ck in raw_cookies:
        try:
            browser.add_cookie(_sanitize_cookie(ck))
        except Exception as e:
            print("跳过无效 cookie:", ck.get("name"), e)


def _sanitize_cookie(raw: dict) -> dict:
    """把 DevTools 导出的 cookie → Selenium 可接受格式"""
    c = {}

    # ===== 必选键 =====
    c["name"] = raw["name"]
    c["value"] = raw["value"]

    # ===== 可选键 =====
    if "domain" in raw:
        c["domain"] = raw["domain"].lstrip(".")  # 去掉前导点
    c["path"] = raw.get("path", "/")

    # secure / httpOnly
    c["secure"] = bool(raw.get("secure", False))
    c["httpOnly"] = bool(raw.get("httpOnly", False))

    # SameSite：枚举映射
    samesite_map = {
        "no_restriction": "None",
        "unspecified": None,
        "lax": "Lax",
        "strict": "Strict",
        "none": "None",
    }
    ss = raw.get("sameSite")
    ss_fixed = samesite_map.get(str(ss).lower())
    if ss_fixed:
        c["sameSite"] = ss_fixed

    # expiry
    if "expirationDate" in raw:
        c["expiry"] = int(raw["expirationDate"])
    elif "expiry" in raw:
        c["expiry"] = int(raw["expiry"])

    return c
