"""关闭 QUIC 的 Chrome 采集后端（chrome.py 的 QUIC 关闭变体）。

与 chrome.py 的差别只有“关闭 QUIC”这一件事：

1. 启动参数追加 ``--disable-quic``；
2. managed policy 追加 ``QuicAllowed=False``。

驱动创建、页面访问流程、诊断与进程清理全部复用 chrome.py，避免两份实现漂移。
"""

try:
    from tools.browsers import chrome as chrome_backend
except ImportError:  # 直接以脚本方式加载
    import chrome as chrome_backend

# 关闭 QUIC 的两处开关：启动参数作用于本次进程，managed policy 在容器内从源头生效。
NO_QUIC_STARTUP_ARGUMENTS = ("--disable-quic",)
NO_QUIC_MANAGED_POLICY = {"QuicAllowed": False}

# ---- 对外复用 chrome.py 的接口（traffic_capture_single_csv/action.py 依赖这些名字）----
build_browser_error_diagnostics = chrome_backend.build_browser_error_diagnostics
get_main_document_response = chrome_backend.get_main_document_response
open_url_and_save_content = chrome_backend.open_url_and_save_content
kill_chrome_processes = chrome_backend.kill_chrome_processes
add_cookies = chrome_backend.add_cookies
screenshot_full_page = chrome_backend.screenshot_full_page
CHROME_BACKGROUND_BLOCKED_HOSTS = chrome_backend.CHROME_BACKGROUND_BLOCKED_HOSTS
get_chrome_background_blocked_hosts = chrome_backend.get_chrome_background_blocked_hosts
ChromeAction = chrome_backend.ChromeAction


class NoQuicChromeDriverFactory(chrome_backend.ChromeDriverFactory):
    """只关闭 QUIC，其余策略与启动参数保持 chrome.py 的默认值。"""

    def build_managed_policy(self):
        policy = dict(super().build_managed_policy())
        policy.update(NO_QUIC_MANAGED_POLICY)
        return policy

    def get_startup_arguments(self, context):
        return tuple(super().get_startup_arguments(context)) + NO_QUIC_STARTUP_ARGUMENTS


_FACTORY = NoQuicChromeDriverFactory()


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
