"""使用 Firefox 强制关闭 ECH 采集 MLJ 对照域名列表。"""

import os

from single_csv._common import PROJECT_ROOT


CONFIG = {
    "BASE_DST": "/netdisk/mlj/20261211/noech",
    "DOCKER_IMAGE": "chuanzhoupan/trace_spider_firefox:152.0.6",
    "BROWSER_NAME": "firefox",
    "BROWSER_VERSION_COMMANDS": (("firefox", "--version"),),
    "CONTAINER_COUNT": 15,
    "CSV_PATH": os.path.join(
        PROJECT_ROOT,
        "scripts",
        "result",
        "mlj",
        "dreamhostx40_noech.csv",
    ),
}

ACTION_PROFILE = "tools/browsers/firefox_noech.py"
