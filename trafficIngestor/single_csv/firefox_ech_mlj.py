"""使用 Firefox 强制 ECH 采集 MLJ ECH 域名列表。"""

import os

from single_csv._common import PROJECT_ROOT


CONFIG = {
    # 按实际存储环境修改为本次采集的结果根目录。
    "BASE_DST": "/netdisk/mlj/20261211/ech/",
    "CONTAINER_COUNT":  15,
    "DOCKER_IMAGE": "chuanzhoupan/trace_spider_firefox:152.0.6",
    "BROWSER_NAME": "firefox",
    "BROWSER_VERSION_COMMANDS": (("firefox", "--version"),),
    "CSV_PATH": os.path.join(
        PROJECT_ROOT,
        "scripts",
        "result",
        "mlj",
        "dreamhostx40_ech.csv",
    ),
}

ACTION_PROFILE = "tools/browsers/firefox_ech.py"
