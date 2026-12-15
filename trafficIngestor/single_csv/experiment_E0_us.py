"""默认 Chrome 单 CSV 采集配置。"""

import os

from single_csv._common import PROJECT_ROOT


CONFIG = {
    "DELETE_CSV_RECORD_ON_SUCCESS": True,
    "BASE_DST": "/netdisk/pcz/experiment_E0_us",
    "DOCKER_IMAGE": "chuanzhoupan/trace_spider:250912",
    "CSV_PATH": os.path.join(
        PROJECT_ROOT,
        "scripts",
        "result",
        "pcz",
        "200x_mixed_urls_us.csv",
    ),
}
ACTION_PROFILE = "tools/browsers/chrome.py"
