"""默认 Chrome 单 CSV 采集配置。"""

import os

from single_csv._common import PROJECT_ROOT


CONFIG = {
    "DELETE_CSV_RECORD_ON_SUCCESS": True,
    "BASE_DST": "/netdisk2/ww/daily/20261211/",
    # SGP 固定 IP 子网：172.18.0.0/24，网关 172.18.0.1，容器 172.18.0.2 起（最多 253 个）
    # 出口节点数 = 10（SGP 现有节点），自动容器数 = 10 × ⌈2 × 180 ÷ 180⌉ = 20
    "DOCKER_NETWORK": "traffic_ingestor_geo_sgp_net",
    "DOCKER_NETWORK_OUTPUT_NODES": 10,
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
