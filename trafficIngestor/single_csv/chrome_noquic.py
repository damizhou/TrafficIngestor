"""关闭 QUIC 的 Chrome 单 CSV 采集配置（base.py 的 QUIC 关闭变体）。

除 ACTION_PROFILE 指向 tools/browsers/chrome_noquic.py 外，采集参数与 base.py 一致，
方便与 base.py 做“QUIC 开 / QUIC 关”的对照采集。输出目录单独放到 chrome_noquic 子目录，
避免两组数据混在一起。
"""

import os

from single_csv._common import PROJECT_ROOT


CONFIG = {
    "DELETE_CSV_RECORD_ON_SUCCESS": True,
    "BASE_DST": "/netdisk/lhx/20261203/chrome_noquic/",
    # 容器数不设置时自动计算：出口节点数 × ⌈网站数 × 预估耗时 ÷ 冷却时间⌉，默认即 15 × 网站数，
    # 自动值最多 210 个（AUTO_CONTAINER_COUNT_MAX）；设置后作为上限。
    # "CONTAINER_COUNT": 15,
    # 同一出口节点访问同一网站的最小间隔（秒）；不设置时默认 180，设为 0 关闭。
    # "SITE_COOLDOWN_SECONDS": 180,
    # 单个任务的预估耗时（秒），用于自动计算容器数；不设置时默认 180。
    # "TASK_DURATION_ESTIMATE_SECONDS": 180,
    # 注意：DELETE_CSV_RECORD_ON_SUCCESS=True 会消耗 CSV 行；与 base.py 共用同一份 CSV 时，
    # 先跑的那次会把行删掉。做对照实验前请先复制一份 CSV 并改到自己的路径。
    "CSV_PATH": os.path.join(
        PROJECT_ROOT,
        "scripts/result/lhx/cnn-500.csv",
    ),
}
ACTION_PROFILE = "tools/browsers/chrome_noquic.py"
