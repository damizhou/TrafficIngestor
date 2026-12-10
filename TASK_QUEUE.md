- [x] 已完成并验证：新增 tools/browsers/chrome_noquic.py 与 single_csv/chrome_noquic.py，仅通过 --disable-quic 与 policy QuicAllowed=false 关闭 QUIC，其余复用 chrome.py；语法、配置加载器与工厂开关检查通过，未跑容器抓包 - 2026-12-03 09:46:00
- [x] 已完成并验证：将 single_csv 固定 IP 配置统一为五地区 /24 子网及每地区唯一网络名；E1 SGP 容器上限调整为 253 以符合地址容量，语法与配置一致性检查通过，未修改远程 Docker 网络 - 2026-11-12 17:25:10
- [x] 已完成并验证：固定 IP 网络名统一为 traffic_ingestor_geo_sgp/fra/lon/ams/madrid_net，移除 europe、rsia、fixed_ip、spg 等旧后缀；配置与文档已同步 - 2026-11-12 17:32:56
# 任务队列
- [x] 已完成并验证：将 ech-supported-hostnames.txt 转为 scripts/result/mlj/ech-supported-hostnames_40.csv，163 个域名整表重复 40 轮、6520 条记录；表头、URL、id、轮次顺序及每域名次数回读核对通过 - 2026-11-11 10:02:52
- [x] 已完成并验证：按远程 single 实际 PCAP 文件名中的 domain 与页面 id 逐条扣减 SiteBench_subpages_150single.csv；删除 businesstoday.in 1200 条和 makeuseof.com 1119 条，剩余 makeuseof.com 81 条，batch CSV 未改动；原 single CSV 已备份并完成逐页计数核对 - 2026-11-09 08:24:01`r`n`r`n- [x] 已完成并验证：仅按远程 batch 连续采集目录的实际 PCAP 次数筛选 SiteBench_subpages_150batch.csv 与 SiteBench_subpages_150single.csv，保留 90–119 次（含边界）的 businesstoday.in（119）和 makeuseof.com（114），两个 CSV 各保留 2400 行、2 个 domain；原文件已备份至 scripts/temp，回读与字节一致性检查通过 - 2026-11-09 08:20:15`r`n`r`n- [x] 已完成并验证：Docker exec 超时后强制清理当前容器并标记不可复用，batch 页面导航增加 180 秒 renderer 超时，重试改由其他容器接管；语法、32 项 batch 单元测试与 diff 检查通过 - 2026-11-09 07:59:18`r`n`r`n
最后更新：2026-11-12 17:32:56

- [x] 已完成并验证：按远程 single/data 的实际 pcap 文件名（domain + 页面 id）逐页扣减本地 SiteBench_subpages_single_120remain.csv，每个 pcap 删除一条对应记录；以 2026-11-08 09:19:18 快照扣除 89834 行，剩余 85 个域名、542 个页面、40966 行，备份及逐页数量、原顺序和回读验证通过，未修改远程文件 - 2026-11-08 09:20:06

- [x] 已完成并验证：将整理后的 109 个域名单次列表另存为本地 SiteBench_subpages_single_remain.csv，1090 行，文件字节与 SiteBench_subpages_150.csv 完全一致；尚未按 single 历史采集次数扣减 - 2026-11-08 09:15:57

- [x] 已完成并验证：SiteBench_subpages_150.csv 仅保留 batch_120remain 中的 43 个域名及远程实际 pcap 达到 120 个的 66 个域名并集，删除 41 个域名、410 行，现有 109 个域名、1090 行；备份和集合、每域名页数及回读核对通过，未修改远程文件 - 2026-11-08 09:14:04

- [x] 已完成并验证：恢复 SiteBench_subpages_150.csv 单次完整列表，从原始重复列表提取 130 个站点及总表补回先前选定 20 个站点；150 个域名、1500 行，每域名 10 个不同 URL，回读验证通过 - 2026-11-08 09:12:04

- [x] 已完成并验证：按远程实际 pcap 文件数从 SiteBench_subpages_batch_120remain.csv 扣除 2427 组、24270 行，每次对应完整 10 页；保留 43 个域名、2733 组、27330 行，新增 20 个站点各保留 120 组，备份和逐域名组数及回读验证通过；未修改远程文件 - 2026-11-08 09:09:01

- [x] 已完成并验证：从 SiteBench_subpages_150site.csv 删除实际 pcap 达到 120 个的 66 个原有域名、660 行；新增 20 个域名原样保留，现有 43 个域名、430 行（23 个待补齐原站点及 20 个新站点），备份和回读检查通过；未修改远程文件 - 2026-11-08 09:03:26

- [x] 已完成并验证：按远程实际 pcap 数筛选 SiteBench_subpages_150site.csv 的原 130 个域名，删除少于 60 个 pcap 的 41 个域名、410 行；新增 20 个域名原样保留，现有 109 个域名、1090 行，备份及回读验证通过；未修改远程文件 - 2026-11-08 09:01:40

- [x] 已完成并验证：从 SiteBench_subpages_all.csv 为 SiteBench_subpages_130site.csv 补充 20 个新域名，按既有站点类型经验选择；候选无历史采集记录，不视为实测成功率排名。备份及回读检查通过，现有 150 个域名、1500 行、每域名 10 个不同 URL；未修改 120 次列表或远程文件 - 2026-11-08 08:58:10

- [x] 已完成并验证：按用户修正将新列表过滤阈值改为实际 pcap 少于 10 个，恢复 4 个域名；本地 CSV 保留 98 个域名、117600 条记录，备份及回读核对通过，未修改远程 CSV - 2026-11-08 08:51:55

- [x] 已完成并验证：按远程 `/netdisk/pcz/ablation_study/batch/data/<domain>/pcap` 实际 pcap 数删除新采集列表中少于 20 个 pcap 的 36 个域名；本地 CSV 从 130 个域名、156000 条记录整理为 94 个域名、112800 条记录，并创建备份 - 2026-11-08 08:49:40

- [x] 已完成并验证：从远程服务器下载 batch/single 两个 CSV 覆盖本地同名文件；SHA-256 与远程一致，行数核对通过 - 2026-11-07 09:16:40

- [x] 已完成并验证：从远程 batch/single 输入 CSV 移除 21 个无完整 10 页成功组的无效域名；创建时间戳备份并清理 single journal 对应记录，batch/single CSV 删除行数与剩余域名数已核对 - 2026-11-07 09:07:58

- [x] 已完成并验证：修复宿主调度器 Ctrl+C 退出时的信号处理，避免 logger/tqdm 锁阻塞，并在退出前强制清理当前命名空间 Docker 容器；远程只读核查 batch/single CSV 剩余记录与 journal，目标文件语法检查通过 - 2026-11-07 09:01:55

- [x] 已完成并验证：分组任务按组号交错安排各网站，同轮按 CSV 行序入队，不等待整轮完成；31 项离线测试、目标文件语法检查通过，未重启远程采集 - 2026-11-06 15:05:37

- [x] 已完成并验证：记录每组执行次数与容器历史，重试优先使用未执行过该任务的容器；修复空队列时 worker 提前退出导致重试无法转交的问题；30 项离线测试、目标文件语法检查通过，未启动 Docker 采集 - 2026-11-06 13:03:06

- [x] 已完成并验证：新增 `single_csv/batch.py` 配置入口，读取 SiteBench 110 站点 CSV；每站点按 CSV 顺序切分为 10 页面一组，每组由一个 Docker 任务连续访问并共享 pcap/keylog，10 页面全部成功才归档并提交整组 CSV 删除，失败整组重试；密钥日志最终化、组结果校验、任务文件传输及 28 项离线回归通过 - 2026-11-06 12:45:00

- [x] 已完成并验证：定位单 CSV Chrome「视频不播放」并新增自动播放。容器内实测：Google Chrome 153 对本地 mp4 与 videojs.com 均能正常解码，说明编解码与启动参数不是原因；根因是 `open_url_and_save_content` 只 `driver.get()` 后等 120 秒，全链路没有任何 `play()` 调用。新增 `_trigger_video_playback`：页面有 `<video>` 且有媒体源时，用静音 `play()` 自动起播（依赖已有的 `--autoplay-policy=no-user-gesture-required`，无需点击或滚动），`paused=False` 即视为起播并立即返回；无媒体源或无 video 元素的页面 0.02 秒内跳过、不额外等待；放不起来的只记一行诊断日志。实测触发耗时 0.05 秒，videojs.com 同一 120 秒窗口内 pcap 从 2.98 MB／3740 包提升到 24.6 MB／20018 包、861 帧；`python -m py_compile` 通过 - 2026-11-04 10:12:00

- [x] 已完成并验证：排查记录——NYT `nytimes.com/video/...` 在本服务器返回 403 + DataDome 验证码（`geo.captcha-delivery.com`），YouTube 返回 `LOGIN_REQUIRED / Sign in to confirm you're not a bot`（最小参数与伪装 UA 结果一致），mirror.co.uk 被 Reach consent 墙拦住（`<video>` 数量 0），dailymirror 的 video 源为 bilsyndication 广告端点（networkState=3）；这些属于站点风控/合规拦截，不经由 Chrome 启动参数解决 - 2026-11-03 22:28:00

- [x] 已完成并验证：更新 README 与远程连接文档的单 CSV 配置入口用法；UTF-8、命令文件路径、配置语法及 diff 检查通过，未连接服务器或启动采集 - 2026-11-03 18:11:26

- [x] 已完成并验证：修改 Firefox 自动播放策略，并将 Chrome/Firefox 页面打开后的等待时间统一为 120 秒 - 2026-10-28 10:30:12

- [x] 已完成并验证：`CONTAINER_COUNT` 默认值调整为 200，容器池规模统一为 `min(CONTAINER_COUNT 或默认 200, 任务数)`；语法检查及边界验证通过 - 2026-10-23 17:01:23

- [x] 已完成并验证：删除 `DYNAMIC_ONE_CONTAINER_PER_TASK_LIMIT`、`DYNAMIC_CONTAINER_TASKS_PER_CONTAINER` 与 `MAX_DYNAMIC_CONTAINER_COUNT`，容器池规模统一为 `min(CONTAINER_COUNT, 任务数)`，未配置时按 1 个容器运行；同步清理单 CSV/多 CSV 配置与 README，语法检查及边界验证通过 - 2026-10-23 16:58:38

- [x] 已完成并验证：单 CSV Chrome 配置动态容器数按 URL 任务数计算并受 `CONTAINER_COUNT=100` 限制，语法检查及 0、1、99、100、101 条任务边界验证通过 - 2026-10-23 14:54:17

- [x] 已完成并验证：修复 `scripts/code/url_txt_to_csv.py` 的 id 生成，改为按 domain 分组、每个域名内从 start_id 递增，用于区分同域名下不同 URL；语法检查及样本输出（含交错域名、repeat-count=2）核对通过 - 2026-10-23 14:36:44

- [x] 已完成并验证：新增 `docs/服务器无人值守升级与systemd故障处理.md`，记录 systemd 故障诊断、重启恢复及关闭无人值守升级命令；文档 UTF-8 编码与内容核对通过 - 2026-10-22 20:15:32

- [x] 已完成并验证：新增 `scripts/code/merge_sensitive_top200.py`，从 BBC、The Guardian、VOA 文件各取前 200 条并合并；语法检查和实际文件验证通过，生成测试结果 600 条后已清理测试文件 - 2026-10-10 15:42:07

- [x] 已完成并验证：新增 `scripts/code/shuffle_csv_rows.py`，默认将 `merged_sensitive.csv` 的数据行随机打乱并输出独立文件；语法检查及临时样本验证通过，未修改原 CSV - 2026-10-10 15:05:19

- [x] 已完成并验证：将 scripts/result/yjn_subpages_seeds.csv 的 80 条记录 id 全部设为 1；核对其他字段、表头及顺序不变，原文件已备份至 scripts/temp/yjn_subpages_seeds_before_id_change_20261009_095844.csv.bak - 2026-10-09 09:58:44

- [x] 已完成并验证：按用户更正，仅删除 scripts/origin/subpages_merged.csv 中 id=1 的 80 条记录；修改前确认当前文件已恢复为与原备份一致的 2256 条，最终保留 2176 条，逐行核对内容、顺序及表头 - 2026-10-09 09:54:43

- [x] 已完成并验证：原地筛选 scripts/origin/subpages_merged.csv，仅保留 id 2–21；2256 条保留 1520 条、移除 736 条，逐行核对顺序及表头，原文件已备份至 scripts/temp/subpages_merged_before_id_filter_20261009_095055.csv.bak - 2026-10-09 09:50:55

- [x] 已完成并验证：URL 收集器按最终主文档真实状态和 HTML 类型校验，等待后读取最终地址及 DOM，过滤资源/下载/验证码/登录/错误/空白页，移除种子回填并记录拒绝原因；19 项离线回归通过，语法及 diff 检查通过，本机缺少 Scrapy/Selenium/Docker，未实跑浏览器采集 - 2026-10-09 09:39:03

- [x] 已完成并验证：新增 convert_excel_domains_to_csv.py 并更新操作文档；语法检查通过，实际转换 subpages.xlsx 得到 80 个唯一域名，核对表头、连续 id 和 HTTPS URL 通过，未启动采集 - 2026-10-08 20:06:09

- [x] 已完成并验证：子页面操作说明按 Excel 转种子 CSV、80 容器采集、合并 CSV 顺序重排；三个 Python 命令块语法检查和 diff 检查通过，注明容器池非固定绑定，未实跑采集 - 2026-10-08 19:58:41

- [x] 已完成并验证：在 scripts/temp/subpages_30_commands.md 整理输入检查、环境准备、80 域名采集、CSV 合并及条数检查命令；核对现有入口、参数和文件路径，未实际启动采集 - 2026-10-08 13:11:39

- [x] 已完成并验证：修复 `scripts/code/check_container_exit_ips.py` 目录重命名后错误计算项目根目录导致 profile 不存在 - 2026-09-23 10:42:19

- [x] 已完成并验证：`format_duration` 超过 24 小时的显示精度改为分钟，输出 `X天Y小时Z分钟`；语法检查通过，抽样输出核对无误，未实跑 Docker 采集 - 2026-09-20 09:33:34

- [x] 已完成并验证：进度条与最终汇总的时间统一改用 `BaseTrafficIngestor.format_duration`，不足 1 小时显示分钟、不足 24 小时显示小时+分钟、超过 24 小时显示天+小时；两个文件语法检查通过，格式化抽样输出核对无误，未实跑 Docker 采集 - 2026-09-20 09:30:19

- [x] 已完成并验证：再次验收任务隔离与致命错误传播，直接导入实际模块累计通过 37 项断言，覆盖旧 journal 隔离、成功/失败路径停止调度、停止后拒绝追加、run 保留现场、崩溃恢复、并发追加及尾批结束；6 个 Python 文件语法检查和 diff 检查通过，未执行 Docker 端到端采集 - 2026-09-19 10:51:18

- [x] 已完成并验证：事务一致性错误改为抛出 `FatalIngestorError`，事务层检测后立即登记致命状态，worker 停止获取新任务，`run()` 不再吞错且跳过 cleanup 以保留 pending/journal 和容器现场；脚本级故障注入验证 `run_once` 停止 - 2026-09-19 10:48:39
- [x] 已完成并验证：移除旧 journal 路径探测、自动迁移和旧事务元数据兼容，只处理 `BASE_DST` 下的 journal/pending；隔离烟测确认 CSV 同目录旧 journal 不被读取、移动或删除 - 2026-09-19 10:48:39
- [x] 已完成并验证：将 CSV 删除提交改为 `journal -> pending -> 临时 CSV -> 原子替换`，拆分 applied/open/commit 集合，增加独立提交锁、提交前后哈希、pending 计数校验与收尾恢复、外部修改检测；直接导入实际模块的 33 项断言、追加计数恢复烟测、语法检查和 diff 检查通过 - 2026-09-19 10:48:39
- [x] 已完成并验证：修复 journal 清理失败后继续追加时被旧结果哈希跳过的问题；新方案按 open journal 扣除有效待采集数量，pending 删除失败时保留目标哈希事务并禁止下一批轮转 - 2026-09-19 10:48:39
- [x] 已完成并验证：恢复时仅保留能匹配最终 CSV 的 journal 记录，pending 源态严格按 id/url/domain 一一匹配，目标态仅清理 pending；启动与运行中均不重载内存行索引 - 2026-09-19 10:48:39

- [x] 已完成并验证：审查当前未提交代码，完成 6 个 Python 文件语法检查和 CSV 失败分类、journal 崩溃恢复的临时数据复现；发现 3 项待修复问题 - 2026-09-19 09:25:18
- [x] 已完成并验证：修复 HTTP 200 覆盖 CSV 产物缺失保留规则，按实际 HTTP 错误状态或结构化原因删除 - 2026-09-19 09:29:50
- [x] 已完成并验证：为 journal 增加结果 CSV 哈希事务，确保写回与清理间崩溃后的恢复幂等 - 2026-09-19 09:29:50
- [x] 已完成并验证：读取或追加 journal 前修复截断尾部，并验证半条 JSON 后连续恢复 - 2026-09-19 09:29:50

- [x] 已完成并验证：在 `cu_us_chrome.py` 增加 `CLEAN_AND_RECREATE_CONTAINERS` 开关，默认清理并重新创建容器；关闭时校验并复用现有运行容器，且退出时保留容器和工作目录 - 2026-09-18 17:21:00

- [x] 已完成并验证：将 HOST_CODE_PATH 启动清理改为容器 root 直接删除临时子目录，避免约 5 GB 工作区递归 chown/chmod 导致 120 秒超时；初始化失败时跳过全量完整度校验 - 2026-09-18 17:15:14

- [x] 已完成并验证：为 `cu_us_chrome.py` 增加 journal 恢复删除开关；恢复时仅索引 journal 涉及的 CSV 键，全部 journal 记录处理完后统一写回 CSV 并清空 journal；关闭开关时保留 CSV 但清空 journal - 2026-09-18 17:07:28

- [x] 已完成并验证：Chrome 每条任务使用独立临时根目录，profile 和临时文件统一写入该目录，并在退出或异常路径清理；跳过 `browser.quit()` 时由采集动作兜底清理 - 2026-09-18 17:00:24

- [x] 已完成并验证：将采集容器 `/tmp` tmpfs 从 1 GB 调整为 512 MB - 2026-09-18 16:51:22

- [x] 已完成并验证：pcap 清理脚本改为每个匹配 pcap 直接删除一条 CSV 记录；远端 `top15000_50_yjn.csv` 删除 201475 行，剩余 351682 行 - 2026-09-18 16:50:42

- [x] 已完成并验证：将采集容器 `/tmp` tmpfs 从 256 MB 调整为 1 GB - 2026-09-18 16:39:49

- [x] 已完成并验证：将采集容器改为多 tmpfs 挂载，`/tmp` 调整为 256 MB，并为 Chrome Crash Reports 增加 64 MB 独立 tmpfs - 2026-09-18 16:38:53

- [x] 已完成并验证：失败任务除 pcap/ssl key 大小不达标、内容或截图缺失外均从单 CSV 删除，平均耗时改为累计任务开始至完成/最终失败的实际耗时 - 2026-09-18 15:58:01

- [x] 已完成并验证：为采集容器挂载 128 MB `/tmp` tmpfs，降低 Chrome profile/cache 对 `sda` 的写入压力 - 2026-09-17 16:49:16

- [x] 已完成并验证：为单 CSV 删除增加 journal 崩溃恢复并改为每 10000 条写回 CSV - 2026-09-17 16:02:15

- [x] 已完成并验证：移除 Chrome NetLog 启动参数与诊断输出，保留运行时错误日志 - 2026-09-17 15:37:58

- [x] 已完成并验证：按 Chrome 153 清理 `chrome.py` 中已失效的启动参数和 Feature 名称 - 2026-09-17 15:26:15

- [x] 已完成并验证：保留 Chrome NetLog 并移除 `Everything` 采集粒度，降低高并发单页写盘放大 - 2026-09-17 15:19:44

- [x] 已完成并验证：将 HTTP 404/410 页面标记为不可重试并从单 CSV 删除 - 2026-09-15 10:03:05

- [x] 已完成并验证：将 Chrome `ERR_NAME_NOT_RESOLVED` 域名失效任务标记为不可重试并从单 CSV 删除 - 2026-09-15 00:00:23

- [x] 已完成并验证：将单 CSV 成功删行改为启动时加载内存并每 1000 条原子批量写回 - 2026-09-14 18:15:03

- [x] 已完成并验证：仅在成功页面保留TCP结束挥手等待，失败页面立即停止抓包 - 2026-09-14 17:54:39

- [x] 已完成并验证：将 windows01 风格的非无痕 Chrome 参数并入 `chrome.py`，恢复单 CSV 默认后端并删除临时变体文件 - 2026-09-14 17:26:08

- [x] 已完成并验证：修复单 CSV `CONTAINER_COUNT` 被误当固定并发数，将其统一解释为动态容器数上限 - 2026-09-12 21:49:16

- [x] 已完成并验证：统一 Chrome 无头采集的 4K 虚拟视口与设备像素比，提升响应式资源分辨率 - 2026-09-11 19:36:03

- [x] 已完成并验证：新增 The Guardian 分类文件整合脚本，使用 `Section_ID` 生成 `id` - 2026-09-11 16:56:06
- [x] 已完成并验证：新增 The Guardian TSV 转换脚本并生成 `theguardian_sensitive1_urls.csv` - 2026-09-11 16:29:50
- [x] 已完成并验证：新增 CSV URL 编码脚本，默认备份后原地编码 `wiki5.csv` - 2026-09-09 19:08:32
- [x] 已完成并验证：将出口 IP 检测地址替换为 AWS、IPinfo 和 ident.me 公网服务 - 2026-09-09 16:57:34
- [x] 已完成并验证：让 Chrome 镜像升级脚本从 `BaseTrafficIngestor.DOCKER_IMAGE` 获取默认源镜像，并将项目默认镜像更新为 `151_260909` - 2026-09-09 15:23:47
- [x] 已完成并验证：让 Chrome 镜像升级每次强制刷新 APT 索引并输出 Chrome 候选版本 - 2026-09-09 15:33:03
- [x] 已完成并验证：仅在 Chrome 主版本高于现有镜像时推送升级镜像 - 2026-09-09 15:42:58

- [x] 已完成并验证：新建 `docs/design/VPN与TLS流量采集流程对比.md`，记录普通 TLS 与 Clash/Trojan VPN 采集流程、TLS 分层、keylog、SNI 和 Wireshark 处理边界 - 2026-09-08 10:25:30

- [x] 已完成并验证：调整出口 IP 探测脚本为无代码挂载、无 offload 操作且不执行 CSV 采集 - 2026-09-08 09:16:09
- [x] 已完成并验证：调整出口 IP 探测脚本，将运行参数统一改为全局变量并验证远程运行 - 2026-09-07 22:02:13
- [x] 已完成并验证：新增 `scripts/check_container_exit_ips.py`，按指定单 CSV profile 启动指定数量 Docker 并查询各容器公网出口 IPv4 - 2026-09-07 21:45:48

- [x] 已完成并验证：将 `bbc_sensitive.csv` 和 `bbc_white.csv` 转换为 `id,url,domain` 格式并输出到 `scripts/result/`；跳过白名单末尾缺少 URL 的截断记录 `10001` - 2026-08-21 15:22:14

- [x] 已完成并验证：将 `voa_sensitive.csv` 和 `voa_white.csv` 转换为 `id,url,domain` 格式并输出到 `scripts/result/` - 2026-08-21 15:13:43

- [x] 已完成并验证：在远程服务器启动 FRA、SGP 各 2 个及 US 默认 bridge 15 个测试容器并核验公网出口 IPv4 - 2026-08-17 17:37:24

- [x] 已完成并验证：补充与具体文件解绑且至少容纳 1000 个容器的 FRA、SGP 默认 Docker 网络参数约束 - 2026-08-17 17:28:29

- [x] 已完成并验证：将页面正文文件后缀从 `.text` 统一改为 `.txt` - 2026-08-17 16:35:51

- [x] 已完成并验证：收紧人机验证检测，禁止仅凭标题中的“验证码”等词判定验证页 - 2026-08-13 17:11:32

- [x] 已完成并验证：将项目默认 Chrome 镜像切换到 `chuanzhoupan/trace_spider_chrome:151_260811` - 2026-08-11 19:58:44

- [x] 已完成并验证：修复 Chrome 镜像升级工具的旧源密钥、APT 超时及 ChromeDriver 兼容版本匹配问题，并推送 Chrome 151 镜像 - 2026-08-11 19:54:16

- [x] 已完成并验证：在远程服务器建立 E1 SGP 连续18个容器并核验实际公网出口 IP - 2026-07-31 00:06:01

- [x] 已完成并验证：将 E1 SGP 扩容为 `172.18.4.0/22` 专属网络的 1000 容器配置 - 2026-07-30 23:58:19

- [x] 已完成并验证：在远程服务器使用 E1 SGP 的 18 个容器和 E2 FRA 的 11 个容器验证出口 IP - 2026-07-24 15:42:12

- [x] 已完成并验证：在远程服务器为 E0 US、E1 SGP、E2 FRA 各建立 2 个容器并验证出口 IP - 2026-07-24 15:35:57

- [x] 已完成并验证：让单 CSV 运行名称默认按配置文件名生成并支持显式覆盖 - 2026-07-24 15:18:27

- [x] 已完成并验证：为单 CSV 页面采集增加 HTTP 失败码与人机验证校验 - 2026-07-23 14:41:19

- [x] 已完成并验证：修复多 CSV 调度器首批任务缺少任务序号初始化 - 2026-07-22 09:04:01

- [x] 已完成并验证：修复多 CSV 入口日志接口并按 CSV 实际记录数计算采集目标 - 2026-07-22 00:57:39

- [x] 已完成并验证：为多 CSV 目录采集入口增加可覆盖镜像配置 - 2026-07-22 00:35:15

- [x] 已完成并验证：将单 CSV 执行日志改为控制台文本输出 - 2026-07-20 17:31:53

- [x] 已完成并验证：清理 HOST_CODE_PATH 时跳过只读 Clash 挂载点 - 2026-07-20 17:20:17

- [x] 已完成并验证：修复只读挂载的 Clash core 缺少执行权限导致启动失败 - 2026-07-20 16:53:32

- [x] 已完成并验证：将 Clash 程序改为只读共享挂载并隔离每个容器的配置与日志 - 2026-07-20 16:40:30

- [x] 已完成并验证：统一 Clash 与 HTTPS 单 CSV 配置文件加载方式并补充启动命令 - 2026-07-20 15:50:09

- [x] 已完成并验证：为 GitHub 仓库 CSV 转换脚本增加重复次数参数 - 2026-07-20 15:21:24

- [x] 已完成并验证：在远程 tmux 验证 Firefox ECH 动态加载、密钥标签输出与 QUIC 禁用 - 2026-07-15 20:12:51

- [x] 已完成并验证：取消浏览器路径中央注册并接入 Firefox ECH 密钥标签输出校验 - 2026-07-15 20:04:55

- [x] 已完成并验证：让 Firefox ECH 变体同时强制 ECH 并禁用 QUIC - 2026-07-15 19:42:41

- [x] 已完成并验证：将 Firefox 采集镜像统一更新为 152.0.6 - 2026-07-15 19:40:26

- [x] 已完成并验证：增加成功后是否删除 CSV 记录的配置开关 - 2026-07-15 19:01:57

- [x] 已完成并验证：将重复的 trafficIngestor/trafficIngestor 包更名为 host_scheduler - 2026-07-15 18:54:18

- [x] 已完成并验证：在非 Clash 单 CSV 入口顶部补充使用方法注释 - 2026-07-15 18:44:11

- [x] 已完成并验证：将 ACTION_PROFILE 改为明确的浏览器 Python 文件路径 - 2026-07-15 18:24:47

- [x] 已完成并验证：固定单 CSV 公共配置与运行策略，并将浏览器实现归入独立目录 - 2026-07-15 17:50:08

- [x] 已完成并验证：适配源码根目录由 src 更名为 trafficIngestor，并接入新的 single_csv 配置路径 - 2026-07-15 17:03:09

- [x] 已完成并验证：删除根目录仅剩受保护 `.git` 的 `clash-for-linux/` 残留目录 - 2026-07-15 17:03:09

- [x] 已完成并验证：收敛仓库一级目录、将核心源码迁入 src 并修正配置、数据、文档及运行路径 - 2026-07-15 16:42:51

- [x] 已完成并验证：统一非 Clash 单 CSV 用法为入口脚本加配置文件路径，并删除 profile 名兼容逻辑 - 2026-07-15 15:59:27

- [x] 已完成并验证：将非 Clash 单 CSV profile 拆分到根目录独立配置文件，每种配置一个文件 - 2026-07-15 15:51:32

- [x] 已完成并验证：简化单 CSV 入口为“文件内配置字典 + 直接运行脚本”，并保留可选 profile 参数 - 2026-07-15 15:32:20

- [x] 已完成并验证：将数据集检查、CSV 合并和类别移动脚本迁移到 small_tools/code - 2026-07-15 15:21:52

- [x] 已完成并验证：合并容器执行层重复 action.py 并保留浏览器、代理和实验差异 - 2026-07-15 15:11:25

- [x] 已完成并验证：删除 22 个兼容入口并将仓库内调用迁移到两个统一 profile CLI - 2026-07-15 14:42:33

- [x] 已完成并验证：将 22 个单 CSV 宿主入口按非 Clash 与 Clash 两组改为配置驱动 - 2026-07-15 11:19:09

- [x] 已完成并验证：审查全项目脚本并形成重复功能分析报告 - 2026-07-15 11:00:26

- [x] 已完成并验证：编写项目目录结构优化方案文档 - 2026-07-15 10:40:52

- [x] 已完成并验证：删除 Chrome ECH 与 QUIC/NoQUIC 实验链路并合并 Chrome 基类与子类，保留 ECH 数据供 Firefox 使用 - 2026-07-15 10:17:12

- [x] 已完成并验证：将统一布局下的所有任务 CSV 固定保存到 BASE_DST/data 根目录 - 2026-07-15 09:54:56

- [x] 已完成并验证：统一单 CSV 与多 CSV 入口的 BASE_DST/data、logs 和输入 CSV 落盘结构 - 2026-07-15 09:51:43

- [x] 已完成并验证：规范多 CSV 采集 BASE_DST 为 data/logs 两级结构并按域名放置输入 CSV - 2026-07-15 09:38:36

- [x] 已完成并验证：将两批任务快照中的 8 个站点 CSV 复制到远程对应产物目录 - 2026-07-15 09:29:18

- [x] 已完成并验证：补齐多 CSV 采集的源 CSV 备份、实时分站进度、全量日志和结果汇总，并在远程完成 7×500 采集 - 2026-07-14 21:42:30

- [x] 已完成并验证：将项目路径计算收敛到 BaseTrafficIngestor 并让多 CSV 入口复用 - 2026-07-14 20:36:57

- [x] 已完成并验证：将多 CSV 采集器改为全局变量配置、基类同款动态容器数和按每站成功 500 个 PCAP 滚动调度 - 2026-07-14 17:51:23

- [x] 已完成并验证：基于 Firefox 公共驱动实现强制 ECH 版本并验证配置 - 2026-07-13 17:53:03

- [x] 已完成并验证：支持 ECH patched 浏览器路径透传到容器执行环境 - 2026-07-10 17:51:02

- [x] 已完成并验证：处理 ECH keylog 缺少解密标签时的无效重试与诊断文件保留 - 2026-07-10 17:49:32

- [x] 已完成并验证：增强 ECH 采集产物的 Wireshark 可解密性校验 - 2026-07-10 17:35:35

- [x] 已完成并验证：抽取 Chrome、ECH 与 NoQUIC 驱动共享基类 - 2026-07-10 16:42:37

- [x] 已完成并验证：检查 ECH 宿主采集入口移动后的路径、导入与仓库引用 - 2026-07-10 16:21:13

- [x] 已完成并验证：将 traffic_capture_single_csv_noquic 切换到 tools/chrome_quic.py - 2026-07-07 15:39:36

- [x] 已完成并验证：将 tools/chrome_quic.py 改为禁用 QUIC 的 Chrome 启动配置 - 2026-07-07 15:36:45

- [x] 已完成并验证：在 ECH Chrome 启动参数中关闭 QUIC - 2026-07-07 15:08:36

- [x] 已完成并验证：修复最终汇总后无剩余任务仍进入 300 秒冷却的问题 - 2026-07-07 14:20:26

- [x] 已完成并验证：将额外结果文件纳入容器内 chown 后再由宿主搬运 - 2026-07-07 13:58:57

- [x] 已完成并验证：将重复容器清理逻辑收敛到 BaseTrafficIngestor 并跳过全成功等待 - 2026-07-07 12:33:37

- [x] 已完成并验证：修复 ECH 证据路径未写入 result JSON 导致宿主未搬运的问题 - 2026-07-07 12:25:12

- [x] 已完成并验证：为 ECH 成功采集保留 netlog 与 ECH 验证证据 - 2026-07-07 12:15:16

- [x] 已完成并验证：为 Chrome ECH 采集入口强制启用 ECH 并增加校验 - 2026-07-07 10:33:20

- [x] 已完成并验证：生成 TrafficIngestor 2026 年 6 月项目月度卡 - 2026-07-05 10:06:15

- [x] 已完成并验证：为 pcap 裁剪脚本补充关联产物同步删除和孤儿产物清理 - 2026-06-27 12:44:58

- [x] 已完成并验证：新增 pcap 按 id+domain 保留前 120 个的清理脚本 - 2026-06-27 12:36:36

- [x] 已完成并验证：将剩余时间预估改为剩余数量除以每分钟平均值 - 2026-06-26 17:25:40

- [x] 已完成并验证：在任务进度中增加剩余时间预估 - 2026-06-26 17:22:06

- [x] 已完成并验证：为 `small_tools/origin/x_users.csv` 填充固定 `domain` 列 - 2026-06-26 16:30:28

- [x] 已完成并验证：为 `small_tools/origin/by_12000_users_with_url.csv` 增加 `domain` 列 - 2026-06-26 16:25:36

- [x] 已完成并验证：将同任务启动节流键改为 id+domain 并清理旧动态容器池高编号残留 - 2026-06-26 15:16:52

- [x] 已完成并验证：显式启用 Firefox Kyber 对照分支并修正 disable action 文件头注释 - 2026-06-26 15:00:21

- [x] 已完成并验证：修复 worker 异常导致任务队列永久等待的问题 - 2026-06-26 09:40:23

- [x] 已完成并验证：在 BASE_DST/logs 中生成含完整度结果的单次执行任务生命周期日志 - 2026-06-25 21:16:11

- [x] 已完成并验证：任务结束后使用 BASE_DST 中的 CSV 校验五类产物完整度 - 2026-06-25 21:12:35

- [x] 已完成并验证：启动采集时将任务 CSV 复制到 BASE_DST 根目录且不覆盖已有文件 - 2026-06-25 21:08:27

- [x] 已完成并验证：为同 ID 任务增加 2 秒启动间隔 - 2026-06-25 20:46:39

- [x] 已完成并验证：修复并发重入导致 PCAP 损坏和 SSL key 孤儿产物，保持原有秒级产物命名 - 2026-06-25 20:20:44

- [x] 已完成并验证：调整 GitHub 仓库 CSV 映射为原始 id、html_url 和固定 github.com - 2026-06-25 16:17:12

- [x] 已完成并验证：修正 GitHub 仓库 CSV 转换脚本，输出 id 使用源数据 repo_id - 2026-06-25 16:06:26

- [x] 已完成并验证：批量将 5 个社交平台 URL 文本转换为 `id,url,domain` CSV - 2026-06-25 15:40:18
- [x] 已完成并验证：将 GitHub 仓库 CSV 转换为 `id,url,domain` 格式 - 2026-06-25 15:37:24

- [x] 已完成并验证：新�?`temp/servers_txt_to_sever_info.py`，将 `temp/servers.txt` 转成 `vpns_info` Python 配置格式 - 2026-03-27 14:20
- [x] 已完成并验证：参�?`temp` 中旧 VPN 方案调整 `traffic_capture_single_csv_clash.py` �?Clash 启动时机 - 2026-03-27 11:18
- [x] 已完成并验证：为 `trafficIngestor/traffic_capture_single_csv_clash.py` 增加 clash-for-linux 挂载、启动和代理采集支持 - 2026-03-27 11:12
- [x] 已完成并验证：排�?`traffic_capture_single_csv_edge/action.py` �?`EDGE_BACKGROUND_CAPTURE_EXCLUDE_HOSTS` 不生效原�?- 2026-03-20 11:17
- [x] 已完成并验证：让 Edge 背景排除主机不再出现�?pcap / SNI �?- 2026-03-20 11:25
- [x] 已完成并验证：将 Edge Linux 无头指纹伪装�?Windows 桌面�?Edge - 2026-03-20 12:10
- [x] 已完成并验证：将 Firefox Linux 无头指纹伪装�?Windows 桌面�?Firefox - 2026-03-20 12:10
- [x] 已完成并验证：将 Edge / Firefox 伪装身份�?Windows 切回 Linux 桌面�?- 2026-03-20 12:15
- [x] 已完成并验证：新�?`small_tools/x_url_txt_to_csv.py`，支持将 `x_url.txt` 转为 `id,url,domain` CSV 并控制重复次�?- 2026-03-25 10:00
- [x] 已完成并验证：调�?`small_tools/x_url_txt_to_csv.py` 的重复语义为“整表轮转重复且保持相同 id,url,domain�?- 2026-03-25 10:08
- [x] 已完成并验证：新�?`small_tools/copy_subpages_temp_csv.py`，将 `subpages_temp/<domain>/url_list.csv` 复制�?`subpages/<domain>/url_list.csv` - 2026-03-25 19:08
- [x] 已完成并验证：调�?`trafficIngestor/base_traffic_ingestor.py` 执行顺序，先读取任务，仅在有任务时再创建 Docker 和做运行时清�?- 2026-03-26 09:30
- [x] 已完成并验证：调�?`trafficIngestor/base_traffic_ingestor.py`，在获取任务后立即打印任务数�?- 2026-03-26 10:22
- [x] 已完成并验证：调�?`small_tools/code/url_txt_to_csv.py` 默认读取 `small_tools/origin/bsky_urls_1000.txt` 并输出到 `small_tools/result`，同时修正参数未生效问题 - 2026-03-26 10:31
- [x] 已完成并验证：调�?`base_traffic_ingestor_yjn.py`，让 bsky 入口先取任务并打印数量，再准备容器；同时自动准备 `HOST_CODE_PATH/action.py` - 2026-03-26 11:06
- [x] 已完成并验证：跟�?`traffic_capture_single_csv_bsky.py` 切回主基类后的执行可观测性，补充主基类容器创建前日志�?`HOST_CODE_PATH` 准备接线 - 2026-03-26 11:17
- [x] 已完成并验证：让 `trafficIngestor/traffic_capture_single_csv_clash.py` �?`config/sever_info.py` 读取节点，并按容器循环分�?VPN 节点 - 2026-03-27 15:34
- [x] 已完成并验证：仅�?`traffic_capture_single_csv_clash/action.py` 对应�?Chrome 显式注入 Clash 代理 `chrome_options` - 2026-03-27 15:34
- [x] 已完成并验证：为 `trafficIngestor/traffic_capture_single_csv_clash.py` 增加固定容器 IP 起始地址 `172.17.150.0` - 2026-03-27 15:55
- [x] 已完成并验证：让 `trafficIngestor/traffic_capture_single_csv_clash.py` 在容器准备阶段一次启�?Clash，并移除 `docker exec` 的代理环境变量注�?- 2026-03-27 16:14
- [x] 已完成并验证：对�?`trafficIngestor/traffic_capture_single_csv.py` 清理 `trafficIngestor/traffic_capture_single_csv_clash.py` 中与基类重复的空回调�?`exec_once` 覆盖 - 2026-03-27 16:29
- [x] 已完成并验证：让 `trafficIngestor/traffic_capture_single_csv_clash.py` 基于 `config/config.yaml` 模板替换节点信息生成每容�?`config.yaml`，移除手�?YAML 生成逻辑 - 2026-03-27 16:33
- [x] 已完成并验证：收�?`trafficIngestor/traffic_capture_single_csv_clash.py` 的模板替换范围，仅替�?`config/config.yaml` 中单条占位节点定义并保留固定�?`vpnnodename` - 2026-03-27 16:38
- [x] 已完成并验证：为 `trafficIngestor/base_traffic_ingestor.py` 增加固定容器 IP 自动顺延逻辑，跳过目�?Docker 网络中已占用或不可用的地址 - 2026-03-27 16:49
- [x] 已完成并验证：为固定 IP 采集器补�?Docker 自定义网络自动创建逻辑，并�?clash / europe / rsia 入口切换�?`172.18.x.x` 独立网段 - 2026-03-27 17:14
- [x] 已完成并验证：修�?`trafficIngestor_clash/traffic_capture_single_csv_clash.py` �?`pkill -f 'clash-linux-'` 误杀当前 `docker exec bash` 导致 Clash 无输出启动失败的问题，并补充返回码诊�?- 2026-03-27 17:27
- [x] 已完成并验证：按运行约束移除 `trafficIngestor_clash/traffic_capture_single_csv_clash.py` 中无必要�?Clash 旧进程清理逻辑，保留启动失败返回码诊断 - 2026-03-27 17:31
- [x] 已完成并验证：调�?`trafficIngestor_clash/traffic_capture_single_csv_clash.py`，取消共享挂�?`clash-for-linux`，改为容器创建后通过 `docker cp` 复制 Clash 目录和该容器专属 `conf/config.yaml` / `Country.mmdb`，再执行 `start.sh` 启动 Clash - 2026-03-27 17:40
- [x] 已完成并验证：修�?`trafficIngestor_clash/traffic_capture_single_csv_clash.py` 复制到容器后�?`clash-for-linux` 脚本 CRLF 问题，并在容器内重写最�?`.env`，避�?`start.sh` �?`$'\\r'` �?`CLASH_URL` 占位值启动失�?- 2026-03-27 17:57
- [x] 已完成并验证：将 `clash / fixed_ip_europe / fixed_ip_rsia` 统一到共�?Docker 网络 `traffic_ingestor_fixed_ip_net`，固定使�?`172.18.0.0/16` 和网�?`172.18.0.1`，同时让固定 IP 分配逻辑跳过网关地址 - 2026-03-27 18:10
- [x] 已完成并验证：增�?`trafficIngestor/base_traffic_ingestor.py` �?Docker 网络创建失败诊断，在共享固定 IP 网络与现有网段重叠时直接输出冲突网络名和子网 - 2026-03-27 18:26
- [x] 已完成并验证：在 `trafficIngestor/base_traffic_ingestor.py` 基类中增加宿主机 `docker0` �?offload 关闭逻辑，每次脚本运行前执行 `ethtool -K docker0 tso off gso off gro off`，失败即中止 - 2026-03-27 18:33
- [x] 已完成并验证：扩�?`trafficIngestor/base_traffic_ingestor.py` �?offload 关闭范围，除 `docker0` 外还会对目标 Docker bridge 和每个容器对应的宿主�?veth peer 执行 `tso/gso/gro off`，减少固�?IP 自定义网络下的包合并 - 2026-03-27 18:41
- [x] 已完成并验证：调�?`config/config.yaml`，移�?`url-test / fallback / load-balance` 探测类代理组及其引用，让 Clash 模板直接选择 `vpnnodename`，避免启动后主动探测节点 - 2026-03-27 18:57
- [x] 已完成并验证：将 `config/config.yaml` �?`rules:` 全部收敛�?`MATCH,🚀 节点选择`，让模板中的所有流量统一�?`vpnnodename` - 2026-03-27 19:03
- [x] 已完成并验证：进一步精简 `config/config.yaml`，仅保留 `🚀 节点选择` 单个代理组，并让全部规则统一走该节点�?- 2026-03-27 19:07

- [x] ����ɲ���֤���Ա� temp �� 3 �� clash ������־��ȷ�ϲ��췢����������� Clash ��վ�������׶ζ��Ǵ����֧��clash1 Ҳ���׵��ɹ����ڶ���ͬ�� ERR_CONNECTION_RESET - 2026-03-27 20:05
- [x] ����ɲ���֤��Ϊ trafficIngestor_clash/traffic_capture_single_csv_clash.py ���� DELETE_INVALID_FILES_ON_FAIL ���أ������������� action.py ����ʧ��ʱ�Ƿ��� pcap/html/ssl_key - 2026-03-27 20:12
- [x] ����ɲ���֤��Ϊ open_url_and_save_content �쳣��������������־����� current_url��ready_state������ҳժҪ��performance log �е� Network.loadingFailed �¼� - 2026-03-27 20:20
- [x] ����ɲ���֤����ȡ trafficIngestor_clash/traffic_capture_single_csv_clash.py �е� Clash ����ʱ�߼��� trafficIngestor/base_clash_traffic_ingestor.py����ڽ���������������ص� - 2026-03-28 19:06
- [x] ����ɲ���֤������ trafficIngestor_clash �� Edge / Firefox �� Clash �ɼ�������Ӧ action����Ϊ tools/edge.py��tools/firefox.py ����������������֧�� - 2026-03-28 19:23
- [x] ����ɲ���֤���� trafficIngestor_clash/base_clash_traffic_ingestor.py ��Ĭ�� action ����Դ��Ϊ traffic_capture_single_csv_clash/action.py������ Clash ������˵�ͨ�� Chrome action - 2026-03-28 19:29

- [x] ����ɲ���֤������ Edge / Firefox ��ͨ���� Clash �� action ��Ĭ�Ϻ�̨�ų� host ��Դ��ͳһ�� tools �㸴�� - 2026-03-28 20:18

- [x] 已完成并验证：拆分固定 IP 采集入口到独立 Docker 网络，并为容器创建/启动失败补充网络挂载数诊断，避免共享 bridge 触发 `exchange full` - 2026-03-29 09:41

- [x] Completed and verified: preserve CSV uid/gid/mode during remove_from_csv atomic replace so root runs do not replace the file with temp-file ownership - 2026-03-29 19:20
- [x] 已完成并验证：为 `trafficIngestor_clash` 基类增加按入口脚本名自动隔离的运行命名空间与 Docker 子网分配，并将容器清理收紧为精确容器名，避免复制脚本后网络冲突或误删并行任务 - 2026-03-30 15:10
- [x] 已完成并验证：将 `trafficIngestor_clash` 自动建网策略固定为 `/22` 子网，并统一使用每个子网的 `.1` 网关与 `.2` 起始容器 IP - 2026-03-30 15:22
- [x] 已完成并验证：移除 `trafficIngestor_clash` 各入口脚本中的显式网络/IP配置，并将基类自动子网分配改为在 `172.19.0.0/16` 地址池内顺序扫描 `/22` 子网 - 2026-03-30 15:35
- [x] 已完成并验证：为 `trafficIngestor/base_traffic_ingestor.py` 增加默认运行命名推导，并移除 `trafficIngestor` 各入口脚本中的显式 `BASE_NAME` / `CONTAINER_PREFIX` 配置 - 2026-03-30 15:48
- [x] 已完成并验证：移除 `github_traffic.py`、`traffic_capture_single_csv_top200000.py`、`traffic_capture_single_csv_fixed_ip_europe.py` 中遗漏的显式 `HOST_CODE_PATH` 配置，并统一改为由基类自动推导 - 2026-03-30 16:02
- [x] 已完成并验证：检查全部 `action.py` 与自动 `HOST_CODE_PATH` 下的复制逻辑，确认哪些入口会复用现有专用 `action.py`，哪些会回退复制通用主文件 - 2026-03-31 08:56
- [x] Completed and verified: remove hard-coded `--dns 172.17.0.1` from collector container creation, add optional `DOCKER_DNS` override, and default to Docker daemon DNS for custom bridge networks - 2026-04-01 10:07
- [x] Completed and verified: fix Dreamacro/clash Trojan outer TLS keylog patch by making the keylog writer a process-wide singleton and adding KeyLogWriter to the gRPC TLS path; verified with `go build ./...` - 2026-04-02 00:20
- [x] Completed and verified: update Clash outer TLS keylog snapshots to record per-task start offsets and save one task-scoped keylog file named from the pcap basename; verified with `python -m py_compile trafficIngestor_clash\\base_clash_traffic_ingestor.py` - 2026-04-02 00:32
- [x] Completed and verified: add `small_tools/decrypt_trojan_outer_pcap.py` to process `pcap + trojan_outer_sslkey.log` pairs via `tshark follow,tls`, strip Trojan headers, and emit inner payload files; verified with `python -m py_compile` and a real temp pcap/keylog pair - 2026-04-02 00:45
- [x] 已完成并验证：新增 `small_tools/build_clash_manual_commands.txt`，提供手动逐条执行的 Clash 源码拉取、编译、替换与复测命令清单 - 2026-04-01 16:45
- [x] 已完成并验证：修复 `small_tools/build_clash_from_goproxy.ps1` 中 `param(...)` 位置错误导致的 PowerShell 解析失败 - 2026-04-01 16:40
- [x] 宸插畬鎴愬苟楠岃瘉锛氫负 `trafficIngestor_clash` 澧炲姞 Trojan 澶栧眰 TLS keylog 瀵煎嚭銆佺粨鏋滃揩鐓т繚瀛樹笌绂荤嚎瑙ｅ寘璇存槑/宸ュ叿 - 2026-04-01 16:04
- [x] 已完成并验证：新增 `small_tools/build_clash_from_goproxy.ps1`，用于通过 Go 模块缓存拉取 `github.com/Dreamacro/clash v1.18.0` 源码、编译 Linux amd64 二进制并可选覆盖仓库内 `clash-linux-amd64` - 2026-04-01 16:36
- [x] 已完成并验证：为 `trafficIngestor_clash` 增加 Trojan 外层 TLS keylog 导出、结果快照保存与离线解包说明/工具 - 2026-04-01 16:04
- [x] Completed and verified: improve Clash Chrome capture success rate in `trafficIngestor_clash/traffic_capture_single_csv_clash.py` by adding limited in-task navigation retries and relaxing false low-keylog failures; verified with `python -m py_compile tools\\base_action.py traffic_capture_single_csv_clash\\action.py trafficIngestor_clash\\traffic_capture_single_csv_clash.py` - 2026-04-02 10:34
- [x] Completed and verified: add error-focused Clash Chrome diagnostics by logging richer browser failure summaries and Clash runtime log tails without adding extra success-path process logs; verified with `python -m py_compile tools\\base_action.py tools\\chrome.py traffic_capture_single_csv_clash\\action.py trafficIngestor_clash\\traffic_capture_single_csv_clash.py` - 2026-04-02 11:12
- [x] 已完成并验证：排查 `traffic_capture_single_csv_clash/logs/20260402_pcz_traffic_capture_single_csv_clash0.log` 与残留 `pcap/clash_runtime`，确认故障发生在 `la01.zlfbgac.site:443` 的 Trojan 外层 TLS 握手阶段，非本地 Clash 监听或 Chrome 代理注入问题 - 2026-04-02 12:21
- [-] 将 Clash BASE_DST 日期目录改为运行时自动生成（中，0.25h）
- [x] 已完成并验证：同步 README 中固定 IP / Clash 网段约定，并补充 Docker 网络排查命令 - 2026-04-08 10:50
 
- [x] Completed and verified: Ensure Clash CSV task output includes moved pcap path - 2026-04-17 14:49
- [x] 已完成并验证：整理 `trafficIngestor/traffic_capture_single_csv.py` 代码流程说明并写入 `temp/traffic_capture_single_csv_flow.md` - 2026-04-22 19:55
- [x] 已完成并验证：将 `temp/traffic_capture_single_csv_flow.md` 优化为“代码流程 + 学术信息图映射”版本，结合旧 benchmark 与 SiteBench / TeraWFD 重估叙事 - 2026-04-22 20:05
- [x] 已完成并验证：按 Figure 4 系统架构图要求重写 `temp/traffic_capture_single_csv_flow.md`，突出 `per-visit alignment` 与 `multimodal evidence` - 2026-04-22 20:59
- [x] 已完成并验证：将 `temp/traffic_capture_single_csv_flow.md` 重写为弱化细节、突出流程的约 800 字代码说明版本 - 2026-04-22 21:06

- [x] 已完成并验证：将 Figure 3 简化为“任务加载、环境初始化、流量采集、数据清洗与校验、数据存储”五阶段说明并写入章节文档 - 2026-04-24 00:00
- [x] 已完成并验证：分析 `news_receiver_traffic_batch.py` 批量采集实现并将 Figure 4 改图建议写入 `document/fig4_news_receiver_batch_design.md` - 2026-04-24 21:30
- [x] 已完成并验证：将 Figure 4 设计说明调整为 `traffic_capture_single_csv.py` 连续访问版本，补充 HTML、截图、正文文本与 PCAP/keylog 对齐的多模态证据链 - 2026-04-24 21:40
- [x] 已完成并验证：在 `document/fig4_news_receiver_batch_design.md` 中补充 Figure 3 五阶段系统管道设计，并整理 Figure 3 / Figure 4 分工 - 2026-04-24 21:45
- [x] 已完成并验证：检查并修正 `document/Figure 3 与 Figure 4 结构图设计建议.md` 中将 metadata/访问元信息误写为数据产物的问题，统一为 PCAP、TLS key、HTML、screenshot、text 五类数据口径 - 2026-04-24 22:00
- [x] 已完成并验证：新增 Figure 3/4 合并图绘图思路文档 - 2026-04-28 10:54
- [x] 已完成并验证：修复 CSV URL 含未转义逗号时任务读取错位 - 2026-05-09 09:03
- [x] 已完成并验证：进度日志增加总任务数量 - 2026-05-11 09:43
- [x] 已完成并验证：增强 result JSON 缺失路径时的失败诊断日志 - 2026-05-11 10:20
- [x] 已完成并验证：支持 Clash 入口指定 sever_info.py 中的 VPN 节点数组 - 2026-05-11 10:30
- [x] 已完成并验证：移除 Europe/Rsia Clash 入口显式 Docker 网络参数 - 2026-05-11 10:37
- [x] 已完成并验证：修复基础 CSV 采集器容器名冲突后仍继续启动的问题 - 2026-05-19 10:55
- [x] 已完成并验证：为 Docker 容器创建卡住增加超时与诊断 - 2026-05-19 11:03
- [x] 已完成并验证：修复 Docker 冲突容器删除后名字未释放即重试的问题 - 2026-05-19 11:09
- [x] 已完成并验证：新增 `small_tools/code/dedupe_homeonly_merged_csv.py`，用于清理 `homeonly_merged.csv` 重复行并保留首次出现记录 - 2026-05-20 09:30
- [x] 已完成并验证：优化 `small_tools/code/dedupe_homeonly_merged_csv.py` 为全局变量配置，并支持按 `MAX_OCCURRENCES_PER_RECORD` 保留指定重复次数 - 2026-05-20 09:38
- [x] 已完成并验证：收敛默认 Docker 镜像配置到基类 - 2026-05-22 15:59
- [x] 已完成并验证：新增 `small_tools/code/adjust_csv_repeat_count.py`，通过全局变量配置 CSV 路径与目标重复次数并下调重复记录保留次数 - 2026-05-27 15:14
- [x] 已完成并验证：将 `small_tools/code/adjust_csv_repeat_count.py` 改为按第一轮唯一记录扩充目标重复次数 - 2026-05-28 14:44
- [x] 已完成并验证：分析 Chrome 更新后 zh.wikipedia.org pcap 中 Google SNI 背景流量；暂不做域名阻断，仅在 `tools/chrome.py` 通过 Chrome policy、一次性 profile 和后台功能关闭减少后台联网产生 - 2026-05-28 23:40
- [x] 已完成并验证：分析 `temp/zh.wikipedia.org/20260529092553` 残余流量，并在 `tools/chrome.py` 增加默认关闭的 Chrome 启动期后台端点阻断开关，验证 `python -m py_compile` 通过 - 2026-05-29 09:55
- [ ] 复采 zh.wikipedia.org 并确认 pcap 中是否仍出现 Google 后台 SNI/DNS 与 `_ipp/_ipps._tcp.local` mDNS（高，0.5h）
- [x] 已完成并验证：新增 `tools/ungoogled_chromium.py` 与 `temp/ungoogled_chromium_container_replacement.md`，并让 `tools/chrome.py` 支持外部浏览器/driver 路径 - 2026-05-29 10:45
- [x] 已完成并验证：重新验收 ungoogled Chromium 工具脚本，并将 Git warning 原因写入 `temp/ungoogled_chromium_container_replacement.md` - 2026-05-29 10:55
- [x] 已完成并验证：在 `document` 中记录当前可见采集数据信息 - 2026-06-01 09:39
- [x] 已完成并验证：修复 `traffic_capture_single_csv_clash.py` 中 `_project_root` 类型推断过宽导致的 IDE 类型告警 - 2026-06-01 09:39
- [x] 已完成并验证：统一补齐路径 bootstrap 变量 `_current_dir` / `_project_root` 的 `str` 类型标注 - 2026-06-01 09:39
- [x] 已完成并验证：启动时检查 BASE_DST 可写并将成功产物权限改为 775/664 - 2026-06-05 09:58:32
- [x] 已完成并验证：将成功产物 chmod 收敛为只处理本次移动文件和涉及目录 - 2026-06-05 10:08:25
- [x] 已完成并验证：将 Chrome SSL keylog 改为临时源文件并在容器内复制到最终产物路径 - 2026-06-05 10:34:53
- [x] 已完成并验证：启动时检测特权/root 运行并直接退出 - 2026-06-05 10:34:53
- [x] 已完成并验证：将 Clash 外层 TLS keylog 快照改为容器内复制并 chown 后再搬运 - 2026-06-05 14:51:59
- [x] 已完成并验证：将非固定 IP 采集子类容器数改为基类按任务数动态计算 - 2026-06-05 16:44:45
- [x] 已完成并验证：将动态容器数从向下取整改为向上取整 - 2026-06-05 16:49:20
- [x] 已完成并验证：新增 `trafficIngestor/run_social_csv_captures.py` 顺序执行 bsky、mastodon、threads 三个 CSV 采集脚本 - 2026-06-05 20:44:51
- [x] 已完成并验证：批次清理 HOST_CODE_PATH 临时目录前通过运行中容器归还权限，避免 root-owned 子目录删除失败 - 2026-06-07 12:11:04
- [x] 已完成并验证：让多轮 CSV 采集入口在空任务时立即退出，并在 CSV 已空时跳过 300 秒冷却和 1200 秒等待 - 2026-06-07 12:31:08
- [x] 已完成并验证：动态 Docker 容器数改为前 50 个任务一任务一容器、之后每 10 个任务增加一个容器，并保留最大容器数上限 - 2026-06-07 15:50:10
- [x] 已完成并验证：容器启动后探测一次浏览器版本并将浏览器版本标识写入所有采集产物命名 - 2026-06-12 15:22:25
- [x] 已完成并验证：将宿主机网卡 offload 的 ethtool capability 配置说明写入 README - 2026-06-13 09:17:47
- [x] 已完成并验证：修复 Chrome 页面加载超时、整页截图过大和 CDP/Selenium 截图卡住导致内容产物缺失 - 2026-06-18 13:15:27
- [x] 已完成并验证：记录远程服务器 SSH key/sshpass 连接流程并补充本地密钥文件忽略规则 - 2026-06-18 13:56:22
- [x] 已完成并验证：恢复 Firefox HTTP/3/QUIC 与 Alt-Svc 开关 - 2026-06-24 19:58:36
- [x] 已完成并验证：新增 Docker 启动后关闭 docker0 offload 的 systemd oneshot 安装脚本并在远程服务器通过 bash 语法校验 - 2026-06-24 20:26:05
- [x] 已完成并验证：新增永久提升 nofile soft/hard 到最大值的安装脚本并同步到远程服务器通过 bash 语法校验 - 2026-06-24 20:37:51
- [x] 已完成并验证：禁用 Firefox 的 ML-KEM/TLS hybrid key share preference - 2026-06-24 20:44:49
- [x] 已完成并验证：移除采集代码中宿主机 docker0 offload 关闭逻辑，改由 systemd oneshot 处理 - 2026-06-25 09:25:00
- [x] 已完成并验证：让容器内 eth0 每次启动后都强制执行 ethtool 关闭 TSO/GSO/GRO，去掉 /tmp/.offload_disabled 跳过逻辑 - 2026-06-25 10:45:53
- [x] 已完成并验证：将 HOST_CODE_PATH 子目录清理改为默认只在启动容器池后执行，批次结束保留失败现场日志和产物 - 2026-06-25 10:54:15
- [x] 已完成并验证：放宽 Chrome 整页截图与首屏截图超时时间，降低长页面截图缺失失败 - 2026-06-25 11:05:13
- [x] 已完成并验证：按长页面采集需求将 Chrome 整页截图超时提高到 300 秒、首屏截图超时提高到 120 秒 - 2026-06-25 11:08:36

- [x] 已完成并验证：按用户最新要求将 get_url_list.py 容器数从 96 改为 32，保留采集结束后写入结果的逻辑；语法检查与目标文件 diff 检查通过，未启动采集 - 2026-11-12 15:44:04

- [x] 已完成并验证：远程 url_list_collector 的 logs、meta、download 目录原为 root:root，导致 pcz 启动清理 Permission denied；通过现有容器以 root 将目录及内容归属修正为 pcz:pcz，pcz 创建/删除临时文件验证通过，未重启采集 - 2026-11-12 16:03:30

- [x] 已完成并验证：统一固定 IP 新加坡网络名为 traffic_ingestor_fixed_ip_sgp_net；配置中两处已使用新名称，更新 README 的 5 处旧引用并同步当前 /24 配置；定向搜索与 diff 检查通过，未修改远程网络 - 2026-11-12 17:32:56

- [x] 已完成并验证：扫描 single_csv 固定 IP 子网，将 SGP=172.18.0.0/24、FRA=172.18.1.0/24、LON=172.18.2.0/24 规划写入 AGENTS.md，列出未迁移的旧网段和 Clash 独立地址池；定向配置搜索及 diff 检查通过，未修改采集配置或远程网络 - 2026-11-12 17:32:56


- [x] 已完成并验证：将 `scripts/origin/ww/wiki_id_url_cert.csv` 转换为采集使用的 `id,url,domain` 格式，输出 `scripts/result/ww/wiki_id_url_cert.csv`，共 34322 条 - 2026-11-24 09:37:11
