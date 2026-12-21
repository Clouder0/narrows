[English](../metrics.md)

# Metrics 参考

每个进程在可选的 admin 监听上暴露它自己这个角色的 metric。见[运维](operations.md)。计数器在进程的整个生命周期内累计。inner 父进程把各 generation 的 worker 报来的增量加在一起，gauge 则只取当前 worker 的值。worker 在激活时、大约每秒一次、以及释放 store 时上报样本。worker 意外丢失时，最后一段还没上报的样本可能丢失。抓取时逐个读取计数器，不需要让转发停下来。

下表的「额度上限」是一个池的上限，「当前占用的额度」是它的用量，池见[内存预算](configuration.md#内存预算)；两者都不是实测的 RSS。协议术语见[术语表](glossary.md)。

## Relay

| Family | 类型 | Label | 含义 |
| --- | --- | --- | --- |
| `narrows_relay_active_attempts` | gauge | — | 被占用的 attempt 槽位，包括调用方取消后仍在运行的 producer。 |
| `narrows_relay_added_end_seconds` | histogram | le（bucket 样本上） | 估计的传输部分对完成时间的贡献，定义见下文。 |
| `narrows_relay_added_first_byte_seconds` | histogram | le（bucket 样本上） | 估计的传输部分对首字节时间的贡献，定义见下文。 |
| `narrows_relay_attempt_uplink_bytes` | histogram | le（bucket 样本上） | 每个 relay attempt 的帧字节总数，包括重新规划和重发。 |
| `narrows_relay_attempts_total` | counter | outcome, reason | 调用方的最终结果，按判定这个结果的那一处给出的 reason 分类，零值也列出。complete 表示 HTTP body 一直读到了一个有效的 CLOSE，或者调用方读到声明的 HTTP 长度就停止了，与状态码无关。label 列的取值是：[登记表](../design/observability.md#11-registry)里每一对有效的 outcome 和 reason，加上 reason 为 none 的 complete 和 cancelled。 |
| `narrows_relay_bases_total` | counter | — | 引起重新规划的 BASE 回复，包括没有推荐的空回复。 |
| `narrows_relay_before_full_bytes_total` | counter | — | 因本地或远端容量不足而失败的上传，在失败之前已经交给 h2 的上行字节。 |
| `narrows_relay_bodies_limit_bytes` | gauge | — | 收到的 HTTP body 的额度上限。 |
| `narrows_relay_bodies_used_bytes` | gauge | — | 收到的 HTTP body 当前占用的额度。 |
| `narrows_relay_body_idle_timeouts_total` | counter | — | 以 HTTP 408 拒绝的入站 body 读取。 |
| `narrows_relay_body_refusals_total` | counter | — | 因额度不足被拒绝的入站 body 读取。 |
| `narrows_relay_config_reloads_total` | counter | result = success, error | 按结果统计的配置文件重载。重载失败时，当前的 digest 不变。 |
| `narrows_relay_connect_errors_total` | counter | step = tcp, tls, version, protocol | 连接 outer 失败的次数，按握手进行到的步骤分类。`version` 表示对端使用另一种 wire format。 |
| `narrows_relay_disconnects_total` | counter | — | 已建立的 outer 连接断开的次数。 |
| `narrows_relay_downlink_frame_bytes_total` | counter | kind = base, response, control | 能归到具体 attempt 的 relay 下行帧字节，按共享 zstd 压缩之前的大小计，包括帧头。 |
| `narrows_relay_encoded_limit_bytes` | gauge | — | 编码后的上传的额度上限。 |
| `narrows_relay_encoded_used_bytes` | gauge | — | 编码后的上传当前占用的额度。 |
| `narrows_relay_end_seconds` | histogram | le（bucket 样本上） | 从 attempt 开始到 HTTP body 成功结束。 |
| `narrows_relay_first_byte_seconds` | histogram | le（bucket 样本上） | 从 attempt 开始到收到第一段解码后的响应数据，空 body 不计。 |
| `narrows_relay_h2_windows_limit_bytes` | gauge | — | 客户端 socket 的额度上限，包括已接受 socket 上的 h2c 接收窗口。 |
| `narrows_relay_h2_windows_used_bytes` | gauge | — | 客户端 socket 当前占用的额度，包括已接受 socket 上的 h2c 接收窗口。 |
| `narrows_relay_hint_evictions_total` | counter | — | 收到 STORED 要记下新 hint 而容量不足时，被挤掉的有效 hint。 |
| `narrows_relay_hints` | gauge | — | hint 缓存里的有效条目数。 |
| `narrows_relay_hints_limit_bytes` | gauge | — | hint 缓存的额度上限。 |
| `narrows_relay_hints_used_bytes` | gauge | — | hint 缓存当前占用的额度。 |
| `narrows_relay_hits_total` | counter | — | relay 指名复用、并被 READY 确认的 base，每个上传计一次。响应仍然可能失败。 |
| `narrows_relay_links_limit_bytes` | gauge | — | 到 outer 的连接（其解码器）的额度上限。 |
| `narrows_relay_links_used_bytes` | gauge | — | 到 outer 的连接（其解码器）当前占用的额度。 |
| `narrows_relay_memory_limit_bytes` | gauge | — | 本角色配置的内存预算（`memory_bytes`）。这是记账预算，不是 RSS 的测量值。 |
| `narrows_relay_metadata_limit_bytes` | gauge | — | 上传元数据的额度上限。 |
| `narrows_relay_metadata_used_bytes` | gauge | — | 上传元数据当前占用的额度。 |
| `narrows_relay_misses_total` | counter | — | MISS 回复，包括重发时验证失败。 |
| `narrows_relay_outer_connected` | gauge | — | relay 与 outer 之间有一条活着的 h2 控制 stream 时为 1。 |
| `narrows_relay_raw_lit_bytes_total` | counter | — | 以 LIT 表示的未压缩 body 字节，包括重发。 |
| `narrows_relay_stage_seconds` | histogram | stage | 本地的 prepare、admit、remote 各阶段耗时。见下文。 |
| `narrows_relay_ready` | gauge | — | 本地的转发路径 ready 时为 1。各角色的条件见[运维](operations.md#admin-端点)。 |
| `narrows_relay_request_bytes_total` | counter | — | 交给 relay attempt 的原始未压缩 body。 |
| `narrows_relay_resend_bytes_total` | counter | — | MISS 之后整个 body 重发所用的上行字节。 |
| `narrows_relay_responses_limit_bytes` | gauge | — | relay 下行帧的额度上限。 |
| `narrows_relay_responses_used_bytes` | gauge | — | relay 下行帧当前占用的额度。 |
| `narrows_relay_snapshot_errors_total` | counter | — | 保存 hint 快照失败的次数。 |
| `narrows_relay_stalls_total` | counter | — | 在这里观察到的 WAN 上传停滞。 |
| `narrows_relay_unknown_frames_total` | counter | — | 本进程从网络收到、因无法识别而跳过的完整帧。 |
| `narrows_relay_uplink_bytes_total` | counter | — | relay hop 上交给 h2 的帧字节。 |
| `narrows_relay_uplink_frame_bytes_total` | counter | kind = lit, copy, ask, control | 按类别统计的 relay 上行帧字节，包括帧头。 |
| `narrows_relay_uptime_seconds` | gauge | — | 服务启动以来经过的单调时间。 |
| `narrows_relay_work_limit_bytes` | gauge | — | 扫描、diff、压缩和响应解码的额度上限。 |
| `narrows_relay_work_used_bytes` | gauge | — | 扫描、diff、压缩和响应解码当前占用的额度。 |

## Outer

| Family | 类型 | Label | 含义 |
| --- | --- | --- | --- |
| `narrows_outer_config_reloads_total` | counter | result = success, error | 按结果统计的配置文件重载。重载失败时，当前的 digest 不变。 |
| `narrows_outer_connections_limit_bytes` | gauge | — | relay socket 和压缩历史的额度上限。 |
| `narrows_outer_connections_used_bytes` | gauge | — | relay socket 和压缩历史当前占用的额度。 |
| `narrows_outer_downlink_bytes_total` | counter | — | 从 WAN lane 收到的压缩 body 字节。 |
| `narrows_outer_failures_total` | counter | outcome, reason | 本 outer 以失败结束的上传，按判定处分类：既有它自己的 reason，也有 inner 原样转来的 reason。一个 attempt 的每个上传都计数。label 的 reason 取值是[登记表](../design/observability.md#11-registry)里所有 outer 和 inner 的 reason。 |
| `narrows_outer_handshakes` | gauge | — | 握手池里尚未认证的连接：TLS 完成之前的 relay，HELLO 之前的 WAN 连接。 |
| `narrows_outer_handshakes_evicted_total` | counter | — | 池满时被新连接挤掉的待握手连接。持续上涨说明有连接洪泛；见[运维](operations.md#网络)。 |
| `narrows_outer_handshakes_limit` | gauge | — | 握手池的位置数，启动时按打开文件数上限和 `memory_bytes` 确定，最多 4096（[运维](operations.md#网络)）。 |
| `narrows_outer_lane_disconnects_total` | counter | — | 断开的 lane，包括被新连接替换的。 |
| `narrows_outer_lane_online` | gauge | lane = 0, 1 | 每条有已建立对端的 WAN lane 为 1。 |
| `narrows_outer_opens_limit_bytes` | gauge | — | 待处理的 OPEN 和 RESERVE 帧的额度上限。 |
| `narrows_outer_opens_used_bytes` | gauge | — | 待处理的 OPEN 和 RESERVE 帧当前占用的额度。 |
| `narrows_outer_paced_bytes_per_second` | gauge | — | 调度器当前的总 pacing 速率。 |
| `narrows_outer_packed_limit_bytes` | gauge | — | 打包回复（直到最后一个 h2 分片发出）的额度上限。 |
| `narrows_outer_packed_used_bytes` | gauge | — | 打包回复（直到最后一个 h2 分片发出）当前占用的额度。 |
| `narrows_outer_parsers_limit_bytes` | gauge | — | 上传解析器的额度上限。 |
| `narrows_outer_parsers_used_bytes` | gauge | — | 上传解析器当前占用的额度。 |
| `narrows_outer_pending_bytes` | gauge | class = small, large | 各上传类别还没发出的字节，包括未用完的预留。 |
| `narrows_outer_rate_estimate_bytes_per_second` | gauge | — | 估计的 WAN 总容量，不超过上限。 |
| `narrows_outer_rate_limit_bytes_per_second` | gauge | — | 配置的 WAN 总速率上限。 |
| `narrows_outer_stage_seconds` | histogram | stage, class | 小上传和大上传在本地 queue、drain、hold 各阶段的耗时。见下文。 |
| `narrows_outer_ready` | gauge | — | 本地的转发路径 ready 时为 1。各角色的条件见[运维](operations.md#admin-端点)。 |
| `narrows_outer_relay_handshake_errors_total` | counter | — | 入站 relay TLS 握手失败或超时的次数。 |
| `narrows_outer_relay_queue_limit_bytes` | gauge | — | 排队中的 relay 回复的额度上限。 |
| `narrows_outer_relay_queue_used_bytes` | gauge | — | 排队中的 relay 回复当前占用的额度。 |
| `narrows_outer_relays` | gauge | — | 已注册的 relay 控制 stream。 |
| `narrows_outer_stalls_total` | counter | — | 在这里观察到的 WAN 上传停滞。 |
| `narrows_outer_streams` | gauge | — | 已映射的 stream，包括响应还在进行中的。 |
| `narrows_outer_unknown_frames_total` | counter | — | 本进程从网络收到、因无法识别而跳过的完整帧。 |
| `narrows_outer_uplink_bytes_total` | counter | — | 调度到 WAN lane 上的帧字节，在 h2 和 TLS 之前计。 |
| `narrows_outer_uptime_seconds` | gauge | — | 服务启动以来经过的单调时间。 |
| `narrows_outer_wan_limit_bytes` | gauge | — | WAN 连接（其解码器）的额度上限。 |
| `narrows_outer_wan_used_bytes` | gauge | — | WAN 连接（其解码器）当前占用的额度。 |

## Inner

| Family | 类型 | Label | 含义 |
| --- | --- | --- | --- |
| `narrows_inner_config_reloads_total` | counter | result = success, error | 按结果统计的配置文件重载。重载失败时，当前的 digest 不变。 |
| `narrows_inner_disconnects_total` | counter | — | 已建立后又掉线的 WAN lane。 |
| `narrows_inner_downlink_bytes_total` | counter | — | 在 WAN lane 上发出的压缩 h2 body 字节。 |
| `narrows_inner_downlink_queue_limit_bytes` | gauge | — | worker 下行帧的额度上限。 |
| `narrows_inner_downlink_queue_used_bytes` | gauge | — | worker 下行帧当前占用的额度。 |
| `narrows_inner_connect_errors_total` | counter | step = tcp, tls, version, protocol | WAN lane 连接失败的次数，按握手进行到的步骤分类。 |
| `narrows_inner_draining_workers` | gauge | — | 等待结束的旧 worker 个数。 |
| `narrows_inner_failures_total` | counter | outcome, reason | inner 以失败结束的上传，由 bridge 或 worker 判定。label 的 reason 取值是[登记表](../design/observability.md#11-registry)里所有 inner 的 reason。 |
| `narrows_inner_ipc_limit_bytes` | gauge | — | 父进程到 worker 的帧的额度上限。 |
| `narrows_inner_ipc_used_bytes` | gauge | — | 父进程到 worker 的帧当前占用的额度。 |
| `narrows_inner_lane_online` | gauge | lane = 0, 1 | 每条有已建立对端的 WAN lane 为 1。 |
| `narrows_inner_lane_queues_limit_bytes` | gauge | — | 在线 lane 下行队列的额度上限。 |
| `narrows_inner_lane_queues_used_bytes` | gauge | — | 在线 lane 下行队列当前占用的额度。 |
| `narrows_inner_readers` | gauge | — | 当前 worker 里正在使用的重建 reader。 |
| `narrows_inner_stage_seconds` | histogram | stage | 本地 rebuild、connect、upstream、hold 各阶段的耗时。见下文。 |
| `narrows_inner_ready` | gauge | — | 本地的转发路径 ready 时为 1。各角色的条件见[运维](operations.md#admin-端点)。 |
| `narrows_inner_rebuild_limit_bytes` | gauge | — | 重建临时空间、批次和响应缓冲的额度上限。 |
| `narrows_inner_rebuild_used_bytes` | gauge | — | 重建临时空间、批次和响应缓冲当前占用的额度。 |
| `narrows_inner_replies_limit_bytes` | gauge | — | BASE 回复的额度上限。 |
| `narrows_inner_replies_used_bytes` | gauge | — | BASE 回复当前占用的额度。 |
| `narrows_inner_store_entries` | gauge | — | 当前 store 里已建索引的 version 数。 |
| `narrows_inner_store_errors_total` | counter | op = publish, read, checkpoint; kind = limit, disk_full, io | 跨 generation 累计的发布、读取和 checkpoint 失败。`limit` 表示 store 到了按文件系统大小算出的上限（[磁盘](configuration.md#磁盘)），`disk_full` 表示文件系统满了：这时去重停止，请求仍然成功。 |
| `narrows_inner_store_limit_bytes` | gauge | — | 预分配的 journal segment 的额度上限。 |
| `narrows_inner_store_segments` | gauge | — | 当前 volume 上的 store segment 文件数。 |
| `narrows_inner_store_used_bytes` | gauge | — | 预分配的 journal segment 当前占用的额度。 |
| `narrows_inner_stored_total` | counter | — | 跨 generation 累计的成功 journal 发布次数。 |
| `narrows_inner_streams` | gauge | — | 已映射的 stream，包括响应还在进行中的。 |
| `narrows_inner_unknown_frames_total` | counter | — | 本进程从网络收到、因无法识别而跳过的完整帧。 |
| `narrows_inner_uplink_bytes_total` | counter | — | 收到的 WAN h2 body 字节，包括 HELLO。 |
| `narrows_inner_uploads_limit_bytes` | gauge | — | worker 上传队列的额度上限。 |
| `narrows_inner_uploads_used_bytes` | gauge | — | worker 上传队列当前占用的额度。 |
| `narrows_inner_uptime_seconds` | gauge | — | 服务启动以来经过的单调时间。 |
| `narrows_inner_worker_generation` | gauge | — | 父进程启动以来最后激活的 worker 的序号。 |
| `narrows_inner_worker_ready` | gauge | — | 恢复完成的 worker 正在接受 OPEN 时为 1。 |
| `narrows_inner_worker_replies_total` | counter | outcome = base, miss, complete | worker 成功发出的最终帧，包括查询和重新规划。失败计在 `failures_total` 里。 |
| `narrows_inner_worker_streams` | gauge | — | 当前 worker 里被占用的 stream 槽位。 |

## Histogram 怎么读

每个 family 都有累积的 `_bucket{le="…"}`、`_count` 和 `_sum` 样本。延迟的桶边界（秒）是 0.0001、0.0005、0.001、0.0025、0.005、0.01、0.025、0.05、0.1、0.25、1 和 10。字节的桶边界是 128、512、1024、4096、16384、65536、262144、1048576、4194304、16777216、67108864 和 268435456。两者都包括 +Inf。

relay 在收完入站 body 之后才开始计时。两个 added 估计值，是从 relay 测到的时间里减去一段区间。区间都从收到 READY 开始（如果 HEADERS 更早，就从 HEADERS 开始）：`narrows_relay_added_first_byte_seconds` 减到收到第一个带数据的 EVENT 为止，`narrows_relay_added_end_seconds` 减到收到最终的 CLOSE 为止。这样不用复制客户的请求，就能近似扣掉上游的服务时间。但它也可能多扣掉 WAN 上的排队时间，或者把上游提前开始的工作算进来。要测量真实增加的延迟，用 benchmark：它把每个请求再直连上游重放一次，按对比较（[bench/README.md](../../bench/README.md)）。被取消的 body 没有完成样本。取消之后，producer 仍可能发完有上限的一段尾巴，所以进程级的累计值和访问日志行要等它结束才是最终值。


## 各阶段的延迟

比较 p99 时用同一个时间窗口。例如，在 outer 上查询：
`histogram_quantile(0.99, sum by (instance, stage, class, le) (rate(narrows_outer_stage_seconds_bucket[5m])))`。
outer 的 class 按被准入上传在 WAN 上的大小或其预留上限划分（不超过 64 KiB 为 small，超过为 large），上传因自己的 lane 断开而走另一条 lane 时也一样。

| 角色 | 阶段 | 区间 |
| --- | --- | --- |
| Relay | `prepare` | 从 attempt 开始，到第一次把上传交给 h2；relay 重新规划时也只计一次。 |
| Relay | `admit` | 每次把 RESERVE 交给 h2，到收到 ADMIT。不超过 64 KiB 的上传和 BASE 查询不经过 RESERVE，没有这个阶段。 |
| Relay | `remote` | 把最后的 END 交给 h2，到收到第一个 EVENT，两段链路都包括在内。 |
| Outer | `queue` | 从准入到 OPEN 第一次成功写到 WAN h2 上，包括等待预留上传的时间。 |
| Outer | `drain` | 从 OPEN 第一次成功写到 WAN h2 上，到写出该上传的 END。包括 pacing、背压、传输时间和等待 GRANT 的时间。OPEN 和 END 在同一批里写出时为零。BASE 查询没有 END。 |
| Outer | `hold` | 从 lane 上收到第一个 EVENT，到把它压缩后的批次交给 relay 的 h2。 |
| Inner | `rebuild` | 从 bridge 收到 END，到把验证过的最后一个字节放给上游的写端；空请求则到验证后发出它为止。 |
| Inner | `connect` | 成功完成的 DNS、TCP，以及可选的 TLS 建连。 |
| Inner | `upstream` | 从放出最后一个字节，到收到上游响应 body 的第一个字节。 |
| Inner | `hold` | 从上游响应 body 的第一个字节，到把压缩后的第一个 EVENT 批次交给 WAN h2，包括 IR 编码和本地 IPC。 |

一个阶段要两个端点都按顺序出现才有样本。空响应没有 body 的第一个字节。在放出最后一个字节之前就来的响应，没有 `upstream` 样本。inner worker 大约每秒上报一次池和 store 的用量样本，`connect` 随之一起上报。各区间用的是本地单调时钟，可能相互重叠，所以不要把它们相加。如果只有 relay 的 `remote` 上升，两段网络都要查。inner 的 `upstream` 上升指向上游。outer 的 `queue` 上升时，把小上传和大上传的流量与 WAN 的 pacing 速率对比。

## 嵌入 relay 时的计量

本节写给把 relay 作为库嵌入、并按上行字节计费的程序。用于结算时，每个 attempt 用一个新的 `Uplink::new(owner)`。计数器留在 owner 里，把只能用一次的 producer 传给 `send_until`。计数器记录每一次交给 h2 的字节，包括控制帧，不必等 producer 被 drop。强制关闭时，`counter.stop()` 返回冻结的字节数，并阻止之后再交给 h2 任何字节，包括排队中的 CANCEL。调用方正常取消时，仍允许发完有上限的一段尾巴。包的额外开销（packet overhead）每个 attempt 只取整一次。
