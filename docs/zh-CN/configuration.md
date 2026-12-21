[English](../configuration.md)

# 配置参考

每个角色读一个 TOML 文件：`narrows relay relay.toml`、`narrows outer outer.toml`、`narrows inner inner.toml`。从 [examples/](../../examples/) 里的文件开始改。本页列出所有的键。英文版受一个测试约束（`narrows` 可执行文件里的 `configuration_reference_matches_the_parser`）：解析器接受的键英文版漏写了，或者英文版写了解析器不接受的键，测试都会失败。中文版不受这个测试约束，与英文版不一致时以英文版为准。

对所有文件都适用的规则：

- 未知的键或表是错误，超出范围的值也是。进程不会启动；重载时保留旧配置。
- 单位写在键名里：`_bytes`、`_ms`、`_seconds`。
- 相对路径相对于进程的工作目录，而不是 TOML 文件所在的目录。
- 下文的 unit 指运行这个角色的 systemd unit；角色实际读取的是进程所在 cgroup 的内存限额（见[在 systemd 下运行](operations.md#在-systemd-下运行)）。
- **重载**一列说明改了这个键并发送 SIGHUP 后会怎样。*live* 表示新值用于新的请求和新的连接。*restart* 表示重载被拒绝，日志里是 `restart required: <key>`，旧配置保持不变。见[重载](operations.md#重载)。

## Relay

relay 是一个 HTTP 代理。它接受客户端的明文 HTTP/1.1 和 h2c（prior knowledge）。它与 outer 保持一条长期的 mTLS 连接，所有请求都走这条连接。

### Relay 顶层

| 键 | 类型 | 默认值 | 重载 | 含义 |
| --- | --- | --- | --- | --- |
| `listen` | IP:port | 必填 | restart | 给客户端的 HTTP 监听。它没有 TLS，也不认证客户端：请放在可信网络里。 |
| `outer` | host:port | 必填 | restart | outer 的 `listen` 地址。其中的 host 也是校验 outer 证书时用的名字。 |
| `memory_bytes` | integer | unit 的内存限额减 128 MiB | live | 整个 relay 的内存预算。只有要覆盖 relay 从 unit 限额推算出的值时才设它（[在 systemd 下运行](operations.md#在-systemd-下运行)）。它必须能在 `bodies` 池（见[内存预算](#内存预算)）里完整放下一个 `max_body_bytes` 大小的 body 并扫描它：至少 64 MiB（67108864），且至少是 `max_body_bytes` 的四倍；不满足时 relay 拒绝并给出最小值。见[内存预算](#内存预算)。 |
| `max_body_bytes` | integer | 必填 | live | 最大的请求 body，取值 1 到 268435456（256 MiB）。更大的 body 得到 HTTP 413。 |
| `hints` | path | 无 | restart | relay 保存 hint（它对 inner 的 store 知道些什么）的文件，每分钟和退出时各写一次。用绝对路径，放在 relay 可写的目录里，每个 relay 进程一个文件。不设的话，重启后 hint 丢失，重启后每段对话的第一个请求会多发一些字节。 |
| `retry_after_seconds` | integer | 5 | live | relay 自己发出的 503 响应里 `Retry-After` 头的值。 |
| `body_idle_timeout_seconds` | integer ≥ 1 | 30 | live | 客户端这么久没有发来 body 数据，relay 回答 408。（另外，一条连接 30 s 内没有发来完整的请求头就会被关闭，keep-alive 的两个请求之间也算。） |
| `allow_anonymous` | boolean | false | live | 为 false 时，没有凭据的请求得到 401。为 true 时，所有这样的请求共用一个租户。 |
| `tenant_header` | header name | 无 | live | 额外参与租户计算的一个头，见[租户](#租户)。设了它，它就是必需的：没有这个头的请求得到 401，除非 `allow_anonymous` 为 true。 |
| `session_header` | header name | 无 | live | relay 随每个请求发送这个头的值的哈希。narrows 0.1.0 里没有任何决策依赖它。 |
| `[tls]` | table | 必填 | live | relay 连接 outer 用的客户端证书。见 [`[tls]` 和 `[wan_tls]`](#tls-和-wan_tls)。 |
| `[[routes]]` | array of tables | 必填 | live | 请求发往哪里。至少一条。 |
| `[admin]` | table | 无 | restart | 只读的 HTTP，提供状态和 metric。见 [`[admin]`](#admin)。 |
| `[log]` | table | 默认值 | live | 见 [`[log]`](#log)。 |

### Relay `[[routes]]`

relay 按文件中的顺序检查路由，用第一条匹配的。没有路由匹配的请求得到 404。每条路由要有 `host`、`prefix` 或两者都有。

| 键 | 类型 | 默认值 | 重载 | 含义 |
| --- | --- | --- | --- | --- |
| `host` | host name | 无 | live | 匹配请求的 host（取自 URI 或 `Host` 头），不区分大小写，忽略端口。写 host 时不带端口。把 relay 当作 base URL 的客户端，发来的 host 是 relay 自己的主机名，所以多数部署按 `prefix` 路由。 |
| `prefix` | string | 无 | live | 请求路径以这个字符串开头时匹配；它必须以 `/` 开头。这是纯字符串匹配：`/v1` 也匹配 `/v10`。路径原样转发。 |
| `target` | URL | 必填 | live | 接收请求的上游，写成 inner 看到的样子：`http://host[:port]`、`https://host[:port]`，或者 `IP:port`，它是 `http://IP:port` 的简写。不带路径。inner 的 `allowlist` 必须允许它：host 是 IP 地址的 target，与地址和端口都相同的条目匹配；主机名只匹配 `["*"]`。 |

inner 对上游讲 HTTP/1.1，每个请求开一条新连接。它把 `Host` 头设为 target 的 host 和端口，并按 body 设置 `Content-Length`。逐跳头（`Connection` 及其列出的头、`Keep-Alive`、`Proxy-Connection`、`Proxy-Authenticate`、`Proxy-Authorization`、`TE`、`Trailer`、`Transfer-Encoding`、`Upgrade`）和 `Expect` 在途中被去掉。其他头，包括凭据，原样通过。对 `https`，它用内置的 Mozilla 根证书库验证上游的证书。

带主机名的 target，例如 `https://api.anthropic.com`，只有在 inner 的 `allowlist` 为 `["*"]` 时才能用，因为 allowlist 里存的是 IP 地址。这时 inner 会连接路由里写的任何地址，所以要管住谁能连到 outer（relay 证书），以及谁能修改 relay 的配置。

### 租户

租户是隔离的单位：relay 和 inner 只在同一租户内复用请求字节，outer 在租户之间公平地分配 WAN 容量。租户是下列头中非空值的哈希：`tenant_header`（如果配置了）、`Authorization` 和 `x-api-key`。

- 这些头的值相同的请求属于同一租户。API key 不同的请求一定是不同的租户，即使 `tenant_header` 的值相同。
- 配置了 `tenant_header` 时，请求必须带上它；带了它，不带 API key 也可以。没有配置 `tenant_header` 时，请求需要带 `Authorization` 或 `x-api-key`。
- 缺少必需头的请求得到 401；如果 `allow_anonymous` 为 true，则归入租户 0。

租户不是授权检查：只要带了这些头，relay 就放行，凭据是否有效由上游判断。

relay 把所有头，包括凭据，原样转给上游。它从不保存或记录这些头。

## Outer

outer 在 `listen` 上接受 relay，在 `wan_listen` 上接受 inner 的两条 WAN 连接。它把上传调度到 WAN 上，没有磁盘状态。

### Outer 顶层

| 键 | 类型 | 默认值 | 重载 | 含义 |
| --- | --- | --- | --- | --- |
| `listen` | IP:port | 必填 | restart | 给 relay 的 mTLS 监听。 |
| `wan_listen` | IP:port | 必填 | restart | 给 inner 的监听。必须是具体的地址和端口，不能是 `0.0.0.0`、`::` 或端口 0。`tunnel = true` 时还必须是私有地址（RFC 1918、100.64.0.0/10、link-local、loopback，或 IPv6 unique-local）。 |
| `memory_bytes` | integer | unit 的内存限额减 128 MiB | restart | 整个 outer 的内存预算。其中为握手池的每个位置预留 64 KiB；握手池里是还没完成认证的连接。只有要覆盖 outer 从 unit 限额推算出的值时才设它（[在 systemd 下运行](operations.md#在-systemd-下运行)）。低于 outer 算出的最小值（约 71 MiB）时，它拒绝启动并给出这个值。见[内存预算](#内存预算)。 |
| `tunnel` | boolean | false | restart | 只有当 WAN 路径本身已经是认证过、加密的隧道时才设为 true；这时 WAN hop 不用 TLS。`tunnel = true` 和 `[wan_tls]` 二选一，不能都设。 |
| `[tls]` | table | 必填 | live | outer 向 relay 出示的服务端证书，以及签发 relay 客户端证书的 CA。 |
| `[wan_tls]` | table | 无 | live | outer 向 inner 出示的服务端证书，以及签发 inner 客户端证书的 CA。添加或删除这张表需要重启。 |
| `[limits]` | table | 默认值 | live | WAN 的 pacing 和准入。 |
| `[compression]` | table | level 5、window_log 20 | live | outer 发给每个 relay 的响应的压缩。新的 relay 连接使用新值。 |
| `[admin]` | table | 无 | restart | 见 [`[admin]`](#admin)。 |
| `[log]` | table | 默认值 | live | 见 [`[log]`](#log)。 |

### Outer `[limits]`

一个上传就是一个正在发往 inner 的请求 body。它编码后在线路上（on the wire）不超过 64 KiB 时算*小*上传，否则算*大*上传。outer 拒绝一个上传时，relay 回答 503 并带 `Retry-After`。如果 WAN 中保证给大上传的那部分无法在请求的 120 秒期限内送完一个大上传，outer 也会一开始就拒绝它（见 [README](../../README.zh-CN.md#保证和限制) 里的时间限制）。这些键的修改立即生效，对已经在排队的上传也生效。

| 键 | 类型 | 默认值 | 重载 | 含义 |
| --- | --- | --- | --- | --- |
| `rate_bytes_per_second` | integer | 3750000（30 Mbit/s） | live | narrows 可以使用的 WAN 上行容量，取值 125000 到 1250000000。设成链路的容量；如果链路上还有别的流量，设成 narrows 分到的那一份。outer 也会测量链路，并按测量值和本值中较小者的 90 % 发送。 |
| `max_wait_ms` | integer | 100 | live | 最大 1000。当小上传队列发完需要的时间超过这个值时，outer 拒绝新的上传，小上传和大上传都拒绝。值越大，排队越多，拒绝越少。 |
| `large_share_percent` | integer | 30 | live | 取值 1 到 99。小上传和大上传争用时，大上传保底能用的 WAN 速率份额。准入大上传时只按这一份计算，所以它也决定了能按时送达的最大上传。 |
| `cancel_bytes` | integer | 1048576（1 MiB） | live | 客户端取消请求时，outer 仍可能把它的上传发完，让 inner 存下这个 body。上传剩下的部分不超过 `cancel_bytes` 时它会这样做。 |
| `cancel_ms` | integer | 1000 | live | 最大 120000。上传剩下的部分按当前速度能在这个时间内发完时，outer 也会把被取消的上传发完。 |

### Outer `[compression]`

| 键 | 类型 | 默认值 | 重载 | 含义 |
| --- | --- | --- | --- | --- |
| `level` | integer | 5 | live | zstd 级别，取值 −5 到 5。 |
| `window_log` | integer | 20 | live | zstd 窗口大小，以 2 的幂表示，取值 10 到 23。每条 relay 连接从 outer 的内存预算里预留 6 MiB 加 2^`window_log` 字节。 |

写这张表时，两个键都要设。

## Inner

inner 主动连接 outer，用它的 store 和上传来的字节重建每个请求，再发给上游。它以一个父进程加一个 worker 进程的方式运行；store 归 worker 所有。

### Inner 顶层

| 键 | 类型 | 默认值 | 重载 | 含义 |
| --- | --- | --- | --- | --- |
| `outer` | IP:port | 必填 | restart | outer 的 `wan_listen`。是 IP 地址，不是主机名。`tunnel = true` 时必须是私有地址，规则同 `wan_listen`。 |
| `memory_bytes` | integer | unit 内存限额减 128 MiB 后的一半 | restart | 父进程加当前 worker 的内存预算；交接时，正在 drain 的旧 worker 另外占着自己的一份，所以取一半。至少 38797312（37 MiB）。只有要覆盖 inner 从 unit 限额推算出的值时才设它（[在 systemd 下运行](operations.md#在-systemd-下运行)）。见[内存预算](#内存预算)。 |
| `tunnel` | boolean | false | restart | 同 outer。`tunnel = true` 和「`[wan_tls]` 加 `server_name`」二选一。 |
| `server_name` | DNS name or IP | 无 | restart | 校验 outer 的 WAN 证书时用的名字。用 `[wan_tls]` 时必填，`tunnel = true` 时不允许设。 |
| `[wan_tls]` | table | 无 | live | inner 的客户端证书，以及签发 outer WAN 证书的 CA。添加或删除这张表需要重启。 |
| `[worker]` | table | 必填 | 见下 | store 和上游的策略。 |
| `[compression]` | table | level 3、window_log 20 | live | inner 发给 outer 的响应的压缩。新的 WAN 连接使用新值。 |
| `[admin]` | table | 无 | restart | 见 [`[admin]`](#admin)。 |
| `[log]` | table | 默认值 | live | 见 [`[log]`](#log)。 |

### Inner `[worker]`

| 键 | 类型 | 默认值 | 重载 | 含义 |
| --- | --- | --- | --- | --- |
| `store` | path | 必填 | restart | store 用的目录，必须已存在。给它单独的文件系统；见[磁盘](#磁盘)。store 里存着请求 body，所以把目录设为私有（mode 0700）。 |
| `allowlist` | list of IP:port, or `["*"]` | 必填 | live | inner 可以连接的上游。target 必须与某一项完全一致，所以带主机名的 target 会被拒绝。只写 `["*"]` 时允许任何 target，包括主机名和云厂商的 metadata 地址；inner 启动时会记一条警告。列表为空时不启动。 |
| `upstream_write_ms` | integer ≥ 1 | 1000 | live | 上游停止读取请求 body（TCP 背压）多久之后，inner 让请求以 `inner_upstream_stall` 失败。对所有上游都一样，不论 HTTPS 还是明文 HTTP、公网还是内网。它只用来识别已经不再读取的上游，不用来限制读得慢的上游：暂停的读端占着的 reader 槽位和窗口额度，本来就各有上限。 |

### Inner `[compression]`

| 键 | 类型 | 默认值 | 重载 | 含义 |
| --- | --- | --- | --- | --- |
| `level` | integer | 3 | live | zstd 级别，取值 −5 到 5。 |
| `window_log` | integer | 20 | live | zstd 窗口大小，以 2 的幂表示，取值 10 到 23。 |

写这张表时，两个键都要设。

## 共用的表

### `[tls]` 和 `[wan_tls]`

两张表有相同的三个键，都是 PEM 文件路径，都必填。启动时和每次重载时都会重新读这些文件。

| 键 | 类型 | 默认值 | 重载 | 含义 |
| --- | --- | --- | --- | --- |
| `ca` | path | 必填 | live | 一张或多张 CA 证书。对端的证书必须能链到其中一张。 |
| `cert` | path | 必填 | live | 本进程的证书链，叶子证书在前。 |
| `key` | path | 必填 | live | 叶子证书的私钥（PKCS#8、SEC1 或 PKCS#1）。 |

有两组相互独立的证书：

- **relay hop。** outer 的 `[tls]` 放服务端证书，它要对 relay 的 `outer` 键里的 host 有效。relay 的 `[tls]` 放客户端证书。每一端的 `ca` 必须签发了另一端的证书。
- **WAN hop**（`tunnel = true` 时没有）。outer 的 `[wan_tls]` 放服务端证书，它要对 inner 的 `server_name` 有效。inner 的 `[wan_tls]` 放客户端证书。同样，每一端的 `ca` 签发另一端的证书。

### `[admin]`

不写这张表就关闭 admin 监听。每个进程需要自己的端口。它没有认证，也不能通过它修改任何东西；把它绑在 loopback 或管理网络上。各个端点见[监控](operations.md#监控)。

| 键 | 类型 | 默认值 | 重载 | 含义 |
| --- | --- | --- | --- | --- |
| `listen` | IP:port | 必填 | restart | admin 的 HTTP 监听。 |

### `[log]`

日志写到 stderr。见[日志](operations.md#日志)。

| 键 | 类型 | 默认值 | 重载 | 含义 |
| --- | --- | --- | --- | --- |
| `level` | string | `info` | live | `error`、`warn`、`info`、`debug` 之一。错误以及启动、停止、重载事件，在任何级别下都会记录。 |
| `access` | boolean | false | live | 仅 relay：每个 HTTP 请求一行，记录大小、耗时和结果，从不记录内容或头。outer 和 inner 忽略它。 |

## 内存预算

每个角色在启动时把它的 `memory_bytes` 分成固定的几个池（relay 在重载时也会重新分）。TOML 没有设 `memory_bytes` 时，它等于 unit 的内存限额减 128 MiB（[在 systemd 下运行](operations.md#在-systemd-下运行)）。在池里拿不到空间的工作被拒绝或等待；没有哪个池会超出它的份额。这些池只计 narrows 为请求分配的内存，不是整个进程：RSS 会更高，多出的是分配器留着的内存、线程栈、TLS 状态和 inner 的 store 索引，那 128 MiB 就是给它们的。*名字*一列是池在 `/status` 里的名字，也是 `narrows_<role>_<name>_limit_bytes` 和 `_used_bytes` 这两个 metric 里的名字。各表最后一列的数值按 relay 预算 1 GiB、outer 传输预算（`memory_bytes` 减去握手池，见下）768 MiB、inner 532 MiB（这时每份正好 16 MiB）计算。

**Relay**

| 池 | 名字 | 份额 | 1 GiB 时 |
| --- | --- | --- | --- |
| 收到的 HTTP body | `bodies` | 1/4 | 256 MiB |
| 已接受的客户端 socket，每个 256 KiB | `h2_windows` | 1/4 | 256 MiB，约 1,000 个 socket |
| 到 outer 的连接 | `links` | 16 MiB，取自为它留出的 1/4（其余不用） | 16 MiB |
| 扫描、diff、压缩、响应解码 | `work` | 1/8，最多 128 MiB | 128 MiB |
| 编码后的上传 | `encoded` | 13/128，最多 256 MiB | 104 MiB |
| 上传的元数据 | `metadata` | 1/128，最多 64 MiB | 8 MiB |
| 响应 | `responses` | 1/128，最多 64 MiB | 8 MiB |
| Hint | `hints` | 1/128，最多 128 MiB | 8 MiB |

这些池加起来小于 `memory_bytes`，因为到 outer 的连接只用了它那四分之一里的 16 MiB。超出 `h2_windows` 池的客户端 socket 一被接受就会被关闭。

relay 一边发送大 body，一边逐块编码它；每块只在写出之前占用 `encoded` 里的空间，所以这个池不限制 body 的大小。多个上传等待空间时，每个租户分到相等的一份（[uplink.md §8](../design/uplink.md)）。`metadata` 也按同样方式分配，每个 attempt 从开始到结束一直占着它的那份：超出本租户份额的 attempt 以 `relay_metadata` 被拒绝。大上传还受 WAN 时间限制，见 [Outer `[limits]`](#outer-limits)。

**Outer**。握手池里是还没完成认证的连接（见[网络](operations.md#网络)），每个位置预留 64 KiB；1 GiB 时是 4096 个位置、256 MiB。剩下的部分是传输预算，分成 24 份：下表的池占 23 份，最后 1 份是余量。传输预算低于 256 MiB 时，两条 WAN 连接保留它们的 32 MiB，其他池按同样比例分剩下的部分。

| 池 | 名字 | 占传输预算的份额 | 768 MiB 时 |
| --- | --- | --- | --- |
| relay 连接，每条 6 MiB + 2^`window_log` | `connections` | 14/24 | 448 MiB：`window_log` 20 时 64 条连接 |
| 上传解析器（满了就等待） | `parsers` | 2/24 | 64 MiB |
| 待处理的上传请求（满了就拒绝） | `opens` | 1/24 | 32 MiB |
| 排队发给 relay 的回复，其中 4 MiB 给控制帧 | `relay_queue` | 2/24 | 64 MiB |
| 正在发送的压缩回复 | `packed` | 2/24 | 64 MiB |
| WAN 连接，每条 16 MiB | `wan` | 2/24，保持在 32 到 64 MiB 之间 | 64 MiB |

outer 最多接受 64 条 relay 连接；这个数是固定的。`window_log` 很大或 `memory_bytes` 很小时，`connections` 池能容纳的连接会更少。超出限制的 relay 连接在 TLS 握手时失败。

**Inner**。留出 4 MiB 给 store 的维护；其余分成 33 份。

| 池 | 名字 | 份数 | 532 MiB 时 |
| --- | --- | --- | --- |
| 重建请求、响应的临时空间 | `rebuild` | 20 | 320 MiB |
| 带 base 建议的回复 | `replies` | 1 | 16 MiB |
| 等待 worker 处理的上传 | `uploads` | 2 | 32 MiB |
| 等待 WAN 发送的响应 | `downlink_queue` | 4 | 64 MiB |
| 父进程到 worker | `ipc` | 2 | 32 MiB |
| 两条 WAN 连接各一份，每份的 1/16 给控制帧 | `lane_queues` | 每条 2 | 两条共 64 MiB |

`lane_queues` 只计在线的 lane。每份最多 1 GiB，所以在 inner 上，超过约 33 GiB 的内存用不上。

inner 交接期间，旧 worker 在新 worker 之外继续占着自己的内存，直到它的最后一个响应结束。因此推算出的 `memory_bytes` 是限额减 128 MiB 后的一半；TOML 里设的值包括父进程和一个 worker，所以要留出两倍的空间。

## 磁盘

只有 inner 用磁盘存请求数据（relay 的 `hints` 文件很小）。store 写 256 MiB 的文件，每个文件在创建时整个预分配好，并且只在需要空间时一个一个地创建。它按 `store` 所在文件系统的大小（总大小，不是空闲空间）算出一个上限，到上限就不再创建文件：

    cap = 70 % of the filesystem size − 313 MiB

即：上限 = 文件系统大小的 70 % − 313 MiB。上限之外、70 % 以内的那 313 MiB 用来放 store 的 checkpoint。上限必须至少容得下两个文件，所以文件系统至少要约 1.2 GiB。store 不看空闲空间，所以同一文件系统上的其他数据可能让它的写入失败：生产环境给它单独的文件系统。

存下的 body 在最后一次使用一小时后过期，空间会被重用。store 到达上限时，新的 body 不再存下，请求照常到达上游。
