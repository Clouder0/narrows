[English](../operations.md)

# 运维

怎样部署、修改、升级、观察和修复一套 narrows。所有配置键见[配置参考](configuration.md)；所有 metric 见 [Metrics 参考](metrics.md)。

## 部署

### 各角色放在哪

```text
clients → relay ── mTLS ── outer ══ WAN ══ inner → upstream
         └──── client side ────┘          └─ upstream side ─┘
```

- **Relay**：靠近客户端，放在你信任的网络里，因为它的 HTTP 监听没有 TLS，也没有认证。可以每台客户端主机跑一个 relay，也可以大家共用一个。
- **Outer**：在 WAN 的客户端一侧，relay 和 inner 都要能连到它。它不在磁盘上存任何东西。多个 relay 可以共用一个 outer，最多 64 条 relay 连接（见[内存预算](configuration.md#内存预算)）。
- **Inner**：靠近上游。两条 WAN 连接都由它主动连向 outer，所以它不需要开放入站端口。它需要一个单独的文件系统放 store。每个 outer 只能配一个 inner：已有 inner 连着时，outer 拒绝其他 inner。

0.1.0 没有故障切换。如果 inner 所在的主机坏了，在另一台主机上用空的 store 和同一个 outer 地址启动一个 inner；等旧 inner 的连接都断开后，outer 就会接受它。复用从空 store 重新开始。

### 网络

| 从 | 到 | 端口（键） | 协议 |
| --- | --- | --- | --- |
| 客户端 | relay | relay `listen` | HTTP/1.1 或 h2c |
| relay | outer | outer `listen` | h2 over mTLS |
| inner | outer | outer `wan_listen` | 两条 h2 连接（lane），mTLS 或在你的隧道里 |
| inner | 上游 | 每条路由的 `target` | HTTP/1.1 或 HTTPS |
| 监控 | 任一角色 | `[admin] listen` | HTTP，只读 |

只有当 outer 和 inner 之间已经走一条认证过、加密的隧道（例如 WireGuard）时，才用 `tunnel = true`。这时 narrows 拒绝在 WAN hop 上使用公网地址。tunnel 模式下，没有 inner 在线时，outer 会把第一个连进来的主机当作它的 inner，所以只能让 inner 连得到 `wan_listen`。

outer 的两个端口在认证之前就得接受连接，所以没有凭据的对端也能连上来，而且可以随意建立连接。一条连接只有在完成认证后才占用 relay 或 lane 的位置：relay 要完成 TLS 握手，inner 要发完 HELLO。在那之前，它在一个握手池里最多等 3 s；两个端口共用这个池。池的位置数取三者中最小的：outer 打开文件数上限的一半、`memory_bytes` 的四分之一按每个位置 64 KiB 折算的数量、4096。池满时，每条新连接会挤掉等得最久的那条。一个 150 ms RTT 的正常对端完成握手前大约要在池里待 1 s；攻击者要把它挤出去，每秒得建 4000 多条新连接（`LimitNOFILE=4096` 时是 2000 条）。等待中的连接最多读 8 KiB：relay 或 inner 的 ClientHello 和证书必须放得下，P-256 证书链绰绰有余（测试里是 2.4 KiB）；读得更多就关闭连接。这样每个位置最多占 64 KiB，`memory_bytes` 为每个位置都预留了这么多（[在 systemd 下运行](#在-systemd-下运行)）。`narrows_outer_handshakes` 显示池的占用，`narrows_outer_handshakes_limit` 显示位置数，`narrows_outer_handshakes_evicted_total` 显示被挤掉的次数。与每个角色一样，outer 启动时把打开文件数的软上限提到硬上限。如果你知道 relay 和 inner 的地址，再在两个端口前面的防火墙上只放行这些地址。

持有 relay 证书的人可以在请求里自称任何租户：relay 说是哪个租户就是哪个。这样的证书能读到每个租户存下的请求：以某个租户的名义发一个请求，让它的开头（前 4 KiB 或更多）与一个已存的请求相同；inner 会把那个已存的 body 作为 base 推荐出来，它的字节随后就能被复制进一个发往 inner 的 `allowlist` 允许的任一上游的请求，包括证书持有者自己运行的上游。要像对待所有租户流量的凭据那样对待 relay 的私钥。

### 接入客户端

把每个客户端的 API base URL 指向 relay，例如 `ANTHROPIC_BASE_URL=http://relay.internal:8080`，或 OpenAI 客户端的 `base_url`。不要把 relay 配成 HTTP 代理（`HTTP_PROXY`）：那样客户端会为 HTTPS 发送 CONNECT，relay 回答 405。relay 按路径（路由设了 host 时还按 host）选路由；inner 把请求发给路由的 `target`，并把 `Host` 头设为 target。凭据原样通过。

### 证书

relay hop 始终用双向 TLS。WAN hop 也用双向 TLS，除非 `tunnel = true`。每个 hop 用单独的 CA，这样 relay 证书就不能用在 WAN hop 上。哪个文件放在哪里，见 [`[tls]` 和 `[wan_tls]`](configuration.md#tls-和-wan_tls)。[快速上手](../../README.zh-CN.md#快速上手一台机器跑三个角色)演示了怎样用 OpenSSL 生成测试证书。

narrows 不会在证书过期前发出警告；请自己监控证书有效期。续期时，替换文件并发送 SIGHUP：每次重载都会重新读这些文件，新的连接使用新证书。已建立的连接在重连之前继续用旧证书；要让所有连接都用新证书，就重启这个角色。

### store 所在的卷

给 inner 单独一个文件系统，至少 1.2 GiB，只挂载给 store 用。store 按文件系统的总大小确定自己的大小，不检查空闲空间，所以同一文件系统上的其他数据可能让写入失败。store 里的请求 body 会保留约一小时：把目录设为 mode 0700，属主是运行 inner 的用户。见[磁盘](configuration.md#磁盘)。

保持 inner 的时钟同步，不要让它往回跳超过 5 秒。inner 发现时钟倒退时，会丢弃整个 store，因为它不能再信任 store 里的过期时间。

### 在 systemd 下运行

建一个系统用户（这里叫 `narrows`），让它能读 TOML 和私钥文件，能写 store 目录（inner）和 hints 文件所在的目录（relay）。每个角色一个 unit。inner 运行一个父进程和一个 worker 进程；两者都在 unit 的 control group 里，一起停止。

```ini
# /etc/systemd/system/narrows-inner.service
[Unit]
Description=narrows inner
After=network-online.target
Wants=network-online.target

[Service]
User=narrows
WorkingDirectory=/etc/narrows
ExecStart=/usr/local/bin/narrows inner /etc/narrows/inner.toml
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
MemoryHigh=2G
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

relay 和 outer 用同样的 unit，把 `ExecStart` 里的角色换成 `relay` 或 `outer`。TOML 里的相对路径相对于 `WorkingDirectory`；relay 的 `hints` 要用绝对路径，放在 `narrows` 用户可写的目录里，例如 `/var/lib/narrows-relay/`。每个进程的日志写到 stderr，由 journald 收集。`Restart=on-failure` 对 inner 很重要：它的 worker 死掉时，父进程以错误退出，由 systemd 重新启动。

每个 unit 都设 `MemoryHigh`：内存方面，每个角色只需要这一个数。socket 方面只需要 `LimitNOFILE`：每个角色启动时把打开文件数的软上限提到硬上限，outer 的握手池由它和内存一起决定。每个角色在启动时按这些限额确定自己的大小：

- 内存限额 L 是 unit 所在 cgroup 及其上每一层 slice 的 `memory.high` 或 `memory.max` 中最小的那个（即 systemd 的 `MemoryHigh` 和 `MemoryMax`），并且不超过主机内存（/proc/meminfo 里的 `MemTotal`）。outer 和 relay 的 `memory_bytes` = L − 128 MiB；inner 的是 (L − 128 MiB) / 2，因为交接时旧 worker 在新 worker 旁边保有自己的预算：所有可能同时运行的部分都放得进 L。那 128 MiB 是进程在各个池之外占用的内存：进程本身（空闲时约 20 MiB RSS）、分配器留着的内存、线程栈、已认证连接的 TLS 状态、内核的 socket 内存（cgroup v2 把它算在 unit 头上），以及 inner 的 store 索引和 page cache。`MemTotal` 只给 cgroup 限额封顶，不是没有限额时的后备值。TOML 顶层的 `memory_bytes` 会取代推算出的值。既没有 cgroup 限额也没有 `memory_bytes` 时，角色拒绝启动，并说明要设什么。
- outer 握手池的位置数是打开文件数上限的一半，同时不超过 `memory_bytes` 的四分之一按每个位置 64 KiB 折算的数量，也不超过 4096；至少 16。`memory_bytes` 为每个位置预留 64 KiB，所以握手洪泛和占满的传输池加在一起，也不会超出 `memory_bytes`。剩下的是传输预算 T，按[内存预算](configuration.md#内存预算)里的方式划分。
- relay 在它能用的每个核上跑一个线程（`CPUQuota` 也算在内）；outer 和 inner 各只跑一个线程。
- 低于最小值时，角色拒绝启动，并打印最小的 `memory_bytes`：outer 约 71 MiB（两个 WAN 解码器，加一条用最大 `window_log` 的 relay 连接）；inner 每个 worker 37 MiB（对应限额 202 MiB）；relay 是能在 `bodies` 那四分之一里完整放下一个 `max_body_bytes` 大小的 body 并扫描它的最小预算（至少 64 MiB；示例的 body 上限是 64 MiB，对应 256 MiB）。限额要再加 128 MiB。预算高于最小值但不宽裕时，各个池按比例变小，而不是拒绝启动。
- 在 inner 上要设 `MemoryHigh`，不要只设 `MemoryMax`：store 的 page cache 计入 cgroup，超过 `MemoryHigh` 时内核会回收它，而不是杀掉 inner。如果要设 `MemoryMax`，把它设得比 `MemoryHigh` 高。

`narrows <role> capacity FILE` 打印该角色推算出的结果，不绑定端口，也不发起连接；要在 unit 的 cgroup 里运行它（例如 `systemd-run --scope -p MemoryHigh=384M narrows outer capacity outer.toml`）。每个角色启动时也会记一行 `capacity role=... memory_bytes=... from=cgroup limit_bytes=... generations=...`，`/status` 里能看到每个池。在 inner 上，`capacity` 还会打印 `handover_total_bytes`，即两个 worker 的预算之和。每重建一个大上传，大约占 rebuild 池 9.25 MiB，所以 384 MiB 大约能同时重建 8 个。

| `MemoryHigh` | outer 和 relay 的 `memory_bytes` | outer 握手位置数 | outer 传输预算 T | relay `bodies` | inner 每个 worker 的 `memory_bytes` | inner rebuild 池 |
| --- | --- | --- | --- | --- | --- | --- |
| 384 MiB | 256 MiB | 1024 | 192 MiB | 64 MiB | 128 MiB | 75 MiB |
| 2 GiB | 1920 MiB | 4096 | 1664 MiB | 480 MiB | 960 MiB | 579 MiB |
| 8 GiB | 8064 MiB | 4096 | 7808 MiB | 2016 MiB | 4032 MiB | 2441 MiB |

表中的握手位置数假定打开文件数的软上限至少是所示位置数的两倍。表里的数字是在这些限额下用 `capacity` 得出的。

各角色可以按任意顺序启动。relay 和 inner 会不断重连 outer（每 100 ms 一次，逐步退避到 2 s），直到它起来。

### 首次检查

三个角色都启动后：

1. outer 和 inner 各自记录 `WAN lane=0 online` 和 `WAN lane=1 online`。inner 记录 `ready in ... generation=1`。relay 记录 `outer connected`。
2. 如果 relay 有 `[admin]` 表，`curl http://<relay admin address>/readyz` 返回 `ready`。
3. 可选：用合成数据测一遍整条路径。在 inner 那一侧运行 `narrows check upstream IP:PORT`。如果 inner 的 `allowlist` 还没有允许这个 `IP:PORT`，把它加进列表并重载。在一台 relay 主机上，用 relay 的证书文件运行 `narrows check relay OUTER:PORT CA.pem CLIENT.pem CLIENT.key IP:PORT`。它自己作为一个 relay 连接 outer（不经过 relay 进程），发送 20 轮合成对话，每秒一轮；`IP:PORT` 后面还可以跟两个可选参数，分别设轮数和间隔（ms）。退出码 0 表示每个回答都对得上，并且后面几轮复用了前面的内容。`narrows check --help` 解释各个参数和退出码。如果你加了测试用的条目，删掉它，再重载一次。

## 重载

修改配置时，替换 TOML 文件（写一个新文件，再 rename 覆盖旧文件），然后给进程发 SIGHUP：`systemctl reload narrows-<role>`。对 inner，信号发给父进程，也就是 unit 的主进程。

- 新文件有效时，它用于新的请求和新的连接。进行中的请求按旧设置完成。
- 新文件无效，或者改了需要重启的键时，进程保留旧配置，并记录 `config reload error reason=...`。`restart required: <key>` 会给出键名。配置参考给每个键标了 *live* 或 *restart*。
- 在 `/status`（`last_reload`、`config_digest`）或 `config_reloads_total` metric 里查看结果。

没有只校验文件的命令。进程在启动时和每次重载时检查文件，被拒绝的重载不会改变任何东西。

调低 relay 的内存预算不会削减已经在用的内存：新的预算随请求结束逐步生效。

outer `[limits]` 的修改立即生效，对已经在排队的上传也生效。

文件**未改动**（字节完全相同）时给 inner 发 SIGHUP，会触发一次**交接**（handover）：父进程从同一路径的 `narrows` 可执行文件启动一个新的 worker 进程；旧 worker 保存 store 的状态，不再接收新请求；新 worker 接管 store；旧 worker 继续把正在发送的响应发完。在 inner 上换一个重新构建的同版本可执行文件，就用这个办法。改动过的文件只会应用新设置；如果还想交接，不改文件，再发一次 SIGHUP。

- 切换期间，新请求可能短暂被拒绝（503，reason 为 `inner_recovering`）；5 秒后还在送往旧 worker 的上传会被切断。进行中的响应会继续。
- inner 记录 `switching`、`drained` 和 `ready in ... generation=N`。`last_reload` 只说明文件被接受了；要确认交接完成，看 `/status` 里的 generation 或 `narrows_inner_worker_generation`。
- 如果新 worker 启动失败，或者旧 worker 无法保存 store 的状态（`handover aborted, checkpoint failed`），旧 worker 继续工作。如果新 worker 在旧 worker 释放了 store 之后失败，inner 退出，由 systemd 重启它。

停止进程（SIGTERM 或 SIGINT）不是优雅退出：进行中的请求会失败，客户端看到 503、连接重置，或提前结束的响应。没有 drain。在流量低的时候重启 relay 或 outer。relay 退出前会保存它的 hints 文件。

## 升级

narrows 的不同版本之间不兼容：每个 relay、outer 和 inner 都要运行同一个版本。各角色连接时，outer 比较 wire format；不一致时它记录 `connect failed peer=... step=version ... peer speaks a different narrows wire format`，并在发出自己的 HELLO 之后拒绝对端。双方都会记录这次不一致，发起连接的一方把它计入 `step="version"`。wire format 相同只说明能连上，不保证兼容。inner 的 store 和 relay 的 hints 文件的格式也可能随版本变化。所有角色一起升级：

1. 停掉每个 relay、outer 和 inner。在第 4 步之前，客户端会得到 503 或连接错误。
2. 在每台主机上安装新的可执行文件。用 `install` 或 `mv` 替换文件，它们会给文件一个新的 inode；直接复制覆盖正在运行的可执行文件会失败。
3. 清空 inner 的 store 目录，删除每个 relay 的 hints 文件。只有发布说明写明 store 和 hint 的格式没变时才能跳过这一步。从空的开始总是安全的：接下来的一个小时里，store 重新填充，跨 WAN 的字节会多一些。
4. 启动 outer、inner 和各个 relay。
5. 做[首次检查](#首次检查)。

回滚时，用旧的可执行文件做同样的步骤。

0.1.0 打 tag 之后，store 格式从 NR1 改成了 NR2：journal 现在会保存 relay 压缩过的 literal。变更前后的可执行文件都报告版本 0.1.0，wire format 也相同，只有 inner 的 store 不同。所以跨越这次变更时只重启 inner，各 relay 和 outer 继续运行：

- 升级 inner：用新的可执行文件重启它即可。它启动时会自己清空 NR1 的 store，并记录 `store format NR1 replaced by NR2, volume invalidated new_volume=...`；随后各 relay 丢掉旧 volume 的 hint，随着客户端发来请求，复用会恢复。
- 回滚之前必须先清空 store。旧版本的 inner 拒绝 NR2 的 store：它记录 `store open failed`，并以 `invalid volume record` 退出。停掉 inner，清空它的 store 目录（第 3 步），再启动旧的可执行文件。store 只是 base 的缓存，正确性不依赖其中任何东西。

下面关于同一版本重新构建的说明，不适用于跨越 store 格式变更的两个可执行文件，即使它们报告的版本相同：按上面的方式重启。

同一版本重新构建的可执行文件（例如换了分配器）不需要这样做：替换文件，给 inner 发 SIGHUP 做一次交接，再重启 relay 和 outer。

## 监控

### Admin 端点

给每个角色加一张 `[admin]` 表，就会在单独的端口上提供只读的 HTTP。示例文件里各有一张，已注释掉，端口分别是 9801（relay）、9802（outer）和 9803（inner）。把它放在 loopback 或管理网络上；它没有认证。

| GET | 返回 |
| --- | --- |
| `/healthz` | 进程还能应答时返回 200。 |
| `/readyz` | 角色能转发请求时返回 200 `ready`，否则返回 503。 |
| `/status` | JSON：角色、版本、运行时间、`config_digest`（TOML 文件的 BLAKE3）、`last_reload`、是否 ready、各内存池，以及该角色的连接和 worker 状态。 |
| `/metrics` | Prometheus 文本格式，见 [metric 参考](metrics.md)。[examples/grafana.json](../../examples/grafana.json) 是配套的 Grafana dashboard。 |

`narrows status 127.0.0.1:9801` 把 `/status` 打印成格式化的 JSON。

各角色什么时候算 ready：

- **Relay**：它与 outer 之间有一条活着的连接，并且 outer 报告有可用的 inner。
- **Outer**：至少一条 WAN 连接报告有一个正常工作的 inner worker。
- **Inner**：它的 worker 已经打开 store 并接收请求，并且至少有一条 WAN 连接是通的。

inner 每秒报告一次状态，空闲时也一样。三秒收不到报告，outer 就不再 ready，它的 relay 也随之不再 ready。readiness 不检查上游，也不保证某个具体请求一定有空间。

### 告警

通过 Prometheus 的 `rule_files` 加载 [prometheus-rules.yml](../../examples/prometheus-rules.yml)。每个 admin 端点分别抓取。先用下面的阈值，再按本地流量调整。另外用 Prometheus 的 `up` 监控抓取失败，因为停掉的进程报告不了 readiness。

| 告警 | 什么时候触发，先查什么 |
| --- | --- |
| `NarrowsFailures` | 某一个 reason 连续 5 分钟超过所有 attempt 的 2%。在下文查这个 reason，并比较 outer 和 inner 的失败计数器。 |
| `NarrowsRestart` | 最近 15 分钟内运行时间变小了。查进程的退出状态和 inner 的 `worker lost` 日志行。 |
| `NarrowsDown` | 某个角色或某条 WAN lane 连续 2 分钟不 ready。查 `/status` 和 `connect failed` 日志行。 |
| `NarrowsPeerVersion` | 最近 5 分钟内，有 relay 或 inner 因为 outer 使用另一种 wire format 而连接失败。比较 `connect failed ... step=version` 那一行里的 `local=` 和 `remote=`，并一起[升级](#升级)。 |
| `NarrowsStore` | 按 `op` 和 `kind` 查最近 10 分钟的错误。磁盘满或 store 到达上限会让复用停止，但请求仍然成功。 |

[Grafana dashboard](../../examples/grafana.json) 按 reason 显示失败，并显示每个角色的[阶段 p99](metrics.md#各阶段的延迟)。比较时用相同的时间窗口。outer 的 `drain` 要把小上传和大上传分开看。它从在 WAN lane 上写 OPEN 开始，到写 END 为止，包括 pacing、背压和传输时间。即使小上传在队列里的初始等待时间一直很低，它们的 `drain` 上升也可能说明某条 lane 被堵住了。

### 日志

每个进程把日志写到 stderr，每个事件一行，前缀是 `narrows:`。轮转和保留交给 journald 或你的容器运行时。

- `[log] level` 过滤日志行：`error`、`warn`、`info`（默认）、`debug`。错误以及启动、停止、重载事件在任何级别下都会记录；`level` 为 `warn`、`info` 或 `debug` 时记录警告。
- 同一类日志行重复出现时，每十秒最多记一次；这一类的下一行会写明省略了多少行（`suppressed=N`）。要计数请用 metric，不要数日志行。
- 每个角色把一个失败的请求记成一行，同样受频率限制：

  ```text
  narrows: failed attempt=6b925b5700000001 stream=2 lane=0 tenant=6682410349815445784 outcome=error reason=inner_upstream_connect detail="inner_upstream_connect"
  ```

  relay 给每个请求一个 `attempt` id，outer 和 inner 记录同一个 id，所以可以跨三个角色追踪一个请求。`reason` 指出是哪个地方判定了失败；relay 的 `narrows_relay_attempts_total`，以及 outer 和 inner 的 `_failures_total`，也用同样的名字作标签。`outcome` 是 `full`（没有容量，稍后再试）、`refused`（这个请求照原样不会成功）、`disconnect`、`error` 或 `cancelled`。设计笔记里的 [reason 登记表](../design/observability.md#11-registry)列出了每个 reason 以及该查什么。
- 在 relay 上设 `[log] access = true`，每个 HTTP 请求会多一行：

  ```text
  narrows: method=POST route=2 status=200 request_bytes=20000000 http_response_bytes=73 uplink_bytes=2693 copy_bytes=12 lit_bytes=0 head_us=37416 total_us=37425 outcome=COPY
  ```

  | 字段 | 含义 |
  | --- | --- |
  | `route` | 在 `[[routes]]` 里的序号，从 1 开始；没有匹配时为 0。 |
  | `status` | 发给客户端的 HTTP 状态；客户端先离开时为 499。 |
  | `request_bytes` | 从客户端收到的 body 大小。 |
  | `http_response_bytes` | 发给客户端的响应 body 字节数。 |
  | `uplink_bytes` | 这个请求往 inner 方向发出的字节：请求头、body 中必须发送的部分，以及控制帧。 |
  | `copy_bytes` | `uplink_bytes` 中告诉 inner 复用哪些已存字节的那部分。几个字节就能代表几 MB。 |
  | `lit_bytes` | `uplink_bytes` 中携带 body 字节的那部分，能压缩时是压缩过的。 |
  | `head_us` | 到响应头（或 relay 自己的错误）为止的微秒数。 |
  | `total_us` | 到写这一行为止的微秒数。 |
  | `outcome` | 见下表。 |

  下表是访问日志自己的 `outcome`，取值与上面 `failed` 行里的 `outcome` 不同。

  | Outcome | 含义 |
  | --- | --- |
  | `COPY` | body 的一部分或全部是用 inner 的 store 重建的。 |
  | `LIT` | 整个 body 都发了。 |
  | `BASE` | relay 先问 inner 复用哪个旧 body，然后再发请求：`copy_bytes` 大于零时有复用，否则整个发送。一段对话的第一个请求通常是这样。 |
  | `MISS` | 重建失败，relay 重发了整个 body。 |
  | `REJECT` | relay 自己拒绝了请求（4xx）。 |
  | `FULL` | 503：路径上某处没有容量（`outcome=full`）。 |
  | `DOWN` | 响应头之前的其他失败（refused、断开、error）返回的 503，或者提前结束的响应。`failed` 那一行有 reason。 |
  | `CANCEL` | 客户端先离开了。 |

日志从不包含请求或响应的内容、头和凭据。

## 按症状排查

先看 relay 的 `failed attempt=... reason=...` 日志行和访问日志（`[log] access = true`），以及各角色的 `/status`。`reason` 是最快的入口；下面几节讲常见的几种。

### 客户端收到带 `Retry-After` 的 503

在客户端里做重试之前要注意：503 可能出现在上游已经收到整个请求之后（上游在回答前失败了），所以重试可能让请求执行两次。`outcome=full` 的失败都发生在请求到达上游之前。

**容量不足（`outcome=full`，访问日志 `FULL`）。**

- `relay_*` 这类 reason（`relay_work`、`relay_encoded` 等）：relay 的某个池满了。把每个 `narrows_relay_<pool>_used_bytes` 和对应的 `_limit_bytes` 比较（池的名字见[内存预算](configuration.md#内存预算)）。`bodies` 或 `h2_windows` 池满时没有 reason 日志行。`bodies` 池满时回答 503，表现为 `narrows_relay_body_refusals_total` 增长；`h2_windows` 池满时新的客户端连接被立刻关闭，没有 503 也没有计数器，所以要把 `narrows_relay_h2_windows_used_bytes` 和它的上限比较。调高 unit 的 `MemoryHigh`，或者把客户端分散到更多 relay 上。
- `outer_small_backlog`、`outer_large_backlog`：WAN 上行满了。确认 `rate_bytes_per_second` 与链路相符（`narrows_outer_rate_estimate_bytes_per_second` 显示 outer 测到的值）。如果相符，说明链路对这个负载来说太小；调高 `max_wait_ms` 只是用排队延迟换来更少的拒绝。
- `outer_deadline_admit`：按大上传的速率份额，一个大上传无法在请求的期限内送过 WAN。只要 body 相对链路太大，链路空闲时也会这样；见 [README](../../README.zh-CN.md#保证和限制) 里的时间限制。它的 outcome 是 `full`，但同一个 body 重试也没有用。
- `outer_downlink`：响应占满了 WAN 的另一个方向。只有更多带宽或更少负载才有用。
- `inner_recovering`：inner 的 worker 正在启动或交接。
- `inner_upstream_stall`：上游停止读取请求 body 的时间超过了 `upstream_write_ms`（默认 1000 ms，对所有上游都一样）。比这短的暂停，例如上游的一次垃圾回收停顿，只会让上传变慢。
- `inner_readers`：查看 `narrows_inner_readers` 和失败日志行里的租户。单个租户用到 14 个 reader 就会占满它的大上传份额，远低于总数 32。见 [reader 份额](../design/uplink.md#7--readers-of-large-uploads-by-tenant)。
- 其他 `inner_*` reason：inner 上的某个池或槽位满了；把 inner 的 `_used_bytes` 各 gauge 和对应的上限比较，考虑调高它的 unit 的 `MemoryHigh`。

**照原样不会成功（`outcome=refused`，访问日志 `DOWN`；`relay_oversize` 是 `REJECT`）。**

- `relay_oversize`：一个请求需要的 relay 池空间比整个池还大（`detail` 给出是哪个池），每次重试都会以同样方式失败，所以客户端得到 413（访问日志 `REJECT`）。调高 relay unit 的 `MemoryHigh`。
- `inner_target`：路由的 `target` 不在 inner 的 `[worker] allowlist` 里。以 `IP:port` 的形式加进去。带主机名的 target 会被拒绝，除非 allowlist 是 `["*"]`。

**链路断开或上游失败（`outcome=disconnect` 或 `error`，访问日志 `DOWN`）。**

- `relay_no_outer`、`relay_unbound`、`relay_link_lost`：relay 没有通往 inner 的可用路径；见[relay 没有 ready](#relay-没有-ready)。
- `inner_upstream_connect`、`inner_upstream_write`、`inner_upstream_read`：上游拒绝了连接、在发送 body 时关闭了连接，或在响应过程中失败。从 inner 所在的主机测试上游。
- `head_us` 约为 120000000：请求没能在 120 s 内到达上游并拿到响应头。

### relay 没有 ready

查看 `narrows_relay_outer_connected`、relay 的 `connect failed peer=outer step=...` 日志行，以及 `narrows_relay_connect_errors_total{step=...}`。

| 迹象 | 原因 |
| --- | --- |
| `step="tcp"` | outer 没在运行，或者防火墙挡住了 relay 的 `outer` 地址。 |
| `step="tls"` | outer 的证书与 relay 的 `outer` 键里的 host 不符，或者不是由 relay 的 `[tls] ca` 签发的。 |
| `step="protocol"`，且 outer 记录 `relay handshake failed` | relay 的客户端证书不是由 outer 的 `[tls] ca` 签发的，或者已经过期。 |
| `step="version"`，且 outer 记录 `connect failed peer=relay step=version ... peer speaks a different narrows wire format` | relay 运行的版本使用另一种 wire format。见[升级](#升级)。 |
| `outer_connected` 为 1 但不 ready | outer 没有正常工作的 inner：见下一节。 |

### WAN 连接起不来

outer 的 `narrows_outer_lane_online` 为 0，inner 记录 `connect failed peer=outer lane=N step=...`（`narrows_inner_connect_errors_total{step=...}`）。

- `step="tcp"`：inner 连不到 outer 的 `wan_listen`。从 inner 所在的主机检查路由和防火墙。
- 用 `[wan_tls]` 时出现 `step="tls"` 或 `"protocol"`：outer 的 WAN 证书必须对 inner 的 `server_name` 有效，每一端的 `ca` 必须签发了另一端的证书。
- `step="version"`：outer 记录 `... step=version ... peer speaks a different narrows wire format`：inner 运行的版本使用另一种 wire format。见[升级](#升级)。
- `step="protocol"`，而 outer 的 lane 一直在线，且 outer 记录 `WAN connection failed or closed`：已经有另一个 inner 连着这个 outer，只要它还连着，outer 就拒绝新的 inner。
- inner 或 outer 启动时退出，消息是 `expected a specific WAN IP:port, private tunnel address required for tunnel mode`。要么 `wan_listen` 是 `0.0.0.0`、`::` 或端口 0（任何时候都不允许），要么设了 `tunnel = true` 而某个地址不是私有地址。

### inner 没有 ready 或退出

- `store open failed` 后面跟着 `No such file or directory`：创建 `[worker] store` 目录。
- `store open failed` 后面跟着 `WouldBlock`：已经有另一个 inner 进程在用这个 store。只能有一个。
- `insufficient log capacity`（指 store 的 journal，不是进程日志）：store 所在的文件系统小于约 1.2 GiB。
- `worker lost code=signal signal=9`，随后 inner 以 `worker socket closed` 退出：它的 worker 进程死了，比如因内存不足被内核杀掉。查看内核日志。有 `Restart=on-failure` 时 systemd 会重启它。
- 重启后，worker 要先读完 store 才会 ready。`ready in ... us` 这一行说明读了多久。

### 请求能通过，但没有复用

在你预期有复用的地方，访问日志显示 `LIT`，或显示 `BASE` 而 `copy_bytes=0`，并且 `narrows_relay_hits_total` 不涨。

- 这些请求带着不同的凭据，所以属于不同的租户。确认客户端每次发的是同一个 API key。
- 距离之前那个请求已经超过一小时；它的 body 过期了。
- store 写不进去：inner 记录 `store publication failed kind=...`，并且 `narrows_inner_store_errors_total{op="publish"}` 在增长。`kind=limit` 表示 store 到了上限，`disk_full` 表示文件系统满了，`io` 表示磁盘错误。
- store 被清空或替换了，或者 inner 的时钟倒退了（inner 记录 `volume invalidated`）。store 从空的重新开始，随着客户端发来新请求，复用会恢复。
- relay 重启时没有 `hints` 文件。只影响每段对话的第一个请求。

### 其他客户端错误

| 状态 | 原因 |
| --- | --- |
| 400 | 请求目标里没有以 `/` 开头的路径，例如 `OPTIONS *`。 |
| 401 | `allow_anonymous` 为 false，并且请求缺少 `tenant_header`（配置了时），或者 `Authorization` 和 `x-api-key` 都没有（没配置时）。 |
| 404 | 没有路由匹配这个 host 和路径。 |
| 405 | CONNECT：客户端把 relay 当作 HTTP 代理，而不是 base URL。 |
| 408 | 客户端在 `body_idle_timeout_seconds` 内没有发来 body 数据。 |
| 413 | body 大于 `max_body_bytes`，或者一个请求需要的空间超过 relay 的某个整池（`relay_oversize`）。 |
| 426 | 不支持 WebSocket 升级。 |

### 重载没有生效

看 `/status` 里的 `last_reload`，或 `config reload error` 日志行。`restart required: <key>` 表示这个键需要重启。`invalid <role> TOML` 不会指出哪一行有错：参照[配置参考](configuration.md)，找未知的键、缺少的必填键、错误的类型，或超出范围的值。

### 内存用量高于 `memory_bytes`

这是正常的：`memory_bytes` 只计请求数据，在 outer 上还包括握手池。它和 unit 限额之间的 128 MiB 用来放分配器留着的内存、线程栈、TLS 状态，以及 inner 的 store 索引和 page cache（[在 systemd 下运行](#在-systemd-下运行)）。inner 的 `memory_bytes` 是剩下部分的一半，这样交接时第二个 worker 也放得下。用各个 `_used_bytes` gauge 查看是哪个池在忙。
