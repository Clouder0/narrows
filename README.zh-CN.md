[English](README.md)

# Narrows

Narrows 把发往 LLM API 的 HTTP 请求及其流式响应，送过一条慢或贵的网络链路。编码 agent 和聊天客户端每一轮都会重发整段对话，所以每个请求 body 的大部分和之前某个请求重复。Narrows 只把新字节送过链路，在对端重建完整请求，确认它和原请求逐字节一致，然后再转发。流式（SSE）响应压缩后传回。

```text
HTTP client → relay ── mTLS ── outer ══ WAN, two connections ══ inner → HTTP upstream
```

- **relay** 是一个 HTTP 代理，你的客户端直接连它。它运行在 WAN 的客户端一侧。
- **outer** 也运行在客户端一侧，负责把上传调度到 WAN 上。
- **inner** 运行在上游旁边。它主动连接 outer，所以不需要开放入站端口。它把最近的请求 body 存在磁盘上，用来重建之后的请求。

三个角色是同一个 `narrows` 可执行文件。术语见[术语表](docs/zh-CN/glossary.md)。

## 什么时候用

满足下面两条时用 narrows：

- 客户端跨一条以带宽为瓶颈的链路发送 LLM API 请求（Anthropic、OpenAI 及兼容 API，或任何其他 HTTP API），比如地区之间只有几十 Mbit/s；
- 请求 body 与同一个 API key 之前的请求重复，agent 对话就是这样。

链路很快，或者请求不重复之前的请求时，narrows 没有帮助。

Narrows 不是：

- 通用代理。relay 拒绝 WebSocket 升级（426）和 CONNECT（405），也不转发任意 TCP。
- 响应缓存。每个请求都会到达上游；narrows 复用的是请求字节，从不复用响应。
- 认证层。relay 的 HTTP 监听没有 TLS，也没有登录。它把客户端的凭据原样转给上游。请把这个监听放在可信网络里。
- 负载均衡器。多个 relay 可以共用一个 outer，但每个 relay 只连一个 outer，一个 outer 只连一个 inner。
- 跨平台的。它只在 Linux 上运行。

## 快速上手：一台机器跑三个角色

大约需要十分钟，多数时间花在第一次构建上。你需要 Linux、Bash、[rustup](https://rustup.rs)、C/C++ 编译器、CMake、`curl`，以及 OpenSSL 3 或更新版本。所有步骤在同一个 Bash shell 里执行。示例用到的端口 8080、7443、7444 和 9000 必须空闲。

**1. 构建。** 在本仓库的一份 checkout 里：

```sh
cargo build --locked --release --bin narrows
export PATH="$PWD/target/release:$PATH"
cp -r examples ../narrows-demo
cd ../narrows-demo
```

**2. 生成证书。** relay 和 outer 之间始终使用双向 TLS。下面的命令生成一个 CA、一张 outer 在 127.0.0.1 上的服务端证书，以及一张 relay 的客户端证书。（演示用一个 CA 就够了；生产环境用不同的 CA，见[运维](docs/zh-CN/operations.md#证书)。）

```sh
new() {  # new NAME [openssl options]: a P-256 key and certificate
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc \
    -days 30 -subj "/CN=$1" -keyout "$1.key" -out "$1.pem" "${@:2}"
}
new ca -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign
new outer -CA ca.pem -CAkey ca.key -addext basicConstraints=CA:FALSE \
  -addext subjectAltName=IP:127.0.0.1
new relay -CA ca.pem -CAkey ca.key -addext basicConstraints=CA:FALSE
```

**3. 调整示例配置。** 示例文件基本已经适合这个演示：relay 在 127.0.0.1:8080 上等客户端连接；outer 在 7443 上等 relay，在 7444 上等 inner；relay 的兜底路由把请求发到 127.0.0.1:9000，inner 的 `allowlist` 允许这个地址；outer 和 inner 都设了 `tunnel = true`，所以走 loopback 的 WAN hop 不需要证书。还剩三处要改。示例配置的内存预算取自运行它们的 systemd unit 的内存限额（见[在 systemd 下运行](docs/zh-CN/operations.md#在-systemd-下运行)）；普通 shell 没有这个限额，而没有限额的角色会拒绝启动，所以给每个角色设 256 MiB 的 `memory_bytes`。示例 inner 把数据存在 `/var/lib/narrows`，改成一个本地目录。再打开 relay 的访问日志，这样能看到每个请求花了多少：

```sh
sed -i '1a memory_bytes = 268435456' relay.toml outer.toml inner.toml
mkdir -m 0700 store
sed -i 's|"/var/lib/narrows"|"store"|' inner.toml
sed -i 's|^access = false|access = true|' relay.toml
```

store 按需创建 256 MiB 的文件；这个演示只需要一个，所以留出约 300 MiB 空闲空间。文件系统的总大小至少要 1.2 GiB。演示时和别的数据共用一个文件系统没问题；生产环境要给 store 单独一个（见[磁盘](docs/zh-CN/configuration.md#磁盘)）。

**4. 启动测试上游和三个角色。** `narrows check upstream` 是一个测试服务器：对每个请求，它回答收到的 body 的 BLAKE3 哈希和长度。

```sh
narrows check upstream 127.0.0.1:9000 > upstream.log 2>&1 & pids=$!
narrows outer outer.toml > outer.log 2>&1 & pids="$pids $!"
narrows inner inner.toml > inner.log 2>&1 & pids="$pids $!"
narrows relay relay.toml > relay.log 2>&1 & pids="$pids $!"
sleep 2; cat outer.log inner.log relay.log
```

outer 和 inner 的日志里应该有 `WAN lane=0 online` 和 `WAN lane=1 online`（这两条 WAN 连接叫 lane），inner 的日志里有 `ready in ... generation=1`，relay 的日志里有 `outer connected`。

**5. 通过 relay 发一个请求。** 客户端把 relay 当作 API 的 base URL（例如用 `http://127.0.0.1:8080` 代替 `https://api.anthropic.com`），而不是设成 HTTP 代理。测试上游接受任何凭据；relay 用凭据区分租户（tenant），只有同一租户的请求之间才复用字节（见[租户](docs/zh-CN/configuration.md#租户)）。

```sh
head -c 20000000 /dev/urandom > body.bin
curl -s http://127.0.0.1:8080/v1/test -H 'x-api-key: demo' --data-binary @body.bin; echo
curl -s http://127.0.0.1:8080/v1/test -H 'x-api-key: demo' --data-binary @body.bin; echo
tail -n 2 relay.log
```

两次回答的哈希相同，长度都是 `20000000`：上游两次都收到了原样的 body。访问日志里的 `uplink_bytes` 是这个请求往 inner 方向发出的字节数。第一个请求发了约 20 MB（`outcome=BASE`：relay 先问 inner 有没有可复用的旧 body，结果没有）。第二个只发了几 KB（`outcome=COPY`），因为 inner 用它的 store 重建了 body。第一个请求还花了几秒：示例 outer 最多只发 27 Mbit/s（它设定的 30 Mbit/s 的 90 %）。

**6. 运行内置检查。** `narrows check relay` 自己充当一个 relay：它用 relay 的证书直接连接 outer，向 127.0.0.1:9000 上的测试上游发送一段合成对话：共 5 轮，每 500 ms 一轮，每一轮都比上一轮长。它逐个验证回答：

```sh
narrows check relay 127.0.0.1:7443 ca.pem relay.pem relay.key 127.0.0.1:9000 5 500
```

它每轮打印一行。所有回答都对得上、且后面几轮复用了前面的内容（`hit=1`）时，以 0 退出。

**7. 停止**第 4 步启动的四个进程，并删除演示目录：

```sh
kill $pids; wait $pids
cd .. && rm -r narrows-demo
```

正式部署请读[运维](docs/zh-CN/operations.md)和[配置参考](docs/zh-CN/configuration.md)。

## 保证和限制

- **字节完全一致。** 上游收到的请求 body 与客户端发出的完全相同。inner 扣住 body 的最后一个字节，直到重建出的 body 长度和 BLAKE3 哈希都对得上。如果对不上，inner 在发出这个字节前关闭到上游的连接，所以上游永远收不到一个完整但错误的请求；relay 随后把整个 body 重发一次。响应 body 按上游发出的样子逐字节送到客户端。
- **每个请求一条上游连接。** inner 从不复用到上游的连接。
- **租户之间相互隔离。** 只有凭据相同的请求之间才会复用请求字节（见[租户](docs/zh-CN/configuration.md#租户)）。
- **内存有上限。** 每个角色把它的 `memory_bytes` 分成固定的几个池，为请求分配内存前先在池里预留空间。池满时，新的工作被拒绝或等待；没有东西会无限增长。这些池只管请求数据，不是整个进程，所以 RSS 比 `memory_bytes` 高。见[内存预算](docs/zh-CN/configuration.md#内存预算)。
- **磁盘有上限。** 只有 inner 把请求数据写到磁盘。它的 store 最多用到所在文件系统总大小的 70 %，一个 body 在最后一次使用一小时后过期。store 满了，请求照常通过，只是不再存下来供复用。见[磁盘](docs/zh-CN/configuration.md#磁盘)。
- **body 大小。** 上限是 `max_body_bytes`，最大 256 MiB；更大的 body 得到 413。relay 的 `memory_bytes` 至少要是 `max_body_bytes` 的四倍；不够时 relay 拒绝启动，并给出最小值（见 [Relay 顶层](docs/zh-CN/configuration.md#relay-顶层)）。
- **时间。** relay 从客户端读完整个请求 body 之后，请求必须在 120 秒内到达上游并拿到响应头；这个时间是固定的。之后响应要流多久就流多久。对大上传（编码后超过 64 KiB 的上传），outer 先估算它能否按时送完，送不完就以 503 拒绝。估算只算 WAN 保证给大上传的那一份速率：`large_share_percent`，默认是 outer 发送速率（pacing 速率）的 30 %。按默认值，能准入的最大上传在 30 Mbit/s 时约为 120 MB 新字节，10 Mbit/s 时约为 40 MB。
- **容量不足或连接断开时**，relay 通常回答 503 并带 `Retry-After`（`retry_after_seconds`，默认 5）；它从不无限排队。并非所有失败都是 503：超出 relay socket 池的客户端连接会被立刻关闭；响应头发出后才失败的响应会提前结束。503 也不一定说明上游没见过这个请求：如果上游收到了请求，然后在回答前失败，客户端同样得到 503。只对可以安全重复的请求做自动重试；LLM API 调用通常可以，但会再花一次 token。
- **日志里没有内容。** 日志和 metric 从不包含请求或响应的内容、头和凭据。inner 的 store 会在磁盘上保存请求 body，直到它们过期。

## 文档

- [配置参考](docs/zh-CN/configuration.md)：每个角色的每个键。
- [运维](docs/zh-CN/operations.md)：部署、重载、升级、监控、排查。
- [Metrics 参考](docs/zh-CN/metrics.md)：每个 Prometheus metric。
- [术语表](docs/zh-CN/glossary.md)：协议和存储的术语。
- [设计笔记](docs/design/)解释各项设计为什么这样定。设计笔记只有英文版。

relay 也可以作为库嵌入 Rust 程序（`narrows::relay::Relay`）；见 crate 文档。

## 从源码构建

`cargo build --locked --release --bin narrows` 构建使用系统分配器的可执行文件。加上 `--features mimalloc` 或 `--features jemalloc` 可以改用这两种分配器。

要为其他 Linux target 构建发行版，先安装 Zig、cargo-zigbuild 和对应的 Rust target，再运行 `just release <target> [system|mimalloc|jemalloc]`。`linux-gnu` target 得到动态链接 glibc 的可执行文件，`linux-musl` 得到静态链接的：

```sh
rustup target add aarch64-unknown-linux-musl
just release aarch64-unknown-linux-musl mimalloc
```

## 开发

使用 x86_64 Linux，装好 rustup、C/C++ 工具链、CMake、pkg-config、just 和 cargo-deny。测试需要 loopback、信号、`/proc`，以及支持 `fallocate` 的文件系统。

- `just check` 运行 rustfmt、Clippy 和测试。
- `just vectors` 只运行 wire format 和磁盘格式的检查。`just vectors-tuned` 用更小的队列上限和上传块再跑一遍（测试以 `NARROWS_TEST_SMALL_QUEUES` 构建）。
- 有意修改格式之后，`just vectors-update` 重写格式 fixture。先审阅 `git diff -- tests/vectors`，再运行一次 `just vectors`。
- `just audit` 检查依赖的来源、许可证、禁用项和安全公告。
- `bench/README.md` 介绍 `just bench quick`。

发布时，给测试过的提交打上 `vX.Y.Z` tag 并推送。Release workflow 构建 GNU x86_64 归档和 `SHA256SUMS`。要在本地构建同样的归档，在该提交上运行 `scripts/package.sh X.Y.Z`（需要 Bash、Git、jq、GNU coreutils、GNU tar 和 gzip），然后用 `(cd dist && sha256sum -c SHA256SUMS)` 校验。

## 许可证

可任选 [Apache License, Version 2.0](LICENSE-APACHE) 或 [MIT license](LICENSE-MIT) 授权。
