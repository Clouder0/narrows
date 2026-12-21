[English](../glossary.md)

# Narrows 术语表

relay 把一个 HTTP 请求经过 **outer** 和 **inner** 送到 **upstream**（上游）。请求走 **uplink**（上行），响应走 **downlink**（下行）。方向指数据的去向，与哪一端发起 TCP 连接无关。

本表的术语在中文文档里保留英文；upstream、uplink、downlink、tenant 在正文里分别写作上游、上行、下行、租户。

## 角色和连接

| 术语 | 含义 |
| --- | --- |
| relay | 作为库嵌入其他程序的客户端，或独立运行的 HTTP 代理。它选择 base、编码上传，并还原响应。 |
| outer | 决定是否接受上传（准入），把上传调度到两条 WAN lane 上，在 relay hop 和 WAN hop 之间映射 stream ID，并为每个 relay 单独重新压缩响应。它没有 store。 |
| inner | 主动连接 outer，用自己的 store 重建请求，再发给上游。 |
| upstream（上游） | 处理完整请求的 HTTP 服务。它的 scheme 和 authority 构成 target。 |
| relay hop | relay 和 outer 之间的一条 mTLS h2 连接。上面有一个控制 stream 和若干上传 stream。 |
| WAN hop | outer 和 inner 之间的那一对连接。使用 mTLS，或者运行在已认证、已加密的隧道里。 |
| lane | 一条 WAN 连接，上面只开一个双向 h2 stream，多个 narrows stream（见本表 stream）在它上面复用。小上传走 lane 0，大上传走 lane 1；一条 lane 断开时，两类都走另一条。上传一旦被准入，就一直留在它的 lane 上。 |
| worker | inner 的子进程，负责 inner 的 store 和到上游的连接。lane 由 inner 的父进程负责。 |
| bridge | inner 父进程里把 lane 接到 worker 的那部分。 |
| reader | worker 里用 store 重建一个上传的槽位，每个 worker 32 个。大上传在整个 WAN 传输期间一直占着它的 reader。 |
| generation | worker 的一次生命周期。交接（handover）期间，正在 drain 的 generation 可以把响应发完，下一个 generation 接收新的上传。 |
| tenant（租户） | 查找 base 时的隔离键，也是调度时公平分配的单位。嵌入 relay 的程序必须按一致的规则分配租户；独立运行的 relay 从请求头算出租户（见[租户](configuration.md#租户)）。 |
| session | OPEN 里可选的不透明字段。base 的选择看的是同一租户内的内容，与 session 无关。 |
| attempt | 对 relay 的一次调用；独立运行的 relay 每个 HTTP 请求是一次。一次 attempt 里，BASE 回复或 MISS 可能引起再一次上传。 |
| producer | 把一个 attempt 的上传帧交给 h2 的任务。取消之后，它可以比调用方活得更久，把有上限的一段尾巴发完（见 CANCEL）。 |
| stream | narrows 自己的一次逻辑交换（不是 h2 stream），用 hop 内的 ID 标识。多个 stream 可以共用一条 lane。 |

## 请求数据

| 术语 | 含义 |
| --- | --- |
| part | 一段原样的请求字节。relay 拿它的指纹和长度作候选，去匹配之后请求里相同的字节。 |
| prefix checkpoint | 请求前缀在约定字节数处的哈希，用来找最长的相同前缀。 |
| base | 之前验证过、用来重建请求的 body。它的名字就是它的 BLAKE3 摘要。 |
| hint | relay 记下的、关于某个可能 base 的元数据。不含 body 字节，可能已过时。 |
| volume | inner store 的身份标识（volume ID）。volume ID 一变，relay 的 hint 全部作废。 |
| version | store 的 journal（追加写的记录文件）里的一条记录，描述一个已存的 body，以及它的字节分别来自哪些区段。 |
| store checkpoint | journal 索引和 segment 位置的持久快照，恢复时使用。 |
| COPY | BODY 操作：从指定的 base 读一段字节。 |
| LIT | BODY 操作：提供新字节，可以不压缩，也可以用本请求前面的字节作字典压缩。 |
| last-byte gate | 对非空 body：END、长度、摘要三者都对上之前，扣住最后一个字节。空请求在转发前先验证。 |

## 协议结果

| 术语 | 含义 |
| --- | --- |
| HELLO | 确认 wire format 指纹和对端角色，适用时还确认 volume 身份。 |
| RESERVE / ADMIT | 编码前申请大上传的容量，并收到 outer 的许可。 |
| OPEN / BODY / END | 描述一个请求，提供重建操作，结束上传。OPEN 也可以请求一个 base。 |
| BASE | inner 推荐一个 base 及其 part，或者报告没有。relay 据此重新规划一次，即重新决定 body 的哪些部分用 COPY、哪些用 LIT。 |
| MISS | 重建失败。relay 可以只用 LIT 重发一次。 |
| FULL | 因容量不足而拒绝。outer 在 relay hop 上发 REFUSED，并带上 reason；inner 在 WAN CLOSE 里报告 FULL，worker 启动或交接期间报告 RECOVERING；独立运行的 relay 返回 HTTP 503。 |
| GRANT | inner 放宽或补足一个上传的窗口，让 outer 可以继续发这个上传。 |
| READY / STORED | 收到 READY 之后，relay 不能再重发 body；HEADERS 也有同样的效果。STORED 是另一条消息，报告这次存下的 base 的名字，或者没有存下新 base。 |
| HEADERS / EVENT / CLOSE | 依次是响应状态和头、编了号的响应记录、最终状态。 |
| IR | SSE 和原始字节的无损响应表示。DELTAS 在下行上把成串的短 delta 记录打包在一起。 |
| LOAD / STALL | LOAD 报告 inner 的压力。STALL 告诉 relay：待发的上传在 WAN 上已经没有进展。 |
| CANCEL | 停止一个 stream 上的工作。上传剩得不多时（`cancel_bytes`、`cancel_ms`），outer 仍可以把它发完，让 inner 把 body 存下来。 |
