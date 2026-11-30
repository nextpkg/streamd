# 架构与数据流

## 媒体接入与分发

```mermaid
flowchart LR
    Publisher[推流端] --> RTMP[RTMP 协议与 chunk 重组]
    RTMP --> Stream[Stream 分发与 GOP 缓存]
    Stream --> Q1[独立消费队列]
    Stream --> Q2[独立消费队列]
    Stream --> Q3[独立消费队列]
    Q1 --> Playback[RTMP / HTTP-FLV 播放]
    Q2 --> HLS[TS 封装与 HLS 内存窗口]
    Q3 --> Record[FLV / TS 录制]
    Record --> Storage[文件系统 / S3 / COS]
    HLS --> HTTP[HTTP 播放端]
```

各包职责划分：
- `rtmp/core`：RTMP 握手、chunk 重组、控制消息与连接读写。
- `rtmp/stream.go`：单路流的生命周期管理与分发。
- `packet`：媒体包定义与关键帧/序列头边界识别。
- `container`：FLV / MPEG-TS 复用与解复用。
- `hls` / `record`：HLS 内存切片窗口与录制落盘。

播放器刚接入时必须先拿到 SPS/PPS、AudioSpecificConfig 以及一个关键帧起点才能起播，因此流内通过 `gop` 缓存序列头和最近 GOP。每个观众、HLS 和录制实例都挂在各自的 `core.Funnel` 队列后面，独立维护时间轴基准（`Baseline`）。某个输出端消费过慢导致队列写满时，分发循环直接淘汰该消费者，避免拖垮同流其他观众和推流端。

## 跨节点按需回源

```mermaid
sequenceDiagram
    participant P as 推流端
    participant A as Streamd A
    participant D as Redis 发现
    participant B as Streamd B
    participant V as 观众
    P->>A: RTMP publish app/stream
    A->>D: 注册流位置并续期
    V->>B: 请求播放 app/stream
    B->>D: 查找源地址
    D-->>B: A 的地址
    B->>A: RTMP play
    A-->>B: 编码媒体
    B-->>V: RTMP / HTTP-FLV / HLS
```

边缘节点有观众请求但本机无流时，才查 Redis 定位源站并回源拉流，省去全量频道镜像的带宽。同一节点并发收到多路同流拉流请求时，复用同一条回源连接（入口见 [`rtmp/origin.go`](../rtmp/origin.go)、[`config/finder.go`](../config/finder.go)）。

除 Redis 自动发现外，已知上游地址时也可直接配静态拉流，或通过管理接口按需启停动态 relay（[`rtmp/core/dynamic.go`](../rtmp/core/dynamic.go)）。需要注意：
- Redis 注册地址必须能被集群内其他节点直接路由访问；
- Redis 仅负责路由发现，不提供跨节点推流互斥。

双进程实测链路见 [`scripts/e2e/relay.go`](../scripts/e2e/relay.go) 和 `origin` 场景，覆盖推流到节点 A、节点 B 拉流、三种协议播放、动态 relay 启停及录制输出。

## 配置热切换与录制收尾

```mermaid
flowchart LR
    File[配置文件 / SIGHUP] --> Candidate[解析与验证候选]
    Candidate -->|失败| Keep[保留当前配置]
    Candidate -->|成功| Commit[提交配置版本]
    Commit --> Boundary[媒体组件在关键帧边界切换]
    Boundary --> Active[新片段继续接收]
    Boundary --> Detached[旧片段脱离当前写入]
    Detached --> Finalize[有界异步完成与错误报告]
```

配置重载先做全量校验，失败直接回滚并保持旧配置生效；RTMP/HTTP 监听地址变更需要重启进程。

HLS 和录制的配置变更不会在半个 GOP 中间强切，而是等到下一个视频关键帧到来时才切换封装参数和输出目标。可以通过管理接口 `/admin/config`（状态由 [`internal/appstate`](../internal/appstate) 维护）查看每路流当前是 `waiting_keyframe` 还是已生效。

录制切片或停流时，旧片段的文件关闭 / 对象存储分片合并交由后台有界并发池异步收尾，避免磁盘或云存储抖动卡住实时流。业务边界需要注意：
- HLS 的 `.m3u8` 和 `.ts` 由内存窗口提供；本地录制只落盘 FLV/TS 文件，**不自动生成点播回放用的 m3u8**；
- 生命周期 HTTP 回调是异步尽力投递，不带持久化重试队列；
- 录制断点续录依赖已落盘的媒体数据与 checkpoint 完整有效。

## RTMP 播放连接的读写分离

RTMP 播放连接虽然以服务端下行发流为主，但仍要持续收客户端发来的控制消息（ACK、SetBufferLen、deleteStream 等）并及时感知断连。[`NewWriter`](../rtmp/core/conn_io.go) 会为每个播放连接单独起一个 `connRead` 协程负责读循环，`Funnel.processor` 负责从队列取包写出。读循环一旦遇到断连或错误，会关闭底层连接并中止 `Funnel`，确保写协程及时退出。

```mermaid
flowchart LR
    Peer[播放客户端] --> Read[独立读循环 / 控制消息]
    Read --> Close[关闭与中止传播]
    Stream[流分发] --> Queue[有界媒体队列]
    Queue --> Worker[消费协程]
    Worker --> Lock[连接写锁]
    Read -->|协议响应| Lock
    Lock --> Peer
    Close --> Worker
```

[`NewReadWriter`](../rtmp/core/io_base.go) 为读写方向各自配了独立的 `bufio.Reader` / `bufio.Writer`。[`Conn.Write`](../rtmp/core/message_conn.go) 用写锁保证单条 chunk 原子写出，防止媒体帧和控制响应字节交错。

当某个观众网络卡死、对端不再收包时，它的写协程会阻塞在 socket 发送上，但其队列满后会被分发循环淘汰，同流其他观众不受影响；独立读循环在收到对端关闭后会立刻触发连接回收。实测数据见 [慢消费者隔离实测](io-isolation.md)。
