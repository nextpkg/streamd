# 内存与载荷管理

Streamd 在媒体热路径上主要做两件事控内存开销：推流入口用按连接 slab 减少小包堆分配，分发阶段让所有观众共享只读媒体载荷。

## 按连接 Slab 顺序分配

[`rtmp/core/slab.go`](../rtmp/core/slab.go) 为每条推流连接维护一个顺序分配器，默认块大小 256KiB、尾部保留阈值 64KiB：

```mermaid
flowchart TD
    Need[需要 need 字节] --> Large{need 大于块上限?}
    Large -->|是| Direct[单独 make]
    Large -->|否| Fits{当前剩余空间足够?}
    Fits -->|是| Slice[切出一段并移动游标]
    Fits -->|否| Tail{剩余空间大于保留阈值?}
    Tail -->|是| Direct
    Tail -->|否| New[申请新块并重置游标]
    New --> Slice
```

- 普通小包从当前 256KiB 底层数组顺序切出，省去逐包 `make`；
- 超过 256KiB 的大帧直接独立申请；
- 剩余空间放不下当前包但仍大于 64KiB 时，当前包独立申请，把剩余空间留给后续小包，减少尾部浪费。

**旧块永远不会被覆盖写**。只要还有观众队列或 GOP 缓存引用了旧块里的某个切片，旧块就会保持可达；引用全部消失后由 Go GC 回收。这也意味着如果某个小切片被长期持有，会把整块 256KiB 一起拖在堆里（详见 [slab-sizing.md](slab-sizing.md)）。

## 多观众载荷共享与 GOP 缓存

```mermaid
flowchart LR
    Bytes[底层媒体字节] --> Packet[Packet 引用]
    Packet --> GOP[GOP 缓存引用]
    Packet --> QA[消费者 A 队列]
    Packet --> QB[消费者 B 队列]
    QA --> A[复制包结构体 / A 时间轴]
    QB --> B[复制包结构体 / B 时间轴]
    A -.共享只读载荷.-> Bytes
    B -.共享只读载荷.-> Bytes
```

- [`Funnel.processor`](../rtmp/core/funnel.go) 每次只浅拷贝 `Packet` 结构体来计算当前观众的 `Baseline`，`Data`/`Media` 切片指向同一份底层只读字节，避免按观众数倍增拷贝。每个 `Funnel` 队列上限 4,096 个包，队列满直接淘汰慢观众。
- GOP 缓存按环形槽复用包指针切片，不每轮重建容器；注意缩短长度时底层数组尾部可能短暂留着上一轮的旧指针，直到被后续包覆盖。

## 哪些数据必须拷贝

并非所有数据都适合共享，以下两类在保存时会显式深拷贝，隔离生命周期：

| 数据 | 处理方式 | 原因 |
| --- | --- | --- |
| 普通音视频帧载荷 | 共享只读切片 | 观众数多时避免重复拷贝 |
| AVC / AAC 序列头 | 拷贝 `Data`/`Media`（[`packet/boundary.go`](../packet/boundary.go)） | 序列头存活贯穿整条流，不能拖住推流初期的 slab 块 |
| 已完成的 HLS TS 切片 | 拷贝为不可变快照（[`hls/item/cache.go`](../hls/item/cache.go)） | TS 复用器缓冲区会被下一片复用，不能污染正在发给 HTTP 客户端的数据 |
| 滑出播放列表的 HLS 切片 | 转入 `retired` 短期保留 | 给刚拉完旧 m3u8 的播放器留取片窗口，过期后删除 |

排查线上内存上涨时，建议同时看 Go runtime 的分配速率 / 存活堆、进程 RSS、活动流/观众/录制计数，以及容器内 tmpfs 录像和 page cache 占用。
