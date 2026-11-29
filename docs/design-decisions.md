# 核心设计取舍

本文说明 Streamd 在媒体转发、内存复用、回源、热更新和录制收尾上的几个关键工程取舍。架构全貌见 [architecture.md](architecture.md)，实测数据见 [performance.md](performance.md)。

## 1. 按连接做小包 Slab 分配

直播流每秒会产生大量音视频小包和 RTMP 控制包，多路并发时逐包 `make([]byte, n)` 会推高分配频率和 GC 辅助标记（GC assist）开销。

[`Slab.Get`](../rtmp/core/slab.go) 按推流连接持有连续字节块（默认 256KiB），小包直接顺序切分：
- 请求超过块上限（256KiB）的大帧：直接独立 `make`。
- 当前块剩余空间放不下本次请求，但余量仍大于 64KiB 保留阈值：本次独立 `make`，把剩余空间留给后续小包，避免偶发大帧浪费掉上百 KiB 尾部。
- 剩余空间不足 64KiB：直接换新块。旧块不会被覆写，等所有引用的切片释放后由 Go GC 正常回收。

按 1KiB 连续小包实测，slab 把分配次数从 5000 万降到 19.5 万，总耗时降约 67.2%，其中 GC CPU 降约 8.6%。代价是单个残留切片可能拖住整个底层块（详见 [slab-sizing.md](slab-sizing.md)），因此默认选 256KiB 作为分配效率与内存留存的折中点。

## 2. 共享只读媒体载荷，按观众独立维护时间戳

同一帧视频要广播给几十上百个观众，如果按观众数深拷贝载荷，内存带宽会线性放大；但如果多个观众直接改同一个 `*packet.Packet`，重推接管或时间轴重定位就会互相踩踏。

[`Funnel.processor`](../rtmp/core/funnel.go) 的做法是：每取一个包先浅拷贝 `Packet` 结构体，算出当前观众自己的 `Baseline` 时间戳，但 `Data`/`Media` 仍指向同一块只读媒体字节。只有两类需要独立生命周期的数据在保存时做拷贝：
- 音视频编码序列头（[`SequenceHeaders.Observe`](../packet/boundary.go)）；
- 已封包完成的 HLS TS 切片（[`hls/item/cache.go`](../hls/item/cache.go)），避免后续复用的 TS 封装缓冲覆盖正在发送给 HTTP 客户端的切片。

## 3. 并发回源请求合并（Singleflight）

热门流冷启动时，大量观众会同时打到同一台边缘节点。如果不做合并，每个请求都会向上游源站发起一次 RTMP 拉流，造成重复回源带宽和流注册竞争。

```mermaid
sequenceDiagram
    participant V1 as 观众 1
    participant B as 本机 Streamd
    participant V2 as 观众 2
    participant A as 上游 Streamd
    V1->>B: 请求同一流
    B->>B: 建立按流 key 的 originFlight
    B->>A: 拨号并建立媒体源
    V2->>B: 请求同一流
    B->>B: 等待已有 flight 完成
    A-->>B: 媒体就绪
    B-->>V1: 加入同一 Stream
    B-->>V2: 加入同一 Stream
```

[`installOriginWriter`](../rtmp/origin.go) 按流 key 维护 `originFlight`：只在检查和登记 flight 时持锁，真正的网络拨号和握手在锁外执行；并发到达的其他观众等待这次 flight 结束，源就绪后直接挂入同一个 `Stream`，回源失败则一起返回错误。

## 4. 在视频关键帧边界切换配置

在两个关键帧之间强行切换 HLS 切片参数或录制格式，会让新片段开头缺少参考帧，导致花屏或播放器无法解码。

配置热更新提交后，[`hls/stream.go`](../hls/stream.go) 和 [`record/switcher.go`](../record/switcher.go) 不会立刻中断当前 GOP，而是等到下一个视频关键帧到达时再应用新配置，并按需重发编码序列头。等待期间组件在 `appstate` 里上报 `waiting_keyframe`，生效后切换为 `active`。

## 5. 录制旧片段异步收尾

录制切片或停流时，旧片段还需要刷盘关闭文件，或者调用对象存储的 `CompleteMultipartUpload`。如果在媒体写入路径同步等这些 IO 完成，存储抖动会直接传导到录制队列。

[`record/finalization.go`](../record/finalization.go) 与 [`record/storage/finalization.go`](../record/storage/finalization.go) 把脱离写入的旧片段交给后台异步收尾，同时限制单路流最多挂起 3 个待收尾实例：
- 正常情况下，新片段在关键帧立刻开写，旧片段在后台完成上传合并；
- 超过上限或同 key（如 round 模式）尚未收尾时，录制进入 `waiting_finalization` 暂停新片段写入，把存储积压隔离在录制内部，不影响直播播放。

## 6. HLS 切片移出窗口后延后清理

HLS 播放分两步：先拉 `m3u8`，再按列表依次拉 `.ts`。如果切片刚滑出滑动窗口就被立刻删除，刚好拿到旧列表的播放器在请求该切片时就会撞 404，造成卡顿。

```mermaid
sequenceDiagram
    participant V as 观众
    participant H as HLS 缓存
    V->>H: 获取包含片段 N 的 m3u8
    H-->>V: 返回列表
    H->>H: N 移出列表，暂时保留
    V->>H: 请求片段 N
    H-->>V: 保留期内返回切片数据
    H->>H: 过期后清理 N
```

[`TsItemCache.trimLocked`](../hls/item/cache.go) 在切片移出播放列表后，会按当前窗口时长与旧窗口长度计算宽限期并转入 `retired` 映射表，过期后再彻底释放。即使配置热更新把 `playlist_length` 调小，刚拉过旧列表的播放器也能顺利取完已下发的切片。代价是内存里会多留几片刚过期的 TS，受业务码率影响。
