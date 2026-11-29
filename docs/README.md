# Streamd 设计文档

Streamd 负责直播流的接入、协议封装、多路分发与录制，不做视频转码。每路播放、HLS 切片和录制任务各走独立消费队列，互不阻塞。

- [架构与数据流](architecture.md)：媒体管线、跨节点按需回源、配置热切换与录制收尾、RTMP 读写分离。
- [内存与载荷管理](memory.md)：按连接 slab 分配、多观众载荷共享、GOP 缓存与 HLS 切片快照。
- [核心设计取舍](design-decisions.md)：小包分配、载荷共享、并发回源合并、关键帧切配置、异步录制收尾、HLS 切片延后淘汰。
- [性能与容量数据](performance.md)：分配器压测、GC 开销、1C2G 单机容量与 30 分钟长稳记录。
- [Slab 块大小实测](slab-sizing.md)：64–512KiB 对 GC CPU 和留存堆的影响对比。
- [慢消费者隔离实测](io-isolation.md)：慢观众写阻塞隔离与断连回收耗时记录。
