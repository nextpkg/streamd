# 性能与容量数据

## 1. 分配器微基准：逐包 `make` vs Slab

2026-11-01 实测（Apple M4 / darwin/arm64，Go 1.27.3，代码 `8c54c8e`，基准见 [`slab_benchmark_test.go`](../rtmp/core/slab_benchmark_test.go)）。单核跑 3 轮 × 200ms 取中位数，原始输出在 [allocation-benchmark.txt](data/allocation-benchmark.txt)：

| 请求大小 | 逐包 `make` (ns/op) | Slab (ns/op) | B/op | allocs/op (`make` / Slab) |
| --- | ---: | ---: | ---: | --- |
| 128B | 25.00 | 9.773 | 128 | 1 / 0 |
| 1KiB | 72.73 | 48.48 | 1024 | 1 / 0 |
| 400KiB | 21435 | 21627 | 409600 | 1 / 1 |

- 128B 和 1KiB 小包的分配耗时分别降到逐包 `make` 的 **39%** 和 **67%**。
- 400KiB 超过 256KiB 块上限，走独立 `make`，两者无差异。
- `0 allocs/op` 是整数舍入显示：256KiB 块连续切 128B/1KiB 时分别每 2048/256 次触发一次底层块申请，总分配字节不变，降的是分配次数。

复现命令：

```sh
GOMAXPROCS=2 go test ./rtmp/core -run '^$' \
  -bench '^BenchmarkMediaAllocationComparison$' \
  -benchmem -benchtime=200ms -count=3 -cpu=1
```

## 2. 等量工作下的 GC 开销

![相同处理量下逐包 make 与 slab 的耗时、GC CPU 估计和 GC 周期对比](images/gc-comparison.svg)

同环境（代码 `3b807e4`，`GOMAXPROCS=1`、`GOGC=100`、`GOMEMLIMIT=256MiB`），每种策略跑 3 个独立进程，各连续申请 5,000 万个 1KiB 包（累计约 51.20GB），三轮中位数如下（原始数据见 [gc-comparison.json](data/gc-comparison.json)）：

| 指标 | 逐包 `make` | Slab | 变化 |
| --- | ---: | ---: | ---: |
| 总耗时 | 4.334 s | 1.424 s | −67.2% |
| GC CPU 估计值 | 0.979 CPU·s | 0.895 CPU·s | −8.6% |
| GC 周期 | 16,770 | 15,023 | −10.4% |

分配次数从 5,000 万次降到约 19.5 万次。更细的 64–512KiB 分块对比见 [slab-sizing.md](slab-sizing.md)。

## 3. 1C2G 容器容量实测

2026-10-31 实测（代码 `75351b0`，ARM64 Linux 容器）：服务端限额 **1 CPU / 2GiB**，压测客户端另限 1 CPU / 768MiB。推流素材为 720p/24fps H.264/AAC（单路约 0.70Mbps），开启 HLS 和 tmpfs TS 录制，每档 HLS 就绪后持续接收 20 秒并校验 HTTP-FLV 封装结构：

| 推流路数 | HTTP-FLV 观众数 | 服务端 CPU（平均 / 峰值，核） | 服务端峰值 RSS | 合计出口码率 |
| ---: | ---: | --- | ---: | ---: |
| 1 | 1 | 0.039 / 0.042 | 20.9 MiB | 0.70 Mbps |
| 4 | 4 | 0.055 / 0.063 | 41.1 MiB | 2.80 Mbps |
| 8 | 8 | 0.092 / 0.110 | 61.6 MiB | 5.62 Mbps |
| 16 | 16 | 0.128 / 0.155 | 107.8 MiB | 11.27 Mbps |
| 1 | 8 | 0.051 / 0.057 | 117.9 MiB | 5.59 Mbps |
| 1 | 32 | 0.077 / 0.099 | 138.0 MiB | 22.39 Mbps |
| 1 | 64 | 0.116 / 0.162 | 140.6 MiB | 44.79 Mbps |

全部档位顺序跑完后，空闲 RSS 回落到约 25.8MiB，活动流、播放与录制计数归零。从数据看，在单核场景下，不转码转发的 CPU 占用很低（1 推 64 拉峰值仅 0.162 核），实际线上往往会先撞到**公网出口带宽上限**。

## 4. 30 分钟长稳压测

同版本运行 1 路推流 + 16 路 HTTP-FLV 观众 + HLS + TS 录制：
- 16 路连接全部撑满，最短持续 1800.58 秒；
- 服务平均 CPU 约 0.034 核，进程峰值 RSS 25.8MiB，结束后回落到 23.1MiB（容器峰值内存 224.7MiB，含 tmpfs 录像）；
- 落盘的 301 个 TS 文件全部通过离线 FFmpeg 解码与 DTS 连续性检查（共 43,273 帧），无 OOM，结束后 goroutine 回到基线 14。

## 5. 自测与压测建议

- 功能链路验证：先跑 `make e2e-relay`（双进程推拉 + 三协议播放 + 录制），`make e2e-list` 可查看全部场景（需安装 `ffmpeg`/`ffprobe`）。
- 线上容量评估：务必把压测端和服务端分开限额，按真实业务码率、协议比例和磁盘/对象存储写入配置逐档加压，重点盯出口带宽、队列饱和次数、RSS 与录制延迟。
