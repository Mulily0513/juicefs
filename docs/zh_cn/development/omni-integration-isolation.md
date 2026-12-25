# OmniStore 集成代码隔离

本轮仅修改 JuiceFS `omnistore-integration` 的代码归属和依赖边界，不修改 OmniChunkStore 服务端、CLI、聚合参数、数据编码或持久化协议。功能和磁盘布局约束见 [Omni 物理映射](omni-physical-map.md)。

## 目录与职责

```text
pkg/omnistore/
├── bulk/       packing.go, source/ (Linux 源文件安全读取)
├── client/     client.go, client_test.go
├── config/     endpoint.go, endpoint_test.go, layout.go
├── gc/         recovery.go, recovery_test.go
├── journal/    pending.go, upload.go, record.go, record_test.go
├── layout/     blockmap.go, pending.go, layout_test.go
├── packing/    engine.go, exact.go, greedy.go, planner.go, repack.go, validate.go
│               engine_test.go, planner_test.go, planner_benchmark_test.go
├── pending/    packing.go
└── storage/    native.go, packed_writer.go, packed_writer_test.go, probe.go, cache.go, cache_test.go
```

| 模块 | 职责 | 直接业务依赖 |
| --- | --- | --- |
| `config` | 解析 Endpoint、Pool ID 与原生存储约束、Pending 单 Slice 上限 | 无 |
| `client` | 创建 OmniSDK 客户端，配置传输与指标，管理客户端生命周期 | `config`、OmniSDK |
| `storage` | 原生 Chunk PUT / Offset Read / Delete、原生引用校验、Probe、Packed Chunk 持久化 | `client`、`journal`、`packing`、OmniSDK |
| `journal` | `PackingAttempt`、写入意图校验、Pending 分页条目、上传元数据接口 | 无；Meta 实现具体事务 |
| `packing` | 有界窗口、FFD 与现有算法、聚合构建和内存所有权 | 无业务依赖；沿用 B-tree、跳表等通用容器 |
| `bulk` | 维护聚合 Engine 和任务索引，消费结果，协调上传、发布和收尾 | `packing`、`storage` |
| `pending` | 分页读取 TiKV 暂存文件，提交聚合，上传并转换映射，统计与清理 | `journal`、`packing`、`storage`；读写通过回调注入 |

```text
Cmd ──组装───────────────┬── pending ──┐
Sync ──筛选与任务完成───┴── bulk ─────┼── packing
                                      └── storage ── client ── config
Chunk ──Page、并发、缓存与指标───────────────┘│      │
Meta ──事务实现与回调────────────────── journal      └── OmniSDK
VFS ──Slice 解析与读写生命周期── Chunk / Meta
```

实际 Go 依赖图中 `storage` 也直接引用 SDK 的原生请求、结果和引用类型。没有把 SDK 的 DTO 再包装一遍，也没有将 JuiceFS 的 `Context`/`Ino` 类型复制到 OmniStore；`journal` 对二者只要求 `context.Context` 和 `~uint64`。`meta.Format` 仍独占持久化字段及 JSON 兼容规则；Packing Engine 参数留在 Engine，Sync 选项留在 Sync，不合并无关配置。

## 迁移与必要耦合

| 原位置 | 新位置与保留原因 |
| --- | --- |
| `pkg/object/omnistore.go` | SDK 初始化移至 `client`，Endpoint 校验移至 `config`；不保留 ObjectStorage 转发接口。 |
| `pkg/packing/` | 整目录迁至 `pkg/omnistore/packing/`，含单测、Benchmark；算法与参数不变。 |
| `pkg/chunk/omni_physical.go`、`packed_writer.go` | 原生操作、校验和 Packed Writer 移至 `storage`；`pkg/chunk/omni_physical.go` 保留私有 `rSlice`/`wSlice`、Page、缓存、singleflight、限流及指标适配。Cmd 从同一 Store 注入 Packed Writer，不再向 Chunk 反向取客户端。 |
| `pkg/sync/packing.go`、`cmd/object.go` | 引擎调度、聚合上传和文件级完成移至 `bulk`；`pkg/sync/omni_packing.go` 保留筛选、对象读取和统计回调，`cmd/omni_object.go` 保留路径、inode、发布及组装。 |
| `cmd/pack_pending.go` | 迁移循环移至 `pending`；`cmd/omni_pack_pending.go` 保留命令注册、参数、卷/会话和回调组装。 |
| Meta 写入意图、Pending 条目 | 公共协议移至 `journal`；`pkg/meta/omni_tkv_packing*.go` 留在 Meta，避免拆开 Session Ownership、Pin、引用计数、临时数据和映射切换事务。 |
| Meta 物理映射与回收 | `pkg/meta/omni_{backup,base,format,redis,slice,sql,tkv}.go`；继续用后端私有事务、Key/编码和共享引用逻辑。 |
| VFS、Object | `pkg/vfs/omni_{reader,writer,compact}.go` 适配 Pending 和 Physical Slice；Cache Filler 的迭代与调度仍归 VFS。`pkg/object/file_packing_linux.go` 保持 Linux 限制，并使用私有 `filestore` 状态确认源文件身份。 |
| Cmd | `cmd/omni_{format,gc,mount,object,pack_pending,storage,sync}.go` 承担 Omni 专有 CLI 适配与依赖组装，普通路径仍走原有的构造、请求和生命周期逻辑。 |

## 第二轮：函数级隔离

- `layout` 持有 BlockMap、Pending Payload 和 Alias 的字节格式；Meta 仍负责 Slice 及 Key 校验、事务和引用计数。
- `config` 持有卷版本及能力约束；`meta.Format` 保留持久化字段和布局变更检查。
- `gc` 持有 Journal 分页恢复策略；未证明归属的写入尝试仍保留，不按超时删除物理数据。
- `bulk/source` 持有 Linux 文件身份和读前、读后校验。独立子包避免普通 ObjectStorage 传递依赖 OmniSDK。
- `journal` 持有 Upload Record 的字段与校验；TiKV Key 和 Session/Pin 事务仍在 Meta。`storage` 持有原生缓存键和命名空间算法，沿用原缓存目录格式。

## 上游侵入量

以下为第一轮重构统计。统一基线为从 JuiceFS 官方仓库取得的实际共同祖先 `4da0beda87e88e0343c5d01ebfb1e01275466c1c`；重构前为 `0549e369`。上游原始文件用 `git diff --no-renames --diff-filter=M --numstat` 统计。专有代码使用 Go 源文件物理行数（含测试、空行和既有文件头），不把混合文件整份记作适配代码；迁移前独立目录按 `pkg/packing` 计。

| 指标 | 重构前 | 重构后 | 变化 |
| --- | ---: | ---: | ---: |
| 修改的上游原始文件 | 49 | 40 | −9 |
| 上游原始文件新增行 | 3,066 | 1,031 | −2,035 |
| 上游原始文件删除行 | 212 | 212 | 0 |
| 上游原始文件 Diff 行 | 3,278 | 1,243 | −2,035（−62.1%） |
| OmniSDK 直接生产依赖 Package | 2（Chunk、Object） | 2（隔离后的 Client、Storage） | 总数不变；主线 Package 2 → 0 |
| OmniSDK 直接依赖，含测试，按目录去重 | 3（含 VFS） | 3（含 VFS） | VFS 的模拟测试仍使用 SDK 类型 |
| 独立实现目录 Go LOC | 1,667 | 2,545 | +878 |
| 其他 Package 专有文件 Go LOC | 2,145 | 4,393 | +2,248；主要来自原文件迁移 |

### 仍修改的上游原始文件

| 文件 | 保留的接入点及原因 |
| --- | --- |
| `cmd/format.go` | 共用 CLI flag 注册、卷装载/初始化，以及阻止物理卷走字符串对象接口的检查。 |
| `cmd/gateway.go` | Gateway 使用共用卷生命周期和数据存储组装。 |
| `cmd/gc.go` | 按卷布局选择物理回收，保留现有 CLI 参数。 |
| `cmd/main.go` | 注册 `pack-pending`。 |
| `cmd/mount.go` | 装配并关闭存储、传递块大小和配置重载，维持 Mount 背景任务和退出顺序。 |
| `cmd/mount_unix.go`、`cmd/mount_windows.go` | 信号/退出钩子传递关闭函数；平台代码仍拥有卸载处理。 |
| `cmd/object.go` | 普通与打包共享 JFS 构建和请求生命周期；临时文件所有权与发布必须结合原有 `Put`/Multipart 流程。 |
| `cmd/sync.go` | Flag 注册、源/目的端角色分流、接入 Sync 参数与完成回调。 |
| `cmd/integration_test.go`、`cmd/mount_test.go`、`cmd/object_test.go` | 既有 CLI 集成测试入口、隔离挂载工具和 JFS 测试参数。 |
| `go.mod`、`go.sum` | 本地相邻 SDK 模块与新增依赖锁定。 |
| `integration/Makefile` | 现有集成测试构建入口。 |
| `pkg/chunk/chunk.go` | Chunk 接口声明及原生 Slice 的范围适配契约。 |
| `pkg/chunk/cached_store.go` | 持有 Page、缓存、并发上传及 Slice 生命周期，不能在独立模块另做一套。 |
| `pkg/fs/fs_test.go`、`pkg/gateway/gateway_test.go` | 现有测试入口的可选后端和清理；专有用例单独存放。 |
| `pkg/meta/base.go` | 后端私有契约、装载/会话边界、写入/压缩/回收协调以及不兼容备份保护。 |
| `pkg/meta/config.go`、`pkg/meta/interface.go` | `Format` 持久化字段和版本检查；Meta 的能力接口、消息常量及共享类型。 |
| `pkg/meta/dump.go`、`pkg/meta/tkv_bak.go` | 在真正读取/导入元数据时拒绝无法安全恢复的布局。 |
| `pkg/meta/redis.go`、`pkg/meta/tkv.go` | 元数据与 BlockMap/引用在同一事务写入；保留原有创建、压缩及清理事务边界。TiKV 还负责 Clone 和导入适配。 |
| `pkg/meta/sql.go` | SQL 不支持的布局/操作必须在已有入口拒绝或区分。 |
| `pkg/object/file.go` | 在枚举/`Head` 仍持有文件 stat 时记录身份，避免重新 stat 导致身份错误。 |
| `pkg/object/object_storage.go` | 保留既有列表取消/并发修正；不在代码迁移中退回旧行为。 |
| `pkg/sync/checkpoint.go`、`pkg/sync/config.go` | Packing 标记参与原 Checkpoint 身份与恢复验证；保留 CLI 映射。 |
| `pkg/sync/sync.go`、`pkg/sync/sync_test.go` | 原工作队列、全局限流及完成顺序；相关真实后端 Checkpoint 回归。 |
| `pkg/vfs/compact.go` | 复用原有拼接、重试与关闭，只在读取映射和写出回执处适配。 |
| `pkg/vfs/fill.go`、`pkg/vfs/internal.go` | Cache Iterator 使用原生映射和切片范围，保留现有 Page/并发及内部消息处理。 |
| `pkg/vfs/reader.go`、`pkg/vfs/writer.go` | 保留已有 Slice 队列、Flush/Fsync、失效与引用生命周期，在已有边界挂接。 |
| `pkg/vfs/compact_test.go`、`pkg/vfs/vfs_test.go` | 保留公共测试夹具的生命周期及原生读写能力选项；专有用例单独存放。 |

## 验证与限制

- 在个人 WSL 重新构建 JuiceFS 与 Meta 测试二进制。`pkg/omnistore/...`、Packing/Storage race、Cmd/Chunk/FS/Gateway/Meta/Object/Sync/VFS 相关选定单测和 `git diff --check` 通过。依赖检查包括测试 import，确认 `pkg/omnistore` 不依赖 JuiceFS 业务 Package，Packing 不引用任何本项目 Package。
- 普通非 Omni 路径：SQLite 元数据、本地文件对象存储，Sync 写入与读回，对 5 MiB 随机数据及短文本逐字节比对通过。
- Omni 路径：同一 JuiceFS 二进制验证三副本 Immutable、TCP + SPDK `io_uring`、TiKV 8.5.0。覆盖原生 FUSE/S3、Bulk Sync 与重试、Pending FUSE/S3、Fsync 后读回和迁移、Shared Slice、Overwrite/Append/Truncate、Clone/CopyFileRange、Compaction、重复 GC、最后引用回收和上传后 SIGKILL 恢复。
- 用现有布局校验、物理映射测试、备份拒绝测试及真实 TiKV 上的 Journal/Pending 测试核对配置和事务边界。未执行逐一打开历史真实卷的兼容矩阵。未执行全量多数据库套件、GitHub Actions、物理 NVMe/RDMA 或真实掉电测试。
- 保留相邻 SDK 的构建/原生库依赖。向官方 JuiceFS 同步时，优先审查 Meta 事务入口、VFS 执行生命周期和 Sync 任务适配；这些是有实际语义的最小耦合，不引入第二套协议或执行框架消除它们。
## Native Payload 生命周期

普通 FUSE Write 和 S3 PUT 将入口数据填进当前物理块的可写租约。租约
来自 `pkg/omnistore/storage`，`wSlice` 保持其所有权直至上传移交或 Abort。
只有从物理块起点开始、首段至少 `min(128 KiB, blockSize)` 的普通写才尝试
申请共享槽；补洞和已有普通 Page 不切换到租约。同一个块后续写入沿用
其已有缓冲，提交时封存实际长度。TCP 或资源不足沿用普通 Page；Pending
写入 TiKV 仍需产生独立的元数据存储值。

单物理块、无空洞的大块读取可以由 VFS Page 接管只读租约。Page 的最后一个
引用（包括 Slice 子页）释放后归还该槽位。每个 Storage 用原子操作在发起
读取前预留预算，从原先一个借用 Page 改为 `floor((SDK 槽数 - 2) / 2)`：
默认 8 槽允许 3 页，16 槽允许 7 页。SDK 保留最终准入权：长驻 Page 和普通
写构建器仅能使用共享槽，短读和 Packing 分别可以使用专用读槽和写槽。
无预算或槽位时走兼容路径；若 SDK 已返回 Go 数据，直接使用，不重新发请求。
读到尾部且无使用者的 Native READY Page 立即丢弃；现有空闲扫描在约一秒的
空闲阈值后尝试回收其余 Native READY Page，不强制回收活引用。预读共用预算；
需要长期缓存时复制到普通 Page，不将 Native 租约留在块缓存。
缓存命中、拼接多个逻辑区间及小读仍可走原有的 `ReadAt`；FUSE 和 HTTP 调用者
提供的目标缓冲仍需复制，不能把这两条入口宣称为绝对零拷贝。

Bulk 和 Pending Packing 共用注入式缓冲分配器：规划保持 FFD，构建阶段
通过 `io.ReadFull` 把每个源填到最终打包缓冲的偏移，发布阶段使用同一个
Native 租约向已登记的 Write Intent 写入，不构建完整的中间 Go PackedChunk。
TCP 或获得不到租约时复用单个有界 Go 打包缓冲。Journal、Pin、CAS 和
发布顺序不变。`OMNISTORE_SDK_NATIVE_PAYLOAD_SLOTS` 可调整 Native 客户端
注册区，服务端 Runtime DMA Pool 独立且不受该容量影响。

### 数据流和剩余拷贝

| 路径 | 缓冲所有权与拷贝边界 |
| --- | --- |
| FUSE 写 / Gateway PUT | 入口缓冲 → 当前 `wSlice` 的 Native 写租约；Upload 封存并移交，三副本共享地址，等待各自完成。入口数据仍要填入一次。 |
| FUSE 读 / Gateway GET | OSD SPDK 读取的 DMA 区 → 客户端 Native 只读租约 → VFS Page；FUSE/HTTP 调用者仍持有自己的缓冲。 |
| Bulk Packing | `io.ReadFull` 直接填最终目标偏移；Packing 侧持有租约直到用已注册的 Intent 交给 SDK。 |
| Pending Packing | TiKV 返回的源数据填入同一目标缓冲；仍需复制 TiKV 响应，消除的是整个 PackedChunk 的二次准备。 |
| Compaction | 保留原有跨 Slice 拼接、临时 Page 与提交契约；其输出可以进入普通写租约，但源读取和拼装仍可能复制。 |
| 缓存与预读 | 预读可以借用共享槽，受相同预算和空闲回收管理；长驻缓存只留普通 Page，命中不占 Native 槽位。 |
| TCP / 旧协议 / 小块与资源不足 | 原接口继续可用；不保证用户态零拷贝。普通 TCP Socket 的内核数据路径不在本轮优化范围。 |

Bulk 复用 `sync --metrics`，Pending 可指定 `pack-pending --metrics`；
关注 `packing_lease` 与 `packing_buffer_fallback`，并与 SDK 的
`native_prepare_copy`、OSD `pg_copy` 对照。逻辑拷贝计数不覆盖内核或硬件 DMA。

### 本轮联调与对照

本轮使用相邻两仓的新代码，在个人 WSL 的三副本 Immutable 集群验证
Soft-RoCE / TCP + SPDK io_uring：真实 FUSE 与 S3（含重启、全量及区间读），
SDK Intent 写入和延迟对端时取消，TiKV 8.5.0 Bulk/Pending、Journal/Pin、
CAS 和逐字节读回。单位测试覆盖 Page 引用和租约释放、Packing 缓冲身份；
日志及 Prometheus 原始样本在 WSL 的 `.cache/lease-tools/`。

最后复验中，SDK 的 `go test ./...` 和 `go test -tags omnistore_rdma ./...`
均通过；JuiceFS 在隔离 Redis 中运行
`go test -tags omnistore_rdma ./pkg/omnistore/... ./pkg/vfs ./pkg/chunk ./pkg/sync`，
覆盖物理块发布、Compaction、缓存及 GC 单测。普通非 Omni 后端以 SQLite +
本地文件后端写入、下载并比对 5 MiB 随机文件和短文本。三副本部分失败和重试
由共享的 WriteOnce 单测覆盖；另有实际暂停 RDMA 对端的租约取消试验，
但未逐个故障点重跑全部后台恢复矩阵，也未运行物理 RNIC / NVMe。

联调入口为 `.cache/lease-tools/run-fuse-gateway.sh`（在两仓同级目录）；
默认 Soft-RoCE，设置 `OMNI_LEASE_TRANSPORT=tcp` 运行 TCP；
完整 OSD 重构建后的运行记录为 `juicefs-rdma.F7OlVx`（RDMA）和
`juicefs-rdma.HRA6Tg`（TCP）。旧 RDMA 对端兼容试验在 `juicefs-rdma.bJIvCf`。

64 MiB FUSE 文件、同一集群、相同 fsync 策略的 ABBA 实验：

| 指标 | 基线两轮 | 租约两轮 |
| --- | --- | --- |
| Go → Native 拷贝 | 56 / 32 MiB | 8 / 0 MiB |
| Native → 调用方 `ReadAt` 拷贝 | 63.88 / 63.88 MiB | 51.88 / 51.88 MiB |
| VFS 借用 Native 读取 | 0 / 0 MiB | 12 / 12 MiB |
| 写吞吐 | 336.0 / 80.0 MiB/s | 154.7 / 69.6 MiB/s |
| 读吞吐 | 705.9 / 639.8 MiB/s | 678.4 / 670.4 MiB/s |
| 写进程 CPU | 0.160 / 0.240 s | 0.170 / 0.250 s |
| 读进程 CPU | 0.090 / 0.100 s | 0.090 / 0.090 s |
| 写 Go 累计分配 | 78.2 / 174.9 MB | 78.5 / 154.1 MB |
| 读 Go 累计分配 | 45.7 / 45.1 MB | 37.0 / 40.7 MB |
| Native 注册区 / 峰值使用 | 32 MiB / 未采集 | 32 MiB / 写 28 MiB、读 20–24 MiB |

计数属于各自路径，不能把未计入 `native_prepare_copy` 的字节全部视为零拷贝；
压力下仍可能进入兼容路径。本机数据足以展示复制路径改变，吞吐波动大，
不证明吞吐或 CPU 有稳定收益，也不代表物理 RNIC / NVMe 的结果。

Bulk Packing 对照使用同一集群与 TiKV、2048 个 32 KiB 文件、2 线程和相同
Checkpoint 选项。ABBA 四轮写入后全部下载并逐字节比对：基线 3.67 / 3.16
MiB/s，租约版 3.66 / 3.70 MiB/s。租约版两轮均观察到 64 MiB
`packing_lease`、0 `packing_buffer_fallback`、0 `native_prepare_copy`；
各 OSD 的 PG 仍直接借用收到的 DMA 缓冲。基线按代码路径需要为打包数据
额外做一次 Go → Native 拷贝，旧 CLI 未注册该计数，不能把估算当成实测。
进程 CPU 基线 4.83 / 6.48 s、租约版 5.14 / 5.22 s；最近一次 Prometheus
采样的累计 Go 分配为 317 / 346 MB 与 405 / 400 MB（未隔离指标注册自身
开销，不能归因于复制路径）。注册区 32 MiB，第一轮租约版峰值 2 槽
（8 MiB）。此样本验证拷贝减少，不证明总体性能提升。

### 共享槽预算复验

在同一 WSL 三副本 Soft-RoCE + SPDK `io_uring` 集群内比较单 Borrower 和
共享槽预算，每个配置各两轮，顺序 ABBA，启用相同 Fsync 策略。64 MiB
顺序 FUSE 读取和混合读写均逐字节比对；混合场景为 8 个读线程加 4 个小文件
写线程，写入 128 × 32 KiB。以下是两轮实测值，不是置信区间。

| 指标 | 8 槽：旧 → 新 | 16 槽：旧 → 新 |
| --- | --- | --- |
| 顺序借用字节 | 8 / 12 → 35.875 / 31.875 MiB | 8 / 8 → 59.875 / 55.875 MiB |
| 顺序 `ReadAt` 拷贝 | 55.875 / 51.875 → 28 / 32 MiB | 55.875 / 55.875 → 4 / 8 MiB |
| 顺序读吞吐 | 554.7 / 716.9 → 653.3 / 506.1 MiB/s | 644.8 / 696.9 → 656.0 / 84.0 MiB/s |
| 顺序读进程 CPU | 0.09 / 0.10 → 0.08 / 0.08 s | 0.09 / 0.09 → 0.07 / 0.10 s |
| 顺序读 Go 累计分配 | 41.3 / 41.0 → 29.6 / 37.0 MB | 41.5 / 41.4 → 7.5 / 12.0 MB |
| 顺序写 Native Prepare 拷贝 | 0 / 0 → 12 / 8 MiB | 0 / 0 → 0 / 0 MiB |
| 混合读吞吐 | 873 / 794 → 1031 / 924 MiB/s | 1042 / 982 → 1180 / 1106 MiB/s |
| 混合 ReadAt 拷贝 | 19.75 / 67.63 → 55.75 / 63.63 MiB | 111.13 / 115.13 → 67.5 / 63.63 MiB |
| 混合进程 CPU | 0.53 / 0.48 → 0.44 / 0.44 s | 0.44 / 0.42 → 0.41 / 0.40 s |
| 混合 Go 累计分配 | 217 / 166 → 157 / 136 MB | 137 / 137 → 87 / 91 MB |
| 混合读 P50 / P99 | 1.06–1.20 / 90–91 → 1.07–1.32 / 69–94 ms | 1.54–1.97 / 62–63 → 1.36–2.25 / 60–64 ms |
| 混合 Fsync P50 / P99 | 7.03–7.39 / 17–37 → 7.00–7.91 / 13–27 ms | 7.35–7.56 / 17–28 → 7.31–7.35 / 14–33 ms |

按可申请借用的读取字节计算，新版顺序覆盖率为 8 槽约 50–56%、16 槽约
87–94%；混合约 22%、44–47%。基线没有 eligible 计数，顺序仅以 64 MiB
负载为分母：8 槽约 13–19% → 50–56%，16 槽约 13% → 87–94%。顺序读
Native 占用峰值是 6 / 8 槽（24 / 32 MiB），混合是 7 / 15 槽
（28 / 60 MiB）；注册量分别仍为 32 / 64 MiB。顺序读租约平均持有约
11–14 ms。预算拒绝是主要退化原因；混合各有一轮出现一次共享槽耗尽，
SDK 仍完成读写。8 槽给写入保留推进资源的代价是普通构建器更容易回退，
后续上传可能需要 Native Prepare 拷贝。16 槽仍出现一轮低吞吐；没有系统
调度或设备时间线能解释该异常，不把减少拷贝等同于稳定吞吐改善。

`lease_eligible` 是进入借用准入的字节，不是线上的 Split 字节；后者需看
OSD 传输计数。Fallback 以固定原因记录次数和逻辑字节：预算、共享槽耗尽、
SDK 不支持/不可用、非 Native 回包、小范围、逻辑/物理边界、缓存命中/填充、
Pending、Compaction，以及小写和写构建器不可用。成功回包按实际传输区分
`tcp_reply`（包括 Auto 选择 TCP）和 `rdma_non_split_reply`（包括旧 RDMA 对端），
共享槽耗尽优先记为 `native_pool_exhausted`，未提供传输归因的后端保持
`non_native_reply`。`slice_subrange` 记录回退到普通 Page 的物理子区间，
涵盖 Shared Slice 的直接范围和别名，也包括普通切片的部分范围，不额外访问元数据。
子区间可以借用，不计入回退的成功 Native 包装；计数可能重叠，不应相加。
内核、TiKV 响应及适配器复制不因 SDK Lease 或 Split 指标增加而消失。

实验记录位于 WSL 两仓同级 `.cache/lease-tools/`：`shared-slots-final.log`
（Native/SDK 和 race）、`shared-slots-jfs-full.log`（Redis 相关包），
`juicefs-rdma.bs8EOe`（RDMA FUSE/S3、共享槽耗尽与取消）、
`juicefs-rdma.veRoCZ`（TCP FUSE/S3）、`juicefs-rdma.ZWgBEV` / `ESrEeO`
（8/16 槽顺序）和 `juicefs-rdma.E8wJlq` / `VqlXKx`（8/16 槽混合）。
共享槽占满时，实际集群测试核对短读、写保留槽的三副本写入、Client Close
后租约内容及最后释放。`juicefs-rdma.NWbJIQ` 用新版复跑了 TiKV Bulk
和 Pending（含 Shared Slice、逐字节校验、Fsync、重挂载与 Gateway 重启）；
`non-omni.wvehNV` 验证 SQLite + file 后端数据不变。Compaction 与三副本
部分失败重试分别由 VFS 和 SDK 单测覆盖。

`juicefs-rdma.gxBrJO` 在默认 8 槽下用相同配置复跑 Bulk ABBA：吞吐旧版
4.80 / 5.17 MiB/s，新版 5.02 / 5.25 MiB/s，四轮逐字节比对通过。新版两轮
均为 64 MiB `packing_lease`、0 `packing_buffer_fallback`、峰值 2 槽；
`native_prepare_copy` 为 72,794 / 54,874 字节，是 SDK 全进程计数，不能都
归因到打包。CPU 旧版 5.02 / 4.77 s、新版 5.09 / 4.79 s。该结果证明
Packing 保留 Native 构建路径，不证明稳定提速。`juicefs-rdma.ouecXa`
在同一 SDK 客户端的两个共享槽被普通构建器占住时，用剩余写槽完成真实 TiKV
Journal 登记、三副本写入、接管和逐字节读回。未做物理 RNIC / NVMe 测试。

指标复验：`juicefs-rdma.RSgePM` 的 Auto→TCP、`juicefs-rdma.bsBKMO`
的 Legacy RDMA 均通过 FUSE/S3，分别采到 9,306,112 字节的对应回包指标；
`juicefs-rdma.VfMTQO` 复跑 Soft-RoCE FUSE/S3 和 TiKV Bulk/Pending，冷挂载
逐字节核对两个共享范围，`slice_subrange` 记录 8,192 字节。
`vfs-native-retirement.log` 的三次 race 测试覆盖部分消费、读到末尾、
READY 预读页空闲回收及活引用仍能读、最后一个子页释放后才归还租约。

### 最终版本复验

`juicefs-rdma.IEUFJn/run.log` 在 16 槽配置下以 256 MiB 文件复跑顺序
FUSE 读写 ABBA，四轮逐字节校验通过：

| 顺序读指标 | 基线两轮 | 新版两轮 |
| --- | --- | --- |
| `ReadAt` 拷贝 | 223.875 / 223.875 MiB | 28 / 20 MiB |
| 借用字节 | 32 / 32 MiB | 227.875 / 235.875 MiB |
| 进程 CPU | 0.28 / 0.28 s | 0.22 / 0.24 s |
| Go 累计分配 | 42.3 / 42.4 MB | 13.7 / 14.2 MB |
| 吞吐 | 844.4 / 845.0 MiB/s | 896.8 / 826.6 MiB/s |
| Native 占用峰值 | 6 / 6 槽 | 8 / 8 槽 |
| SDK 槽位分配拒绝 | 0 / 0 | 0 / 0 |

未复现 64 MiB 对照中单轮 84 MiB/s 的结果，无法确定此前异常的原因；
顺序写吞吐波动较大，不据此判断性能提升。新版借用 Page 平均持有
14.5 / 16.9 ms，7 / 5 次借用因 JuiceFS 预算回退，并非 SDK 槽位耗尽。

`juicefs-rdma.XpraJL/run.log` 在默认 8 槽下用真实 FUSE 和 TiKV 对 Pending
执行独立 ABBA，每轮 256 × 32 KiB，全部迁移，无 stale 或 failed；回下载
逐字节一致。每轮均记录 8 MiB Packing Lease。吞吐基线 3.78 / 3.70 MiB/s，
新版 3.58 / 3.60 MiB/s；进程 CPU 分别为 1.27 / 1.32 s 和 1.41 / 1.36 s。
该样本中新版略慢，未定位原因，不将差异归因于某条拷贝或锁路径。

`juicefs-rdma.8iOvuN/run.log` 在三副本借用写期间终止一个必需 OSD，另两台
各记录 8 次新增本地借用写提交；SDK 没有返回写成功或 Chunk ID，已确认的
数据仍可读。保留盘并重启全部 OSD 后，旧数据读回和新写入均通过。SDK 单测
另覆盖部分结果失败后的重试；两种证据不等同于实机掉电测试。

[GitHub Actions 51568103323](https://github.com/Mulily0513/OmniChunkStore/actions/runs/51568103323)
验证 OmniChunkStore `5cd2c8f6` 与 JuiceFS `25de0a8c`，通过 Protocol Check、
单元测试及三副本 FUSE 和 S3 Gateway。该次 CI 使用 Soft-RoCE 与 KVM/QEMU
模拟 NVMe，未运行可选 TCP + `io_uring` Job，不代表物理硬件验收。
WSL 隔离三副本 `juicefs-rdma.iBpK52/run.log` 补跑 TCP + SPDK `io_uring`，
FUSE、S3 Gateway 和 SDK Immutable 写入与读回通过。

`juicefs-rdma.ekuVrG/compaction/` 用最终功能版在三副本 Soft-RoCE + SPDK
`io_uring` 上补测实际 Compaction。FUSE 以独立 Fsync 写入三个 256 KiB
片段，中间保留 256 KiB 空洞；卸载后用 `juicefs gc --compact --threads 1`
在隔离卷上执行压实。`info --raw` 显示三个旧 Slice 和空洞替换成唯一的新
1 MiB Slice；再次挂载后全文件逐字节一致，含原空洞的全零范围。这和只确认
压实 RPC 返回成功或只运行本地 VFS 单测不同。

`juicefs-rdma.aXHw3B/run.log` 在 8 槽下用 Soft-RoCE + SPDK `io_uring`
执行 90 秒混合 FUSE 验证：8 个读线程逐字节比较 101.34 GiB，4 个写线程
验证 2,275 次 32 KiB 写入、Fsync 和读回。应用读字节含缓存命中，不能
作为网络字节或零拷贝覆盖率分母。SDK 记录读/写槽位分配拒绝 3,695 / 404
次，仍借用 5.45 GiB；Native 占用峰值 8 槽，Borrowed Page 峰值 3，
采集结束时 8 槽全空闲、Borrowed Page 为 0。首次用 8 GiB 测试盘运行
（`juicefs-rdma.zpyIYL/run.log`）触发 SPDK `ENOSPC`，使用新建的 32 GiB
稀疏测试盘复跑，负载与断言不变。这不是长期稳定性或物理设备验收。

### 线上 Split 与客户端拷贝分别计量

在同一 WSL 三副本 Soft-RoCE + SPDK `io_uring` 环境，对两个容量各做四轮
256 MiB 顺序 FUSE ABBA。每轮写后 Fsync、卸载后重新挂载，再读取并逐字节
对照。每个容量内，旧版单 Borrower 和新版共享槽预算使用同一个 OSD 版本
与 Native SDK 动态库；这里对比的是客户端准入策略，不是协议重构前后。
原始客户端和 OSD Prometheus 快照及 `summary.tsv` 位于同级实验目录
`juicefs-rdma.a0wuwE`（8 槽）和 `juicefs-rdma.kZKq9c`（16 槽）。

| 指标 | 8 槽：旧 → 新 | 16 槽：旧 → 新 |
| --- | --- | --- |
| 读：OSD 已释放的 Split 数据 | 四轮均 255.875 MiB | 四轮均 255.875 MiB |
| 读：JuiceFS 借用数据 | 32 / 32 → 111.875 / 107.875 MiB | 32 / 32 → 235.875 / 235.875 MiB |
| 读：`ReadAt` 拷贝 | 223.875 / 223.875 → 144 / 148 MiB | 223.875 / 223.875 → 20 / 20 MiB |
| 读：FUSE 操作 P50 / P99 桶上界 | 四轮均 0.032 / 0.340 ms | 四轮均 0.032 / 0.340 ms |
| 读：墙钟吞吐 | 889.1 / 645.6 → 710.4 / 738.7 MiB/s | 854.2 / 805.0 → 757.5 / 764.2 MiB/s |
| 读：JuiceFS 进程 CPU | 0.28 / 0.30 → 0.28 / 0.27 s | 0.27 / 0.30 → 0.30 / 0.24 s |
| 读：Go 累计分配 | 42.0 / 42.2 → 30.3 / 34.6 MB | 42.3 / 42.4 → 13.5 / 13.9 MB |
| 读：Native 占用峰值 | 四轮均 6 槽 | 6 / 5 → 8 / 8 槽 |
| 读：新版借用平均持有 | 16.82 / 16.11 ms | 19.06 / 15.71 ms |
| 写：SDK Prepare 拷贝 | 68 / 68 → 60 / 76 MiB | 136 / 136 → 116 / 132 MiB |
| 写：三 OSD 的 `pg_copy` 合计 | 四轮均 468 MiB | 180 / 180 → 216 / 192 MiB |

新版四轮皆有 255.875 MiB 进入 `lease_eligible`；按这个分母，借用覆盖率
8 槽约 42–44%，16 槽约 92%。旧版没有同口径 eligible 指标；按整个文件
大小，旧版借用覆盖率为 12.5%。Split 字节一样但借用量不一样，说明提升
发生在客户端所有权移交，而不是让更多请求走 Split。FUSE 桶是该阶段全部
操作的直方图，不是单独的块读取或 POSIX 调用延迟。16 槽本次两轮墙钟吞吐
低于旧版两轮，但未出现读分配拒绝，FUSE 延迟桶也相同；同配置前一组对照
有一轮更快、一轮更慢。现有计数不能把墙钟差异归因于 Split、槽位拒绝或
某段调度，不能把拷贝减少写成稳定吞吐收益。四轮写均记录 256 MiB Ingress
和 12 MiB Page Copy，三副本 `pg_copy` 是服务端另一阶段，不与 SDK 租约
计数互换。16 槽本次 SDK Prepare 拷贝下降，但 OSD `pg_copy` 增加。

Pending 对照的四份进程内样本均记录 8 MiB Native Write Lease、零 Packing
缓冲回退和零 Native Prepare 拷贝，说明观测到的轻微变慢没有伴随整包二次
拷贝或 Packing 缓冲回退；样本未把 CPU 或耗时分解到 TiKV、打包和提交阶段，
尚不能得出其他归因。

### 固定提交复验

上述准入策略对照的实验二进制含当时的工作树补丁，不能作为严格的提交
级对比。额外从 Git 归档构建干净的 JuiceFS `1feb75d1` 与 `25de0a8c`，
使用同一个 Omni SDK `5cd2c8f6`、Native 动态库及 OSD，重复 256 MiB
Soft-RoCE + SPDK `io_uring` FUSE ABBA。四轮均 Fsync、重挂载并逐字节
对照。`juicefs-rdma.oT6mPg` 与 `juicefs-rdma.uQPtrG` 分别保存 8 槽
和 16 槽的提交、原始快照和 `summary.tsv`。

| 指标 | 8 槽：旧 → 新 | 16 槽：旧 → 新 |
| --- | --- | --- |
| 读：线上 Split 负载 | 四轮均 255.875 MiB | 四轮均 255.875 MiB |
| 读：JuiceFS 借用数据 | 32 / 32 → 111.875 / 111.875 MiB | 36 / 32 → 219.875 / 223.875 MiB |
| 读：`ReadAt` 拷贝 | 223.875 / 223.875 → 144 / 144 MiB | 219.875 / 223.875 → 36 / 32 MiB |
| 读：墙钟吞吐 | 567.0 / 655.7 → 672.0 / 590.7 MiB/s | 860.6 / 854.9 → 655.5 / 800.4 MiB/s |
| 读：FUSE 操作 P50 桶上界 | 四轮均 0.032 ms | 0.032 / 0.032 → 0.032 / 0.018 ms |
| 读：FUSE 操作 P99 桶上界 | 0.612 / 0.340 → 0.612 / 0.340 ms | 四轮均 0.340 ms |
| 读：JuiceFS 进程 CPU | 0.42 / 0.28 → 0.31 / 0.30 s | 0.27 / 0.26 → 0.24 / 0.24 s |
| 读：Go 累计分配 | 46.6 / 42.3 → 33.9 / 34.8 MB | 46.4 / 42.0 → 18.6 / 17.6 MB |
| 读：Native 占用峰值 | 5 / 7 → 7 / 7 槽 | 5 / 6 → 8 / 9 槽 |
| 写：SDK Prepare 拷贝 | 72 / 72 → 64 / 76 MiB | 136 / 136 → 140 / 144 MiB |

新版以 255.875 MiB 借用准入字节为分母，借用覆盖约 44% / 86–88%；
旧版缺少同口径 eligible 指标，以文件大小计算约 12.5% / 12.5–14.1%。
实测读分配拒绝均为零。16 槽新版重复出现更低墙钟吞吐，但进程 CPU 与
累计分配下降、P99 未移出原桶。现有数据可以排除线上 Split 覆盖率下降，
不能排除发布时序、排队及 OS 调度，也不能据此推断物理 RDMA 性能。

固定提交的 8 槽 Pending ABBA（`juicefs-rdma.NxYQ2U`，独立 TiKV 8.5.0，
每轮 256 × 32 KiB）也均完整迁移并逐字节比对。耗时旧 2.910 / 2.716 s、
新 2.879 / 2.877 s，进程 CPU 旧 1.531 / 1.453 s、新 1.501 / 1.507 s；
新版没有稳定落在旧版范围之外。首次观察到 4 MiB Packing Lease 旧 0.369 /
0.309 s、新 0.365 / 0.364 s，观察到 8 MiB 旧 1.613 / 1.533 s、新 1.692 /
1.781 s；第二次租约里程碑后至进程退出反而更短。这些是轮询时点，不是分段
精确计时；里程碑区间同时包含构建、三副本写入与元数据发布。TiKV `kv_prewrite`
服务端累计时间由 0.912 / 0.821 s 到 0.990 / 1.006 s，调用数由 249 / 246
到 251 / 221。该指标包含并发处理，不能与客户端墙钟直接相加，也不足以
证明 TiKV 是变动原因。当前不据此调整 Packing、持久化或资源预留策略。

### 16 槽墙钟差异定位

原 `dd` 计时包含将读取结果写回 WSL 本地文件。使用同一对固定提交和
同一 256 MiB/Fsync/冷挂载输入，改为按每次 1 MiB POSIX 读记录读取、
内存逐字节比较和可选的本地写入耗时。`juicefs-rdma.EugBWt` 八轮都通过。

| 条件 | 旧版两轮 | 新版两轮 |
| --- | --- | --- |
| 写本地文件：总耗时 | 310.3 / 253.5 ms | 290.3 / 277.1 ms |
| 写本地文件：仅本地写入 | 96.0 / 45.7 ms | 50.2 / 55.3 ms |
| 不写本地文件：总耗时 | 231.5 / 221.5 ms | 221.9 / 260.4 ms |
| 不写本地文件：仅 `read` | 205.4 / 194.2 ms | 197.4 / 237.6 ms |
| 不写本地文件：1 MiB `read` P99 | 8.48 / 4.35 ms | 6.33 / 15.16 ms |

本地写入是原基准的噪声来源，但移除它后仍有一次慢样本。该轮最慢五个
POSIX 读取占累计读取时间 31%，SDK `data_rpc` 计数 69 次、累计 0.823 s，
旧版不落盘两轮均 65 次、累计 0.608 / 0.626 s。SDK 时间包含并发和等待，
不能当成墙钟；最佳与最慢样本的线上 Split 字节没有下降。诊断组
`juicefs-rdma.2ZtWPV` 进一步将 JuiceFS 与读基准分别固定到不同于 OSD 的
WSL CPU，使用不落盘比较：总耗时旧 256.8 / 231.8 ms、新 233.8 / 231.6 ms，
SDK `data_rpc` 累计旧 0.627 / 0.622 s、新 0.643 / 0.651 s。说明差异集中
于部分读请求的尾部等待，绑核组未复现此前单向退化；还不能单独归因于
宿主机调度、预读时序或 RDMA。绑核是诊断变量，不是部署要求或稳定提速证据。

最小容量单独验收（`juicefs-rdma.L0TJkf`）：固定功能版本以 2 槽在三副本
Soft-RoCE + SPDK `io_uring` 完成 FUSE 和 S3 Gateway 写入、冷读回与数据
校验。两路均确认 SDK 容量 2、JuiceFS 借用预算 0、借用字节 0，采集结束
时两个槽均空闲。此测试验证无共享槽时仍可推进，不与同容器另跑的 SDK
取消测试（它使用自己的容量）混作同一项证据。

### 指定基线：整栈顺序读写对照

以 Git 归档构建 OmniChunkStore `3baa535f` + JuiceFS `1feb75d1`（基线），
以及 OmniChunkStore `5cd2c8f6` + JuiceFS `25de0a8c`（新版）。两组分别编译
OSD、Native 动态库及静态链接进 JuiceFS 的 Go SDK；Monitor 和 CLI 的源码在
两个 Omni 提交之间未变，使用同一份控制面工具。在个人 WSL 使用同一 SPDK
24.5.1 依赖、Soft-RoCE 与 SPDK `io_uring`，每轮启动干净的三副本 Immutable
集群，禁用 JuiceFS 本地块缓存。每种容量按旧、新、新、旧各跑一次 256 MiB
顺序写与 Fsync，重新挂载后按 1 MiB POSIX 读逐字节比对，不把读结果写到本地盘。
八轮均通过；各轮确认了动态库来源和 SDK 报告的实际槽位。WSL 的
`.cache/lease-tools/exact-stack.uYFp50/abba.jclra4/` 保存 `runs.tsv`、
`summary.tsv` 和运行日志索引；每轮目录包含提交、二进制哈希、1 MiB 读延迟
记录和 Prometheus 原始样本。

| 指标 | 8 槽：旧 → 新 | 16 槽：旧 → 新 |
| --- | --- | --- |
| 读：线上 Split 负载 | 四轮均 255.875 MiB | 四轮均 255.875 MiB |
| 读：JuiceFS 借用数据 | 32 / 32 → 107.875 / 103.875 MiB | 32 / 32 → 223.875 / 223.875 MiB |
| 读：占整个文件的借用比例 | 12.5% / 12.5% → 42.1% / 40.6% | 12.5% / 12.5% → 87.5% / 87.5% |
| 读：SDK `ReadAt` 拷贝 | 223.875 / 223.875 → 148 / 152 MiB | 223.875 / 223.875 → 32 / 32 MiB |
| 读：墙钟吞吐 | 1082.1 / 1029.6 → 1080.0 / 1064.4 MiB/s | 999.9 / 1047.3 → 1104.4 / 1018.0 MiB/s |
| 读：POSIX 1 MiB P50 | 0.614 / 0.578 → 0.632 / 0.601 ms | 0.609 / 0.602 → 0.586 / 0.634 ms |
| 读：POSIX 1 MiB P99 | 9.761 / 14.193 → 9.821 / 10.443 ms | 7.187 / 9.799 → 9.937 / 8.648 ms |
| 读：JuiceFS 进程 CPU | 0.25 / 0.25 → 0.24 / 0.24 s | 0.27 / 0.25 → 0.23 / 0.23 s |
| 读：Go 累计分配 | 42.0 / 42.4 → 34.9 / 37.9 MB | 46.1 / 42.5 → 17.2 / 18.3 MB |
| 读：Native 峰值（每槽 4 MiB） | 6 / 7 → 6 / 6 槽 | 6 / 6 → 8 / 8 槽 |
| 读：新版 Native Page 平均持有 | 11.81 / 11.64 ms | 12.16 / 13.34 ms |
| 写：SDK Prepare 拷贝 | 72 / 72 → 68 / 68 MiB | 128 / 128 → 116 / 132 MiB |
| 写：含 Fsync 的墙钟吞吐 | 68.2 / 102.3 → 113.1 / 101.9 MiB/s | 145.9 / 148.1 → 142.6 / 161.2 MiB/s |
| 写：JuiceFS 进程 CPU | 1.22 / 0.92 → 0.96 / 0.92 s | 0.71 / 0.72 → 0.73 / 0.66 s |
| 写：Native 峰值 | 四轮均 7 槽 | 四轮均 15 槽 |
| 写：SDK 槽位分配拒绝 | 96 / 96 → 89 / 95 | 64 / 64 → 63 / 63 |

新版 255.875 MiB 进入 `lease_eligible`；旧版无同口径计数，因此表中覆盖率统一
用文件大小作分母。SDK 读槽位分配拒绝八轮均为零。写入口仍复制 256 MiB，
Page Copy 多数轮为 12 MiB；FUSE 内核与调用者缓冲不在这些拷贝计数中。
整栈对照未复现此前 16 槽新版两轮都更慢的现象，POSIX 尾部延迟仍随轮次
变化。结合上一节诊断，结果支持减少 SDK 读拷贝与 Go 分配，不足以证明稳定
提速或排除调度、预读和排队造成的尾延迟变化。写吞吐和 Prepare 拷贝也没有
显示稳定收益。数据不是实机 RDMA 或 NVMe 性能结果。

用同一对整栈二进制另跑混合负载：每轮 8 个冷读线程共读取 128 MiB，
4 个写线程共创建并 Fsync 128 个 32 KiB 文件，全部逐字节验证。8、16 槽
分别跑旧、新、新、旧，八轮通过。原始证据及 `mixed-summary.tsv` 在
`.cache/lease-tools/exact-stack.uYFp50/extra.RqD5TS/`。

| 混合负载指标 | 8 槽：旧 → 新 | 16 槽：旧 → 新 |
| --- | --- | --- |
| 读吞吐 | 955 / 737 → 1022 / 860 MiB/s | 899 / 1064 → 884 / 1074 MiB/s |
| 1 MiB 读 P99 | 66.4 / 126.8 → 73.6 / 80.3 ms | 67.4 / 73.0 → 63.9 / 60.2 ms |
| 32 KiB Fsync P99 | 63.1 / 65.8 → 51.0 / 52.6 ms | 55.4 / 42.6 → 69.4 / 59.3 ms |
| 借用数据 | 8 / 4 → 23.875 / 23.875 MiB | 4 / 4 → 55.75 / 47.625 MiB |
| Native 占用峰值 | 8 / 8 → 7 / 7 槽 | 16 / 16 → 15 / 15 槽 |
| 写槽位分配拒绝 | 102 / 100 → 0 / 0 | 65 / 55 → 0 / 0 |

新版每轮 128 次 `small_write`，且这段小写入负载的 Native 写租约字节为零；
写入仍全部 Fsync 成功。这说明小写避免占用整槽确实生效，不意味着大写入
也不会用满共享槽。混合读吞吐和 Fsync 尾延迟并未同时稳定改善；16 槽 Fsync
样本的 P99 高于旧版两轮，当前样本不足以证明可重复的全场景改善。

默认 8 槽的整栈 Bulk/Pending 对照使用同一组隔离的 TiKV 8.5.0 服务、每轮
独立元数据命名空间和新三副本数据盘。各按旧、新、新、旧执行，下载后逐文件
比较，八轮均通过。原始证据见 `.cache/lease-tools/exact-stack.uYFp50/extra.ZOJy3g/runs.tsv`。

| Packing 指标 | 旧 → 新 |
| --- | --- |
| Bulk，2048 × 32 KiB：吞吐 | 3.86 / 3.75 → 3.32 / 3.78 MiB/s |
| Bulk：进程 CPU | 5.256 / 5.351 → 5.749 / 5.452 s |
| Bulk：Native 借用 | 每轮 64 MiB，峰值 2 槽，无打包缓冲回退 |
| Pending，256 × 32 KiB：迁移耗时 | 2.794 / 2.729 → 2.671 / 2.748 s |
| Pending：进程 CPU | 1.441 / 1.451 → 1.454 / 1.465 s |
| Pending：Native 借用和迁移 | 每轮 8 MiB、迁移 256、stale/failed 为零，未观测到打包缓冲回退或 SDK Prepare 拷贝 |

Bulk 较慢的新版轮次仍使用 Native 构建、无 SDK Prepare 拷贝，成功的 SDK
数据 RPC 数量四轮均为 51；累计 RPC 时间旧 1.508 / 1.636 s、新 1.711 /
1.621 s。该累计时间含并发重叠，与 2.2–2.7 s 的墙钟差异不能直接相减；
现有采样不支持把差异归因为 Native 槽、二次准备拷贝或特定 TiKV 阶段。
这组小样本验证打包仍保留 Native 路径，不证明 Bulk 或 Pending 吞吐提升。

### 16 槽小写尾延迟复核

对同一对整栈二进制增加两组 16 槽对照：一组保留 8 个冷读线程及 4 个小写
线程，另一组只保留 4 个小写线程。两组均将 JuiceFS 与负载固定到不同于 OSD
的 vCPU，仍逐轮 Fsync 128 个 32 KiB 文件、逐字节验证。旧、新、新、旧各
执行一轮。每轮 SDK 记录 384 次成功的数据写 RPC、三 OSD 合计 384 次后端
写 I/O；原始 POSIX 延迟和 Prometheus 快照见
`.cache/lease-tools/exact-stack.uYFp50/extra.4y3kDx/`。

| 指标 | 混合：旧 → 新 | 仅小写：旧 → 新 |
| --- | --- | --- |
| Fsync P50 | 25.9 / 25.8 → 25.1 / 24.0 ms | 29.0 / 31.5 → 32.7 / 23.2 ms |
| Fsync P99 | 56.9 / 57.2 → 54.9 / 43.5 ms | 82.2 / 60.5 → 60.8 / 47.7 ms |
| SDK 数据写 RPC 均值 | 22.44 / 21.26 → 21.29 / 20.72 ms | 22.07 / 26.76 → 26.64 / 20.59 ms |
| 三 OSD Durable Flush 均值 | 9.83 / 9.34 → 9.18 / 9.00 ms | 9.52 / 11.75 → 11.74 / 8.73 ms |
| JuiceFS 进程 CPU | 0.42 / 0.42 → 0.39 / 0.39 s | 0.30 / 0.28 → 0.29 / 0.25 s |
| 写槽位分配拒绝 | 66 / 66 → 0 / 0 | 63 / 68 → 0 / 0 |

受控复测未复现原混合场景的 Fsync P99 退化。仅小写时，两版都出现单轮
较长的 Durable Flush 和 SDK RPC 等待；新版没有槽位拒绝仍有较慢的单轮，
因此不能把小写长尾简单归因于槽位不足。各阶段指标是累计样本均值，不是
同一请求的因果时间线。绑定 vCPU 只用于诊断，不能据此断言是调度导致原
差异，也不作为上线配置或提速承诺。

默认 8 槽另逐项验证重复小写、2 MiB 大写后追加、偏移覆盖和稀疏写。
`juicefs-rdma.8XzYrG`（旧）与 `juicefs-rdma.gGdTMY`（新）均 Fsync、重新
挂载后逐字节一致，含稀疏区的零字节。首段 32 KiB 的连续 8 次写在旧版
Fsync 前占用 1 个 Native 槽，新版占用 0 个；新版在提交时记录 256 KiB
Native Prepare 拷贝。这是避免小写长期占槽的代价，并不意味着小写永不使用
短期准备缓冲。两版 2 MiB 大写在 Fsync 前均占用 1 个槽；新版两次 2 MiB
大写共记录 4 MiB 直接写租约，最终已用槽为 0。

相对 `1feb75d1`，JuiceFS `pkg/` 生产代码新增 229 行、删除 26 行，其中
`pkg/omnistore/storage` 占 138 / 19；其余线上接入点仅在 Chunk 和 VFS
（91 / 7），未改 Meta、Sync 或 FUSE。`25de0a8c` 的测试另增 177 行、删 8 行，
后续只扩展取消恢复与 Page 回收回归，不改变性能对照所测的生产代码。

### 资源生命周期验收索引

| 边界 | 验证及证据（WSL `.cache/lease-tools/`） |
| --- | --- |
| 借用并发、预算耗尽及归还、重复释放 | Storage 用并发借用和重复释放测试验证预算与实际槽数对应；`borrow-read-final-race.log` 为带竞态检测的 20 次复跑。 |
| 取消与两层归还 | Storage 的回归在 SDK 请求未完成时占用唯一预算，取消后无 Page 移交且下一次可借用。`juicefs-rdma.VfMTQO/run.log` 则在真实 Soft-RoCE 对端暂停时验证取消后的 Native 写租约不会提前回收；二者不是同一层的测试。 |
| READY、空闲预读及活引用 | `final-page-ownership-race.log` 为 Storage、Chunk、VFS 目标测试各 20 轮：覆盖半页/整页消费、空闲预读、区间失效、截断与文件关闭；子页保持字节可读，最后一个引用释放时才回收。 |
| Client Close 与 Native 池耗尽 | `TestNativeWriteOnceCluster` 的 `checkImmutableReadLeases` 和 `checkPageLeaseReservations` 结合 `juicefs-rdma.VfMTQO/run.log`：耗尽共享槽后短读与写入仍推进；关闭 Client 后已移交的数据和现有只读租约仍正确，持有者随后释放。 |
| 普通写和 Packing 竞争 | `juicefs-rdma.ouecXa/run.log` 在同一个 Store 持有普通共享槽构建器时，Packing 仍可借用写预留并完成持久化。 |
| 故障、后台路径及非 Omni 回归 | 上文的三副本故障重启、真实 Compaction、FUSE/S3、Bulk/Pending、Shared Slice 和 SQLite + file 后端均有独立运行证据。没有物理掉电测试，也没有据此宣称覆盖任意调度或长时间的生产负载。 |

功能版本为 OmniChunkStore `5cd2c8f6` 与 JuiceFS `25de0a8c`；JuiceFS
`82ddb881` 相比功能版本只更新文档。此处的固定提交对照、CI 和后续竞态检测
证据分别列出，不将额外复测当作远端 CI 已执行的步骤。建议后续只针对已有
指标和实际负载做 Profiling：当前明确减少的是大块读从 Native 到 ReadAt 的
拷贝和小写长期占槽，并非 FUSE 内核、TCP、TiKV 或全部业务场景的端到端零拷贝。
