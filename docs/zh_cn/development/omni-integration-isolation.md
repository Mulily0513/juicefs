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
