# Omni 物理块映射：现状审查与实施顺序

本文记录联合重构的设计、启用方式和验收结果。早期审查基线为 JuiceFS `893c8803`
和 OmniChunkStore `623813a1`。当时 JuiceFS 通过 `go.mod` 的相邻目录 `replace`
使用 OmniSDK，尚未使用数值 Chunk ID；当前实现见后文布局 v3/v4。

## 重构前数据路径

| 路径 | 当前约束 |
| --- | --- |
| FUSE 写入、flush、fsync 和关闭 | VFS 的 `sliceWriter.flushData` 等待 `ChunkWriter.Finish`，然后 `commitThread` 才调用 `Meta.Write` 发布逻辑 Slice。新的物理块数组必须在这个边界完成持久化。 |
| Gateway PUT / GET | PUT 写临时文件，检查 `Close`，再 `Rename` 到目标；GET 打开文件并通过文件系统读取范围。无需为 Gateway 另造存储提交协议。 |
| 普通上传及重试 | `cached_store.go` 的 `wSlice.upload` 按 Slice ID、块下标和长度生成 Key；上传和暂存重放反复使用同一 Key。`pkg/object/omnistore.go` 把带前缀的 Key 直接作为旧 SDK 的 Chunk ID。 |
| Read、缓存与预读 | `dataReader.readSlice` 把 `Slice.Off` 加入读取位置，`rSlice.ReadAt` 按块生成 Key；缓存命中、并发下载合并、范围 GET、prefetch 和 `FillCache` 都依赖这个地址。 |
| 覆盖、追加、截断和稀疏区 | Redis 和 KV 使用 `marshalSlice` 序列化定长逻辑记录；不同逻辑段可以引用同一个物理 Slice。Hole 使用 Slice ID 0，不产生数据访问。 |
| CopyFileRange 及共享引用 | Redis 和 KV 复制 Slice ID、Size 和 Off，并在跨 64 MiB 边界时拆分逻辑记录和调整 Off；不能把拆分后的首块当作物理块 0。 |
| Compaction | `baseMeta.compactChunk` 通过消息调用 `vfs.Compact`，等待新 Slice 的 `Finish`，再由 Redis / KV 的 `doCompactChunk` 检查原逻辑记录并提交替换。 |
| 删除、后台回收和手动 GC | `baseMeta.deleteSlice_` 先通知存储删除，再调用 `doDeleteSlice` 清掉引用记录；`cachedStore.Remove` 从 Slice ID 和长度推导所有 Key。`cmd/gc.go` 的孤儿扫描还枚举对象存储。 |
| Writeback 与崩溃重放 | 暂存器通过 Key 识别待上传文件，允许远端上传滞后；不能将该行为原样应用于要求先得到 3/3 ACK 才发布映射的 Omni 布局。 |

## 目标存储边界

保留定长逻辑 Slice：`Inode → 64 MiB 逻辑区 → Slice(ID, Size, Off, Len)`。
按物理 Slice ID 在同一元数据文件系统内保存一份紧凑 BlockMap，最多
16 个 `uint64`（128 B，不含 Key 和存储开销）。内联到每条逻辑 Slice
会把地址数组复制到分裂和共享引用上，并影响 Redis 列表与 KV 切片的定长编码；
独立记录保持现有引用语义，但必须批量查询缺失的 Slice ID，缓存已提交的不可变
映射，不能为每个 4 MiB 块多做一次 TiKV 请求。物理块下标为
`(Slice.Off + 逻辑段内偏移) / BlockSize`，读取区间随后转成物理块内偏移。
读不到已发布 Slice 的映射应报错，不当作 Hole。

初始格式应显式标记 Omni 布局并固定实际 Pool/存储身份，不允许重新解释旧卷。
Redis 和 TiKV 首先实现相同的发布与回收语义；其他元数据组合未实现时明确拒绝。
在没有映射感知的暂存重放协议之前，应拒绝 Omni writeback。压缩、加密、
多 tier 切换以及 dump/load 必须逐项核对，不能默认沿用旧后端的对象命名行为。

## 事务、缓存与回收顺序

1. 使用 SDK 原生 PUT 上传每块：仅记录 3/3 持久化后返回的 ID，绝不从逻辑 Key 推导 ID。
2. Redis 在与修改文件记录同一原子事务写 BlockMap；TiKV 与文件记录一起提交。
   Compaction 也使用同样的原子发布边界。遇到提交状态不明时，先读取权威元数据；
   若不能证明该 Slice 永远不会被发布，禁止清理已上传数据。
3. 读取按 Slice 批量解析映射。现有 page cache 和分块 prefetch 可以保留，
   但物理缓存须按文件系统、Pool、布局和 Chunk ID 隔离。无压缩和加密的缓存未命中
   直接发范围请求，不把 4 KiB 用户读强制扩大到 4 MiB。
4. 正常回收由已有 Slice 引用生命周期触发。先保留 BlockMap 并幂等调用 SDK 删除各 ID；
   全部持久化确认后才清理回收状态和映射。崩溃后可借映射重试，不从 Slice ID 推导地址。
   尚不能证明不可达的进程崩溃孤儿只计量并留待后续 GC，不靠超时删除。

## 落地顺序

普通写入与 Compaction 的元数据事务已具备可选 BlockMap 路径：数组按大端
`uint64` 编码，Redis 和事务 KV 将它与逻辑 Slice 一起提交。Compaction 先验证原
Slice 记录仍匹配，再写入新映射；旧映射不随逻辑替换删除。已存在的映射拒绝重新发布。
Compaction 结果未知时，只有从权威元数据读到本次新 Slice 对应的完整映射才可确认，
缺失映射不能证明提交未发生，也不能据此回收上传数据。
批量读按物理 Slice ID 去重，Redis 使用 `MGET`，事务 KV 使用批量点查；跳过 Hole，
不会把缺失或不合法的映射当作零填充。VFS 在块持久化后才发布映射，读取只批量
查询当前范围涉及的 Slice，Compaction 和普通读取共用范围读取逻辑。Compaction
保留源 Slice 的 `Off`，在全部新块写入成功后原子提交替换和新映射；失败或无法确认
提交时保留新块，不从逻辑 Slice ID 猜测待删对象。

回收复用现有负引用回收队列：先从同一元数据快照读取负引用和 BlockMap，
然后调用物理删除回调；回调成功后比较原映射并原子删除映射和负引用。失败时保留
两者，后续可用同一组 Chunk ID 幂等重试。Redis 的原生 Compaction 还在同一事务
写回未修改的源 inode 值，使监视该 inode 的复制和克隆事务不能提交过时的引用。
Mount 与 Gateway 使用同一个原生 SDK 存储入口和原生 Compaction、删除回调。
`format --storage omnistore` 为新卷写入布局版本 2，默认先通过 SDK 执行独立探测块的
写、读和删除；旧 Omni 卷不能挂载，其他存储继续用原有格式。新卷要求 Monitor 已有
高水位分配状态，不能用普通文件地址推导物理 ID，也不会用旧 API 回退。回调测试
不等价于真实三副本删除或断电恢复。

物理布局校验只接受 Redis 或 TiKV，以及带显式 `pool-id` 和 `mon` 的
`omnistore://` 端点。端点不接受字符串 Key 前缀。现有卷的版本、UUID、存储端点
和块寻址参数不可原地更改，`--force` 也不能混用新旧布局。物理布局不接受压缩、
加密、对象存储分层或 changelog。标准 JSON 和二进制元数据备份暂不支持 BlockMap，
不能用这两种路径导出或恢复新布局。

`juicefs gc` 默认只报告元数据掌握的回收候选；显式指定 `--delete` 才处理符合
保留期的垃圾桶和待回收 Slice。该命令不扫描 Omni Pool，也不根据对象年龄推定
孤儿。原生卷不注册旧的字符串 ObjectStorage 适配器。全块读取可使用按卷 UUID、
Pool 和布局版本隔离的块缓存；部分块未命中时发出原生范围请求，VFS 仍负责页级
缓存和预读。显式缓存预热、检查、驱逐按逻辑文件范围定位 Slice，再按逻辑 Chunk
批量取 BlockMap，操作对应的物理块缓存（共享 Slice 不生成另一套缓存地址）。
物理 BlockMap 只在单次批量查询内去重，不跨请求缓存。

SDK 指标由 JuiceFS 自己的 `--metrics` 端点暴露，`juicefs_omnistore_sdk_request_size_bytes`
记录实际提交给 SDK 的读长度和写入字节数，不包含副本重试、OSD 校验读取放大或
物理设备 I/O；这些量不能用同一组指标代替。

## 布局 v3：聚合发布事务

布局 v3 使用 TiKV 和 4 MiB 物理块，保留 v2 的 Slice、BlockMap 和引用计数编码。
新建 TiKV + Omni 卷时可显式指定 `format --omni-packing`；默认仍使用 v2，现有卷
不会原地转换。选择格式不启动聚合任务。

## 布局 v4：TiKV Pending

通过 `format --omni-packing --omni-pending-max-bytes 64M` 显式创建，仍要求
TiKV、4 MiB 物理块以及 Immutable Omni Pool。必须为 TiKV 启用同步 Raft 日志并
采用符合部署要求的副本数；对普通 v2/v3 卷不启用，已有卷不能原地转换。

VFS 对单个连续的初始小文件写入（至多 64 KiB）可暂存 Payload。TiKV 同一事务提交
容量计数、Pending 索引、数据、Slice 与 inode；提交前 `fsync` 或 Gateway PUT
不返回成功。容量满、有空洞、文件已有内容或不满足其它条件时，沿用普通 Omni 写入。
提交结果不明时只做权威状态确认，不以普通写入覆盖未知结果。普通读和 Compaction
按同一套 Slice 偏移规则从 TiKV 或 Omni 读取。

后台批次先完成 Omni 3/3 ACK，再逐文件比较原 Slice ID 和文件映射，成功后切换到
Shared Slice。旧逻辑引用（例如迁移前的 Clone 或缓存映射）通过受引用计数保护的
转发记录读取同一份共享数据。原始 Pending Payload 及容量占用在切换事务中释放；
旧引用的转发记录遵循延迟回收，不直接删除共享的物理 Chunk。

`XPN + SliceID` 索引保存 inode 与有效长度，`XPB` 是卷级 Pending Payload 字节数；
`OmniBlocks + SliceID` 在 v4 中可保存带类型标记的 Pending 内容或已迁移区间。
文件修改导致该索引不再对应完整文件时，不覆盖当前映射；尚有引用的旧数据保留到普通回收。
容量按卷共享，Gateway 的内部文件也可能占用预算。

```bash
juicefs format --storage omnistore --bucket "$OMNI_ENDPOINT" --omni-packing --omni-pending-max-bytes 64M "$TIKV_META" myfs
juicefs pack-pending "$TIKV_META"
```

`pack-pending` 由单个维护执行者按需或定期运行；它有界扫描、排空末尾不足一窗的文件，
退出后不常驻。Mount 和 Gateway 不等待这个命令即可提交与读取 Pending 数据。

- `XPU + SliceID` 记录上传所属会话、Slice 大小、已采用的物理 ID 和发布关闭状态。
- `XPA + SliceID + ChunkID` 在发送每次原生 PUT 前登记该次尝试的放置；三副本确认后，
  采用事务写入 BlockMap、用隐含的第一条 Slice 引用作 Pin，并删除已采用 ID 的尝试记录。
- `XPP + SliceID + Parent + Name` 是逻辑文件的发布回执。同一事务创建 inode、dentry、
  写入 `Off/Len` 引用、增加引用计数并记录回执，不覆盖同名文件。提交结果未知时，
  只有权威回执与本次写入匹配，才能确认发布成功。
- 关闭发布权与释放 Pin 同事务提交。会话过期只允许执行关闭事务，不直接触发物理删除。
  仅当调用方能证明未采用 ID 的归属时，才允许按记录的放置幂等删除；删除失败保留尝试记录。
  已采用 ID 走现有 Slice GC，最后一个引用消失前不回收。

`juicefs gc --delete` 扫描过期上传、关闭发布并释放 Pin。对于尚不能证明归属的未采用 ID，
GC 保留尝试记录和数据并告警，不会仅因超时或会话过期删除它们。当前尚未实现这类尝试的
安全自动回收。

`chunk.PackedChunkWriter` 对两种模式使用同一个物理写入流程：建立上传记录、逐次
登记、等待 Omni 三副本持久化确认、采用 Chunk 并建立 Slice Pin。写入器归还引擎
缓冲，把布局副本和受 Pin 保护的 Slice 交给调用方；调用方完成业务提交后关闭上传。
写入或采用失败时关闭发布权，但不自动删除未采用的物理 ID。

### 有界 FFD 引擎

`pkg/omnistore/packing.NewEngine` 接收仅包含 ID、大小和延迟打开函数的任务。`Submit` 成功
表示已接收任务，而非已持久化。默认每窗口最多 16,384 个文件和 4 GiB 描述数据；
同一窗口不接受重复 ID。最多同时持有两个窗口，只复用一个 Payload 和布局缓冲。
描述符上限用每文件 512 字节预留额度折算，覆盖两个窗口及 FFD 工作区；默认额度
64 MiB，仅约束引擎工作集，不包括调用方对象、Go 运行时及 SDK 内存。

调用方应持续消费 `Results`，并在用完后调用 `PackedChunk.Release`。`Flush` 封窗并
等待此前窗口的结果交付，不等待物理写入。`Close` 停止接收、交付剩余结果并等待
最后一个缓冲归还，须与结果消费并行。取消引擎 Context 后仍须 Close 和排空结果；
源读取函数应支持取消。无法正确读取的文件所在块不发布布局，该块内每个任务均
收到错误，不影响其他块。引擎没有定时刷新。

### Bulk Packing 接入 Sync

```bash
juicefs format --storage omnistore --bucket "$OMNI_ENDPOINT" --omni-packing "$TIKV_META" myfs
TIKV_META="$TIKV_META" juicefs sync --pack-small-files --ignore-existing /source/ jfs://TIKV_META/dataset/
```

仅 Linux 本地源、TiKV Omni v3/v4 目标。枚举、比较、过滤仍走 Sync 原有流程；实际复制的
普通文件且 `0 < Size < 4 MiB` 才进入 FFD。空文件和大文件沿用原有数据写入路径，
最终也使用无替换重命名。前台 worker 只提交描述符；关闭任务队列后排空引擎，物理
3/3 ACK 和单文件元数据原子发布都完成后才记录成功。目标并发创建视为跳过，不覆盖。
`--enable-checkpoint` 可用，聚合与普通模式的 checkpoint 分开存放。

打开源文件与关闭前均验证设备号、inode、大小、mtime/ctime。恢复 checkpoint 时按
记录重新核对大小及 mtime，并从重新打开的源记录身份；不提供跨进程源快照。
不支持覆盖、删除、分布式 worker、权限保留、加密、限速和额外校验选项。

## 验证进度

### WSL：TiKV 与三副本 Omni 聚合

2026-12-24 使用 TiKV 8.5.0（`raftstore.sync-log=true`）、TCP + SPDK `io_uring`
和独立三副本 Immutable Pool。JuiceFS 用当前工作区和相邻 SDK 构建；Monitor、OSD
复用已构建的兼容测试二进制，不代表最新 OSD 源码或物理 RDMA/NVMe 已验收。

- 普通和聚合 `juicefs sync`：混合大小、跨目录、独立反向同步逐字节一致，重复运行不覆盖。
- 普通 FUSE 和 S3 Gateway：真实挂载与重挂载、真实 S3 响应、重启读回和范围读取通过。
- 透明 FUSE：文件关闭前独立客户端确认 `fsync` 已提交 TiKV；两个 4 KiB 文件迁移为一个
  8 KiB Chunk。验证容量满回退、追加、截断、覆盖、删除、容量复用和重挂载。
- 透明 Gateway：两个 4 KiB 对象先暂存在 TiKV，重启后成功读取，随后进入同一物理 Chunk；
  核对 HEAD、完整 GET、Range GET、覆盖和删除。该 Chunk 还包含 Gateway 内部文件。
- 真 TiKV 事务测试覆盖丢失成功回复、陈旧映射拒绝、跨客户端读取和最后一个引用释放；
  对未采用 ID 不做自动删除。测试不能代替断电或多 TiKV 副本故障验收。

### MVP 实施与验收记录

```text
本地目录 → Sync 流式枚举与筛选 ─────────┐
                                      ├→ 有界 FFD → PackedChunkWriter → Omni 3/3
FUSE / S3 → 公共写入层 → TiKV Pending ─┘                                 │
                  ↑                                                      ↓
                  └─ pack-pending 分页读取       单文件发布或 CAS 切换 → Shared Slice
                                                                          ↓
                                                      现有引用计数、BlockMap 与 GC
```

| 模块 | 实现边界 |
| --- | --- |
| `pkg/omnistore/packing/engine.go` | `NewEngine(ctx, EngineConfig)`、`Submit(ctx, File)`、`Results() <-chan Result`、`Flush(ctx)`、`Close()`；每个 `PackedChunk` 用完后调用 `Release()`。 |
| `pkg/omnistore/bulk/`、`pkg/sync/omni_packing.go`、`pkg/object/file_packing_linux.go` | 解析原生 JFS 目标，分流合格任务，确认源文件身份，接入原有 Sync 完成统计和 checkpoint。 |
| `pkg/vfs/omni_{writer,reader,compact}.go`、`pkg/omnistore/pending/`、`cmd/omni_pack_pending.go` | 共享写入层暂存，读与 Compaction 解析实际存储，后台命令分页读取、聚合并迁移。 |
| `pkg/meta/omni_{tkv_packing,tkv,base}.go`、`cmd/omni_gc.go` | TiKV 事务、回执、Pin、共享引用和可重试的块回收。 |
| `pkg/omnistore/storage/packed_writer.go`、Omni `sdk/go/{native.go,internal/immutable/write_once.go}` | 两种模式共用物理写入，逐次登记新 Chunk ID，仅采用已获 3/3 持久化确认的 ID。 |

FUSE 调用链为 `Fsync → VFS.Fsync → fileWriter.Flush → commitThread → WritePendingSlice`；
不满足暂存条件时，原生 `Finish → WritePhysicalSlice` 先取得 3/3 ACK 再提交映射。
S3 单对象 PUT 先写临时文件，在 `Close` 成功后才重命名发布，重命名成功后才返回成功；
这两条前台路径都不等待 `pack-pending`。Shared Slice 的 `Size` 是整个 Slice 的有效
长度，`Off/Len` 定位文件区间，BlockMap 只记录一个 Chunk ID，不另计物理引用。

额外的真实链路验证（路径相对于 WSL 的 `OmniStore/`）：

- `.cache/jfs-shared-accept.i4JA9Bgq/shared.log`：FUSE Clone 和 `copy_file_range`
  共享原 Chunk；校验跨 32 KiB CRC 边界、EOF 和相邻区间隔离。Compaction 后验证内容
  和新映射；删除部分引用时原 Chunk 仍存活，最后一条引用消失后 SDK Stat 确认回收。
- `.cache/jfs-crash-accept.xSgOfOM7/crash.log`：用真实 `SIGKILL` 中断已采用物理
  Chunk 但尚未发布、以及已发布部分文件的上传。会话过期后，GC 分别回收无引用块、
  保留已发布文件的同一 Chunk；用独立 Sync 逐字节读取该文件。
- `.cache/jfs-gc-retry.FWR5nkiM/run.log`：关闭一台隔离测试 OSD 后，`gc --delete`
  因物理删除无法完成而报错；直接读取 TiKV 验证负引用和原 `OmniBlocks` 都保留。
  启动同一 OSD 后重试，SDK Stat 确认物理块已删除，两条 TiKV 记录也已清除。
- `.cache/jfs-dense-accept.AFSnDAlx/run.log`：FUSE `fsync` 后、迁移前 `SIGKILL` 挂载
  进程。另一客户端 Sync 逐字节读回，`pack-pending` 迁移后再次从独立目标逐字节比较。
  活跃 Pending 索引表示的有效字节由 4,096 降到 0；这不是 TiKV 磁盘空间统计。

同一 WSL 测试集群上使用 `sync --threads=2 --ignore-existing` 对两套独立卷跑单次对照，
只在聚合组追加 `--pack-small-files`。1,024 个文件横跨 16 个目录，总计 23,655,424
字节；两组均从独立目录反向 Sync 并以 `diff -r` 校验。逐文件查元数据并按 Chunk ID 去重：

| 模式 | 物理 Chunk 数 | 有效数据／4 MiB 容量总和 | 本次导入耗时 |
| --- | ---: | ---: | ---: |
| 普通 Sync | 1,024 | 0.55% | 35.76 s |
| Bulk Packing | 6 | 94.00% | 10.97 s |

计数和填充率不等于 SPDK 分配空间，也不含三副本倍数。将同一批文件大小单独重放给引擎，
关闭 Go GC 后测得增量堆高水位 5,132,968 字节（含回放读回调和未回收临时分配，不含
SDK、TiKV 及完整 Sync 进程开销）。上述是功能验收对照，不是硬件性能基线。


以下是隔离重构前的历史记录与命令（路径对应当时的源码）。当前模块及复跑结果见 [OmniStore 集成代码隔离](omni-integration-isolation.md)。

单测复跑基于 JuiceFS `d410c07f` 和 OmniChunkStore `8b3c25b5` 的当前工作区，
FUSE、Gateway、Sync 和故障实验的 JuiceFS 二进制 SHA-256 一致。相关结果与原始日志
在 `.cache/jfs-packing-units.q0tNyrac/`；在 WSL 设置相邻 SDK 的原生库路径后执行：

```bash
go test -p 2 -count=1 ./pkg/meta ./pkg/chunk ./pkg/packing ./pkg/object ./pkg/sync ./pkg/vfs ./cmd \
  -run 'Test.*(Packing|Packed|Physical|SourceSnapshot|OmniPending|Engine)'
go test -p 2 -race -count=1 ./pkg/packing ./pkg/chunk -run 'Test.*(Engine|Packed)'
```

以上两条及 Omni `sdk/go` 下的 `go test -p 2 -count=1 -timeout 3m ./...` 均通过。
真实 TiKV 上另运行 `TestPendingSliceDurabilityAndReclaim` 和 `TestPackingJournalPinAndRecovery`；
实际集成命令及数据集见各验收目录的 `run.sh`。未测试物理掉电、多 TiKV 副本故障、物理
RDMA/NVMe 和 GitHub Actions；未采用且归属不可证明的 Chunk 仍按前述规则保留。

宽范围单测另用隔离 Redis 7 与 TiKV 8.5.0，并将 `TMPDIR` 设在与源码相同的文件系统。
`go test -p 2 -count=1 -timeout 5m ./pkg/meta/... ./pkg/chunk ./pkg/packing ./pkg/sync ./pkg/vfs`
中的 Chunk、Packing、Sync 全包通过；全量 Meta 未通过：缺少本地 MySQL，且总时限在
`TestBadgerClient` 运行期间到达。日志见 `.cache/jfs-core-retest.pN7qkh8D/test.log`。
VFS 与 Meta 同时使用同一 Redis 的组合运行失败；分别为基线与当前代码启动独立的空 Redis
后，`go test -p 2 -count=1 -timeout 60s ./pkg/vfs` 两边均全包通过。日志见
`.cache/jfs-vfs-baseline.58n3Kh31/{baseline,current}-suite.log`。

### 历史验证：QEMU Soft-RoCE 与模拟 NVMe

在隔离 QEMU 来宾中使用 Soft-RoCE、SPDK NVMe（模拟设备）及三副本 Immutable Pool，
从两个仓库的开发工作区构建二进制，验证 Redis 上两个独立的布局 v2 卷。Monitor
从全新 etcd 自动初始化高水位，不需要测试脚本手工写入。FUSE 验证了 9 MiB 文件
写入、`fsync`、重命名、重挂载后的逐字节比对及删除。S3 Gateway 验证了 PUT、
进程重启后 GET、跨 4 MiB 块边界的 Range GET 字节比对、List 和 Delete。两套验证
均使用原生块接口，没有 Mutable 或字符串 Key 回退。

同一套模拟硬件上的独立 GC 测试验证了：在关闭挂载客户端后台删除时，只读 GC
保留待回收块，显式删除完成物理回收；存活文件仍可逐字节读回，重复 GC 幂等。

以上不是默认 CI、TiKV 端到端、断电恢复或物理 RDMA/NVMe 性能结果。固定版本的
集成和基准测试、维护工具以及服务端和 SDK 的旧 Immutable 路径仍需继续收尾；
Mutable 需要的字符串 RPC 不受影响。
