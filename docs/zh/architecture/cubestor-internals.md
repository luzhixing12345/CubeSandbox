---
aside: false
---

# Cubestor 内部存储设计

本文深入介绍 Cubestor 自身的内部设计，重点拆解 `cubestord` 与 `cubestorcli` 的控制面/数据面职责边界、协议前端（NVMe / NBD）、存储后端（overlay / local 与共享插件）、v1 单卷磁盘格式、核心读写与刷盘一致性机制，以及本地空间回收与回退策略。

> CubeSandbox 与 Cubestor 的系统级集成流程见 [Cube + Cubestor 跨机存储架构](./cubestor-storage.md)
>
> 集群部署与参数配置见 [Cubestor 服务配置](../guide/cross-node-snapshot/cubestor.md)
>
> 共享后端自定义插件见 [Cubestor 共享后端插件](../guide/cross-node-snapshot/cubestor-plugins.md)

## 双进程设计：控制面与数据面解耦

Cubestor 明确把**卷的生命周期管理（控制面）**与**在线块读写（数据面）**拆分为两个独立程序：

| 进程 | 角色 | 核心职责 |
|---|---|---|
| **`cubestord`** | 数据面守护进程 | 监听本机回环 NVMe / NBD，导出**已经存在**的卷并承接在线块读写、刷盘与后台本地回收；**不创建卷、不删除卷、不执行发布** |
| **`cubestorcli`** | 控制面命令行 | 直接操作卷文件完成 `create`、`import`、`prepare`、`clone`、`sync`、`resize`、`check`、`delete`、`reclaim`、`attach`、`detach` 等生命周期操作 |

这样拆分有两个直接收益：

1. **避免半成品状态**：`cubestorcli` 在卷被导出服务之前就把卷头写完整；守护进程打开卷时发现文件不存在或布局校验不通过会直接拒绝，不会隐式补建，守护进程异常退出也不会留下半创建的卷。
2. **避免并发改头冲突**：热路径上 `cubestord` 只服务已打开的卷并持有本地卷排他锁，命令行控制操作无法与正在服务的在线会话同时篡改同一份卷头。

```text
沙箱 VMM / 本机块设备 (/dev/nvmeXnY 或 /dev/nbdN)
         │  回环 NVMe over TCP / NBD
         ▼
     cubestord（数据面：Frontend + Backend）
         ├── local-dir   （宿主机本地可写层）
         ├── shared 基线  （共享目录 / C ABI 插件 / gRPC）
         └── parent 父卷  （同目录只读跟随未改写块）

     cubestorcli（控制面）
         └── 直接操作本地层与共享层卷文件，经控制通道查询 stats
```

此外，**统计通道（`control-socket`）** 独立于数据面，只响应 `cubestorcli stats` 查询运行指标；如果不配置 `control-socket`，该通道不会开启。

::: info 待补配图：Cubestor 数据面与控制面整体内部结构
- **建议来源**：`cubestor.html` →「存储设计」→「总览：挂载 / 读写 / 上传」→「挂载为 /dev 接入」（或「cubestord 数据面读写」）
- **画面内容**：展示 `cubestord` 内部 Frontend（`nvme` / `nbd`）与 Backend（`overlay` / `local`）分层、控制面 `cubestorcli` 的 `prepare / attach / clone / sync` 入口，以及同名 `local` + `remote` 合成 `/dev/nvmeXnY` 逻辑块设备接入沙箱的关系。
- **补图方式**：截图保存至 `docs/assets/cubestor-internal-overview.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-internal-overview.png" alt="Cubestor 控制面与数据面结构" width="720"></p>`
:::

### 守护进程启动、多实例与退出约定

`cubestord` 按固定顺序初始化，保证外部观察到的服务始终处于就绪态：

1. 解析配置文件与命令行参数（命令行覆盖同名配置项）；
2. 非 `--multi-instance` 模式下独占 `/run/cubestor/cubestord.lock`，防止同机重复启动；
3. 打开后端目录，在 `overlay` 模式且回收级别 `> 0` 时启动后台回收线程；
4. 绑定前端回环监听地址（失败则退出），再按需绑定控制套接字（失败则关闭前端并退出）；
5. 将实际监听地址写入 `/run/cubestor/instances/<pid>`（监听端口为 `:0` 时记录内核分配的实际端口），`--daemon` 父进程等到此步成功才返回。

信号行为：
- 收到 `SIGTERM / SIGINT / SIGHUP`：停止接收新连接，将所有已打开的可写卷按崩溃一致顺序刷盘，写出指标快照，清理 pidfile 与控制套接字后优雅退出；
- 收到 `SIGUSR1`：不打断在线 I/O，立即将当前指标写入日志并刷新 `--stats-file`。

一个 `cubestord` 进程同时绑定**一种前端 + 一种后端**；如需在同一宿主机同时运行多套协议或目录，可通过 `--multi-instance` 启动独立实例。

## 协议前端（Frontend）与线程模型

`cubestord` 只监听本机回环地址，不直接向跨机网络暴露块协议；前端协议层完全不解析卷格式，只把内核块请求统一翻译为**按字节偏移的读、写、刷盘、`write_zeroes` 与区间查询**，同时承接 I/O 限流。

| 维度 | NVMe（NVMe over TCP，默认推荐） | NBD |
|---|---|---|
| 回环监听地址 | 默认 `127.0.0.1:4420` | 默认 `127.0.0.1:10809` |
| 内核驱动与设备路径 | `nvme-tcp`（经 `/dev/nvme-fabrics`），生成 `/dev/nvmeXnY` | `nbd`，生成 `/dev/nbdN` |
| 队列与并发 | 支持多 I/O 队列（如 `io-queues = 4`），高并发跨机恢复尾延迟更低 | 单连接 `EPOLLONESHOT` 串行处理，同连接写与刷盘不乱序 |
| 设备数量上限 | 动态创建，无静态设备槽位上限 | 受内核模块参数 `nbds_max` 静态限制 |
| 异常重连能力 | 支持 `cubestord` 重启后内核自动重连 | 断开后需重新挂接与清理残留绑定 |

**线程与批处理调度**：
- 未显式配置 `threads` 时，NVMe 与 NBD 默认启用 `clamp(在线 CPU 数 × 4, 16, 256)` 个工作线程，`conn-batch` 默认为 `8`（单次唤醒最多连续处理 8 个事件）。
- NBD 借助 `EPOLLONESHOT` 保证单条连接同一时刻仅由一个工作线程处理；若连接触发限流，暂不重新挂回 epoll，等待定时器唤醒，期间不阻塞其他连接。NVMe 使用相同的线程池与批量上限，单连接上的管理命令与数据命令在连接自有队列中顺序推进。

::: info 待补配图：Attach 挂接与逻辑卷导出过程
- **建议来源**：`cubestor.html` →「存储设计」→「Attach 挂载」（建议截取第 3 步「导出 /dev 设备」或第 4 步「接入沙箱并处理读写」）
- **画面内容**：同名 `local` 与 `remote` 校验头部和分段布局一致后由 `cubestord` 组合成连续虚拟块地址空间，经回环 NVMe/TCP 导出为 `/dev/nvmeXnY` 接入沙箱 MVM。
- **补图方式**：截图保存至 `docs/assets/cubestor-internal-attach.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-internal-attach.png" alt="Cubestor Attach 挂载过程" width="720"></p>`
:::

## 存储后端（Backend）与共享层插件

`cubestord` 支持两种存储后端模式：

| 后端模式 | 目录/存储组成 | 适用场景 |
|---|---|---|
| **`overlay`** | `local-dir`（本地可写层）+ 共享基线（`remote`） | 多节点集群共享模板与快照，支持跨机恢复 |
| **`local`** | 单目录单副本（无共享基线） | 单机部署，无需发布与跨机迁移 |

在 `overlay` 模式下，本地层始终是宿主机本地文件（XFS 等 POSIX 文件系统），而**共享基线层支持三种互斥接入方式**：

```text
cubestord / cubestorcli
          │  统一卷操作（格式解析 / 映射 / 发布 / 回收留在主程序）
   ┌──────┴──────┬──────────────┐
   ▼             ▼              ▼
shared-dir   shared-plugin   shared-grpc
内置 POSIX 目录   C ABI .so 插件    gRPC 远端进程
(默认 JuiceFS)   (进程内直连)       (独立进程隔离)
```

- **内置目录（`shared-dir`）**：默认接入挂载了 JuiceFS（`--writeback=false`）的本地目录，热路径直接 `pread` / `pwrite`。
- **C ABI `.so` 插件（`shared-plugin`）**：无跨进程开销；必选实现数据面符号（`cubestor_shared_plugin_v1`：`open/close`、`read_at/write_at`、`len`、`sync_data`、`commit_header`），可选实现控制面符号（`cubestor_shared_plugin_control_v1`：`create/remove`、`set_len`、`lock/unlock`、`punch_hole`、`sync_directory`）。
- **gRPC 转发（`shared-grpc`）**：将同一组底层字节与控制操作转发给独立存储适配进程。

无论共享层采用哪种接入方式，**卷格式解析、块映射、稀疏位图、`sync` 发布顺序和 `reclaim` 淘汰策略全部留在 Cubestor 主程序中**，避免不同后端各自维护元数据语义。

## 单卷磁盘格式（v1）

`overlay` 的本地层、`overlay` 的共享基线层以及 `local` 后端的单副本卷，全部共用同一套 **v1 分段磁盘格式**。

::: info 待补配图：Cubestor v1 单卷磁盘格式布局
- **建议来源**：`cubestor.html` →「存储设计」→「磁盘格式」
- **画面内容**：从文件偏移 0 开始的完整结构——全局头（4 KiB）、本地头（4 KiB）、对齐填充，以及分段 0（依次为块映射 `u32`、分配位图、变更位图、对齐填充、数据块 1…N；扩容时在末尾追加分段 1、2…），附带各字段字节说明。
- **补图方式**：截图保存至 `docs/assets/cubestor-volume-format.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-volume-format.png" alt="Cubestor v1 磁盘格式" width="720"></p>`
:::

### 为什么采用分段（Chunk）与双对齐布局

早期整卷单张块映射表在卷容量扩大时既不适合一次性装入内存，扩容时还得搬移后端数据。v1 将卷切分为固定容量的若干分段（Chunk）：

- **按段按需装入**：每段自带块映射、分配位图、变更位图与数据区，访问到哪段才装入哪段元数据。
- **段内 31 位物理块号**：物理块号在每段内从 `1` 重新计数（`0x7fffffff` 保留），默认 4 KiB 块下单段容量可达约 8 TiB，普通卷只需 1 个分段。
- **扩容只追加不搬移**：扩容时只需在文件末尾以稀疏空洞追加新段，已有段的偏移与数据位置完全不变。
- **两套对齐**：元数据区域按 **4 KiB** 对齐；首段前缀与整段元数据/数据区按 **`max(64 KiB, block_size)`** 对齐，确保在 64 KiB 大页机器上也能映射为连续页。未写入的元数据与数据均为稀疏空洞，不占实际磁盘空间。

### 核心元数据区域详解

| 区域 | 大小 / 粒度 | 核心内容与语义 |
|---|---|---|
| **全局头** | 4 KiB（偏移 0） | 字节序标记 `0x01020304`、magic `CUBESTOR`、版本、块大小（512 B–1 MiB，默认 4 KiB）、虚拟大小、分段几何参数、全局标志（`FULL` / `JOURNAL`）、`last_sync_time`、`priority`（回收优先级）。`local` 与 `remote` 同时打开时逐项强校验几何一致 |
| **本地头** | 4 KiB（默认偏移 4096） | 记录本节点工作副本身份：`sync_state`（0 未发布 / 1 已发布）、本地标志（`FOLLOW` / `DELTA` / `FALLBACK`）、`name`/`uuid`、父卷 `base_name`/`base_uuid`、`alloc_loaded_pages` 与各时间戳。**共享基线文件保留该页位置但始终为空洞**，确保基线跨机共享不携带任何单节点身份 |
| **块映射（Block Map）** | 4 B / 虚拟块（`u32`） | `0` = 空缺（继续查父卷/基线）；`0xffffffff` = 显式零；最高位为 `1` = `FROM_SHARED` 本地缓存副本（读本地、发布时跳过）；普通块号 `1..chunk_blocks` = 本地新写数据块 |
| **分配位图（Alloc Bitmap）** | 1 bit / 物理块 | 标记本段已分配物理块。物理块号在段内**只增不减**、不回收复用，彻底避免并发读取或旧映射撞上被复用的块号；发布时合并进共享基线分配位图 |
| **变更位图（Delta Bitmap）** | 1 bit / 虚拟块 | 标记该虚拟块相对克隆基线是否改写。同时服务于两件事：`FOLLOW` 读路径判别（`0` 跟随父卷、`1` 读自己）与 `DELTA` 增量发布（仅上传 `1` 的脏块） |
| **CRC32C 校验表（可选）** | 4 B / 虚拟块 | 创建/导入卷开启 `--verify` 时置于段元数据尾部，配合 `verify-policy` 实现读写数据完整性校验 |
| **数据块区** | `chunk_blocks × block_size` | 存放实际用户数据，默认 4 KiB 块；未写区域保持空洞 |

## 数据面核心路径与锁模型

打开卷后，块映射并不会在启动时全表扫描，而是**按页按需装入内存**（默认 4 KiB 块时每页 1024 项，覆盖 4 MiB 虚拟地址空间）。

### 读路径与 `FOLLOW` 页缓存复用

读请求进入 `cubestord` 后，按以下优先级定位单个虚拟块的数据：

```text
虚拟块 P → 计算分段与段内下标 → 查 local 块映射
  ├── 显式零 (0xffffffff) ──→ 直接返回零页
  ├── 本地块 (含 FROM_SHARED)
  │     ├── 变更位=0 且允许 FOLLOW ──→ 优先读同机父卷（复用页缓存）；不可用则读本地
  │     └── 变更位=1 或关闭 FOLLOW ──→ 直接读 local 物理块
  └── 空缺 (0)
        ├── 父卷可用且未改写 ───────→ 读父卷（复用页缓存）
        └── 否则查 remote 共享基线
              ├── 基线有数据 ───────→ 读基线；若 I/O ≤ 256 KiB 且配额允许则 copy-up 到 local 并标 FROM_SHARED
              └── 基线无数据 ───────→ 返回零页
```

- **共享缓存（copy-up）**：从 `remote` 读取后，若单次读取不超过 `shared-cache-max-io`（默认 256 KiB）且本地配额充足，会异步释放读锁并在页锁保护下把数据块复制到 `local`，映射项置 `FROM_SHARED` 标记。后续读直接命中本地 XFS，而 `sync` 上传时会自动跳过这类纯缓存块。
- **`FOLLOW` 父卷复用**：子卷在本地头记录父卷 `name` 与 `base_uuid`，且打开时严格核对块大小、分段布局与容量；未改写块直接读取父卷物理块，使同节点由同一模板或快照派生的多个沙箱共享同一份内核页缓存。`cubestord` 约每 4096 次跟随读检查父卷是否仍存在，若父卷已被回收则自动卸载父卷引用、无缝回退到子卷本地副本与共享基线。

::: info 待补配图：数据面读路径（本地命中 / 穿透 remote / copy-up 回填）
- **建议来源**：`cubestor.html` →「存储设计」→「读路径」（建议截取第 2 步「命中本地块」或第 4 步「按策略缓存回填」）
- **画面内容**：沙箱读请求经 `/dev` 到 `cubestord`，按虚拟块 P 查 `local` 块映射表，本地命中直接读物理块，空缺时穿透 `remote` 读共享基线并按阈值 copy-up 回填 `local` 标 `FROM_SHARED`。
- **补图方式**：截图保存至 `docs/assets/cubestor-read-path.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-read-path.png" alt="Cubestor 读路径" width="720"></p>`
:::

::: info 待补配图：FOLLOW 复用父卷页缓存机制
- **建议来源**：`cubestor.html` →「存储设计」→「FOLLOW 复用」（建议截取第 3 步「直接复用父卷块」）
- **画面内容**：子卷核对父卷 `base_uuid` 后，检查变更位图 = 0 直接读取同机父卷数据块复用页缓存；一旦改写变更位变 1 则读自己，父卷不可用时自动回退。
- **补图方式**：截图保存至 `docs/assets/cubestor-follow-path.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-follow-path.png" alt="Cubestor FOLLOW 父卷复用" width="720"></p>`
:::

### 写路径与非对齐写

1. 按虚拟页取得卷内 **1024 把页锁**之一（不同虚拟页写入完全并行，互不等待）；
2. **对齐整块写**：若已有本地物理块则原地覆盖，否则从本段分配位图选取空闲物理块号。数据 `pwrite` 到 `local` 数据区在**卷信息锁之外**完成，避免大块写盘阻塞其他页并发读；写成功后才进入卷信息写锁更新块映射、分配位与变更位（置 `1`）。若覆盖的是 `FROM_SHARED` 缓存块，则清掉该标记、保留原块号，使其成为待发布脏块；
3. **非对齐写**：在卷信息写锁内先读出旧块（local / 父卷 / remote），合并新字节后整块写回并更新映射；
4. **失败回滚与不可变保护**：写入失败时回滚未提交的映射改动，变更位不提前置位；已标记 `sync_state=1`（已发布）的本地层拒绝设备写，继续写前必须先 `clone` 新层。
5. **`write_zeroes`**：将目标范围标记为显式零（带 `NO_HOLE` 时保留分配位，`FAST_ZERO` 要求偏移与长度对齐到块大小）。

::: info 待补配图：数据面写路径（分配物理块、直写 local、更新映射与变更位）
- **建议来源**：`cubestor.html` →「存储设计」→「写路径」（建议截取第 4 步「更新映射与变更位」）
- **画面内容**：写请求取页锁定位虚拟块 P，从分配位图分配/复用物理块后 `pwrite` 写入 `local` 数据区，最后更新块映射并置变更位图 = 1。
- **补图方式**：截图保存至 `docs/assets/cubestor-write-path.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-write-path.png" alt="Cubestor 写路径" width="720"></p>`
:::

### 锁顺序与刷盘崩溃一致性

每个已打开的卷在内存中维护：文件描述符与排他锁、按页装入的块映射、分配/变更位图、可选父卷引用、**1024 把页锁**以及**单卷刷盘闸门（Flush Gate）**。数据路径严格遵循单向加锁顺序，杜绝死锁：

```text
写 / 写零：   页锁 ──→ 卷信息写锁 ──→（需要时）父卷锁
读 / 区间查询：卷信息读锁 ──→ 父卷读锁          （读路径不拿页锁）
刷盘：        刷盘闸门提取 FlushPlan → 释放卷信息锁 → 写盘与 fdatasync（不持信息锁）
```

刷盘（`flush` / `FUA` / 关闭卷 / 守护进程退出）通过**刷盘闸门**将同卷并发刷盘合并为一轮，并严格执行三阶段持久化顺序：

```text
① 写完并同步数据块 ──→ ② 写入并同步分配位图 + 变更位图 ──→ ③ 最后写入并同步块映射与本地头
```

这一顺序保证了崩溃一致性：如果宿主机在刷盘中途掉电，重启打开卷时要么看到**旧映射**（看到崩溃前完整一致的数据），要么看到**新映射**（其指向的物理块数据与分配位均已提前落盘），绝不会出现块映射指针超前于数据或指向未占位物理块的情况。`check --fix` 即依托此不变量修复可推断的元数据不一致。

::: info 待补配图：脏页排出与崩溃一致刷盘顺序
- **建议来源**：`cubestor.html` →「存储设计」→「脏页 / 刷盘」（建议截取第 3 步「数据与位图先落盘」或第 4 步「最后同步块映射」）
- **画面内容**：块设备脏页先落入 `local` 数据区，提取刷盘计划后先 `fdatasync` 数据与分配位图/变更位图，最后提交块映射与本地头。
- **补图方式**：截图保存至 `docs/assets/cubestor-flush-order.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-flush-order.png" alt="Cubestor 崩溃一致刷盘顺序" width="720"></p>`
:::

## 控制面核心操作（`cubestorcli`）

`cubestorcli` 通过三类核心数据流操作完成本地层与共享基线之间的转换：

```text
共享基线 (remote)  ── prepare（仅复制全局头与前缀）──→ 本地层可读写（按需穿透读）
本地父卷 (local)   ── clone（CoW 视图 + 更新本地头）──→ 子卷可读写（支持 FOLLOW / DELTA）
已改本地层 (local) ── sync（仅传增量脏块 + 置 FULL） ──→ 共享基线更新，本地层锁定已发布
```

### `prepare`（按需准备本地层）

当目标节点本地尚无同名工作卷时，`prepare` 从共享基线复制 4 KiB 全局头（清除 `FULL` 标志、`last_sync_time` 置 `0`）以及第一段元数据之前的前缀，写入本节点本地头，**不复制任何分段的映射表、位图和数据块**。生成的本地卷块映射初始为空，所有读请求在访问时才按需穿透 `remote`。

### `clone`（克隆派生子卷）

1. 对仍挂接的可变源卷先执行 `flush` 稳态（不可变模板/快照可跳过），持有源卷锁防止回收误删；
2. 优先利用底层 XFS / JuiceFS 的 reflink / `copy_file_range` 复制 `local` 与 `remote` 逻辑视图；
3. 仅修补子卷本地头中的 `name`、新 `uuid`、`base_name`、`base_uuid`、`local_clone_time` 与标志，并清空变更位图；
4. 若父卷已发布且共享基线带 `FULL`，为子卷打上 `DELTA` 标记（后续 `sync` 仅传增量）；通过 `--follow true/false` 决定未改写块是否复用父卷页缓存。

::: info 待补配图：Clone 克隆流程（视图复制、身份更新与重置变更位）
- **建议来源**：`cubestor.html` →「存储设计」→「Clone 克隆」（建议截取第 2 步「复制两层文件视图」或第 3 步「更新身份与重置变更位」）
- **画面内容**：父卷与子卷的 `local / remote` 四行对比，展示视图复制、子卷本地头写入新 UUID 与清空变更位图，以及子卷独立写入。
- **补图方式**：截图保存至 `docs/assets/cubestor-clone-flow.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-clone-flow.png" alt="Cubestor Clone 克隆流程" width="720"></p>`
:::

### `sync`（增量发布到共享基线）

1. **筛选脏块**：带 `DELTA` 标记的卷只扫描变更位图 = `1` 的虚拟块，自动跳过映射带 `FROM_SHARED` 的纯缓存块；显式零同步写入基线显式零；
2. **先写数据与分配位图**：将变化块数据写入 `remote`（支持 `--iops` / `--bandwidth` 限速），并在基线分配位图中**先于块映射**占住对应物理块号，保证并发克隆不会看到未占位的块号；
3. **提交基线并置 `FULL`**：写入基线块映射与全局头，执行 `fsync` 确保落稳至对象存储，更新 `last_sync_time` 并置 `FULL`；
4. **锁定本地层**：将本地头 `sync_state` 置为 `1`（已发布，不可再写或重复发布；继续写需先 `clone` 新层）。

::: info 待补配图：Sync 增量上传到共享基线流程
- **建议来源**：`cubestor.html` →「存储设计」→「Sync 上传」（建议截取第 2 步「写入数据并合并分配位」或第 3 步「提交共享映射并置 FULL」）
- **画面内容**：筛选 `local` 变更位 = 1 的脏块（跳过 `FROM_SHARED`），写入 `remote` 数据区并先占住远端分配位图，再提交远端块映射、置 `FULL` 并锁定本地 `sync_state`。
- **补图方式**：截图保存至 `docs/assets/cubestor-sync-flow.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-sync-flow.png" alt="Cubestor Sync 增量上传流程" width="720"></p>`
:::

### 控制面锁分工

| 锁 | 作用域与用途 |
|---|---|
| `local-dir/.reclaim.lock` | 互斥 `sync` 发布与本地 `reclaim` 回收，防止一边发布一边误删本地层 |
| 本地卷排他锁 | 由打开该卷的 `cubestord` 持有，阻挡本机重复发布或删除正在服务的卷 |
| 共享卷排他锁 | 仅用于 `create`、`clone`、离线 `sync`、`delete` 等控制操作；数据面读写与缓存不加共享卷锁。`delete` 严格按「先锁共享卷 → 再锁本地层」顺序执行 |

## 本地空间管理：分层回收与回退写

`overlay` 模式下，宿主机本地目录承接所有运行期写入与读缓存，空间会随沙箱生命周期持续增长。Cubestor 通过**后台分层回收（Reclaim）**与**空间不足逃生回退（Fallback）**两套双水位机制保障节点稳定运行：

```text
正常写本地层 (local)
  ──→ 剩余空间跌破 reclaim-low   ──→ 触发级别 2 回收（按 priority 从低到高删已发布本地层）
  ──→ 剩余空间恢复到 reclaim-high ──→ 停止回收，回到正常
  ──→ 仍继续跌破 fallback-low    ──→ 触发 FALLBACK（新设备写暂落共享基线，清本地映射与变更位）
  ──→ 剩余空间恢复到 fallback-high ──→ 恢复正常写本地层
```

- **只删本地层、绝不动共享基线**：共享基线上的数据可能被集群其他节点引用，回收线程只清理本地副本。删除前重新打开文件（不跟随符号链接）、获取排他锁、核对文件身份并复查共享基线，任何不匹配均跳过——**宁可漏删，绝不误删未发布数据**。
- **回收级别与优先级**：
  - 级别 `0`：不删除（命令行试运行，仅列出候选）；
  - 级别 `1`（默认）：清理共享基线已不存在的孤立本地层；
  - 级别 `2`：先执行级别 `1`，再按 `priority` 从低到高（`temporary=0` → `snapshot=1` → `checkpoint=2` → `template=3`）删除**已发布**且未打开的本地层，直到空闲空间恢复至 `reclaim-high`（已发布卷后续可随时通过 `prepare` 重建本地层）。未发布卷、带 `FALLBACK` 标志的卷以及正被设备打开的卷永不参与级别 2 回收。
- **双水位防抖与水位分层**：`reclaim` 默认水位始终高于 `shared-fallback` 区间（回退默认 `low = 2048 MiB`、`high = 4096 MiB`），避免回收完成后空间仍陷在回退区里反复抖动。需要注意，`FALLBACK` 逃生写仅作为单节点磁盘告急时的兜底退路，并非多写者并发协议；若共享后端插件未声明 `CAP_FALLBACK`，需显式关闭该路径。
