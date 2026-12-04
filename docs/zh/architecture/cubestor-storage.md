---
aside: false
---

# Cube + Cubestor 跨机存储架构

本文介绍 CubeSandbox 如何通过 `Cubelet`、`cubestorcli` 与 `cubestord` 协同配合，实现兼顾本地盘性能与跨节点调度能力的分层跨机存储架构。

> 相关部署步骤见 [Cubestor 服务配置](../guide/cross-node-snapshot/cubestor.md)
>
> Cubestor 内部存储与数据面设计见 [Cubestor 内部存储设计](./cubestor-internals.md)
>
> 性能测试数据见 [Cubestor 多节点性能基准测试报告](/zh/blog/posts/2026-12-04-cubesandbox-cubestor-perf-benchmark)

## 方案背景

CubeSandbox 的一个沙箱本质上是一台完整的 MicroVM，其持久化与迁移围绕三类数据展开：

- 沙箱根文件系统（rootfs）；
- 可用于热恢复的内存镜像（memory）；
- 描述沙箱规格、快照索引与 VMM 状态的恢复元数据（`catalog`、`spec`、VM 状态）。

此前 CubeSandbox 已经提供两种存储方案，各自面对明确的边界：

- **XFS 本地存储**：依托 `FICLONE`（reflink）实现常数时间克隆与极低的本地读写延迟，但所有文件都停留在单台宿主机数据盘上，无法跨节点调度或迁移。
- **JuiceFS 共享存储**：将模板、快照、沙箱的存储直接放在全集群共享的 JuiceFS 文件系统上，原生具备跨机可见性；但沙箱运行期的读写、快照与暂停全部经过 FUSE 与共享元数据链路，因此沙箱运行时的随机读写相比本地盘存在一定的性能差距。

Cubestor 方案希望**统一共享存储设计**，把**运行期热路径**与**跨节点共享基线**拆分为两层——在线读写、快照派生和本机恢复留在宿主机本地 XFS 盘上，仅在需要跨机消费时通过后台增量上传把脏块合并进共享层，从而在保留完整跨节点能力的同时获得接近本地盘的生命周期性能。

## 整体架构与组件协作

Cube + Cubestor 的整套系统由计算节点侧的 **Cubelet**、**`cubestorcli`**、**`cubestord`**，以及集群共享的 **共享存储层（`remote`）** 协同构成：

::: info 待补配图：Cube + Cubestor 双节点整体架构
- **建议来源**：`cubestor.html` →「架构图」→「总览」
- **画面内容**：计算节点 A（构建 / 捕获）、计算节点 B（跨机启动 / 恢复）各自的沙箱 VM、Cubelet、`cubestord`、`local` 工作卷、`remote` 共享视图，以及底部连接的共享存储层（元数据引擎、共享模板/快照、对象存储）。
- **补图方式**：截图保存至 `docs/assets/cubestor-architecture.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-architecture.png" alt="Cube + Cubestor 整体架构" width="720"></p>`
:::

| 层次 | 组件 | 核心职责 |
|---|---|---|
| 编排与控制面 | **Cubelet（`HybridStore` / `cubestorPublisher`）** | 对接 Cube 控制面生命周期（模板、启动、快照、暂停、恢复）；管理稳定卷名到 `/dev` 设备的映射；按卷并发加锁；在后台编排数据卷上传与恢复元数据原子发布 |
| 卷管理控制面 | **`cubestorcli`** | 由 Cubelet 按需调用的命令行工具；负责卷的 `create`、`prepare`、`clone`、`attach`、`detach`、`flush`、`sync`、`delete`、`reclaim` 等生命周期与元数据操作 |
| 本机数据面 | **`cubestord`** | 每台节点常驻的本机守护进程；将同名 `local` + `remote` 合成逻辑块卷，经回环 NVMe（默认推荐）或 NBD 导出为 `/dev` 块设备，承接沙箱在线块读写（**不建卷、不删卷、不发布**） |
| 本地读写层 | **`local` 目录（宿主机 XFS）** | 承接沙箱运行期所有写入、本地快照派生及从共享层拉回的热块缓存，支持 `xfs_quota` 硬配额与自动回收 |
| 共享基线层 | **`remote` 目录（默认 JuiceFS，关闭 writeback）** | 全集群统一路径挂载，保存已发布且标记 `FULL` 的完整基线卷与共享恢复元数据；也可通过 C ABI `.so` 插件或 gRPC 对接其他共享存储 |

三者之间的协作遵循一条非常清晰的分工边界：

1. **Cubelet 管流程与状态，不碰卷格式**：Cubelet 的 `HybridStore` 适配了 Cube 的统一 CoW 存储接口。Cube 控制面和元数据里只保存**稳定的卷名**（例如 `tpl-<id>-rootfs`、`tpl-<id>-memory`），不持久化节点上的临时块设备号；需要挂载给 VMM 时，由 Cubelet 调 `cubestorcli attach` 获取当前节点的 `/dev/nvmeXnY`（或 `/dev/nbdN`）路径。
2. **`cubestorcli` 管卷生命周期，不参与热读写**：创建、准备本地头、克隆、挂载设备、刷盘与上传同步全部通过 `cubestorcli` 完成；数据卷准备就绪并挂接为块设备后，沙箱读写全程走内核块驱动直连 `cubestord`，不再经过 `cubestorcli`。
3. **`cubestord` 管在线块 I/O，只监听本机回环**：每台计算节点各自运行独立的 `cubestord`，只监听 `127.0.0.1`（NVMe 默认 `:4420`，NBD 默认 `:10809`），**不把块协议暴露到跨机网络**。跨节点使用时，由目标节点自己从共享层 `remote` 按需读取基线并在本机挂接设备。

::: info 待补配图：单节点内 Cubelet / cubestorcli / cubestord / local / remote 数据流全景
- **建议来源**：`cubestor.html` →「存储设计」→「总览：挂载 / 读写 / 上传」→「全景总览」
- **画面内容**：沙箱 MVM 的 Memory 与 Disk（rootfs）各自经 `/dev/nvmeXnY` 接入本机 `cubestord`（Frontend + Backend），右侧 Cubelet + `cubestorcli` 控制 `prepare / attach / clone / sync`，底部 `local` 承接热读写、后台 `sync` 仅传脏块到 `remote` 供节点 B 按需拉起。
- **补图方式**：截图保存至 `docs/assets/cubestor-dataplane-overview.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-dataplane-overview.png" alt="Cubestor 数据流与控制流全景" width="720"></p>`
:::

### 节点上的目录分工

在默认部署中，每台计算节点同时维护三组目录：

```text
/data/cubelet/storage/cubestor/
├── local/                     # 本地可写工作卷（宿主机 XFS，含目录配额）
├── remote/                    # 共享层 JuiceFS 挂载点（必须 --writeback=false）
│   ├── <volume-name>          # 已发布的 FULL 基线数据卷
│   └── <kind>/<snapshot-id>/  # 发布后的共享恢复元数据（含 .metadata-published）
└── packages/                  # 本机尚未/已发布的恢复包元数据（catalog / spec / VM 状态）

/data/cubelet/cubestor-jfs-cache/  # 共享层 JuiceFS 本地读缓存（默认上限 100 GiB）
```

## 核心配合流程

下面按沙箱完整生命周期，说明 `Cubelet`、`cubestorcli` 与 `cubestord` 如何一步步配合完成各项操作。

### 模板制作

::: info 待补配图：模板制作流程
- **建议来源**：`cubestor.html` →「生命周期」→「制作模板」（建议截取「捕获模板状态」或「发布模板」步骤，或合并成一张四步时序图）
- **画面内容**：节点 A 上 Cubelet 创建并挂接构建卷 → 构建沙箱写入 `local` → 捕获 `tpl-<id>-rootfs / memory` 与恢复元数据 → `sync` 发布至共享层使模板进入 `READY`。
- **补图方式**：截图保存至 `docs/assets/cubestor-template-build.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-template-build.png" alt="Cubestor 模板制作流程" width="720"></p>`
:::

1. **创建并挂接构建卷**：与 JuiceFS 相同，模板按节点机型（CPU 与内核）分组，每组只需在源节点构建一次。Cubelet 调用 `cubestorcli create` 创建构建 rootfs 卷，再调用 `cubestorcli attach` 让 `cubestord` 导出为本机 `/dev/nvmeXnY` 块设备接入构建沙箱。
2. **运行构建沙箱**：构建过程中的软件安装与环境初始化全部通过 `cubestord` 写入宿主机 `local` 目录（XFS），不产生远端写放大。
3. **捕获模板状态**：Cubelet 冻结构建沙箱，固定 `tpl-<id>-rootfs`、可选的内存镜像卷 `tpl-<id>-memory`（完整模板保存运行态内存，文件系统模板仅保留磁盘）以及本地恢复包元数据（`catalog`、VM 状态）。
4. **发布到共享基线**：Cubelet 调用 `cubestorcli sync` 将 rootfs 与 memory 卷的本地数据同步到 `remote` 并 `fsync` 落盘，再原子发布恢复元数据。两类数据均发布完成后，模板才进入 `READY` 状态，供全集群兼容节点使用。

### 从模板启动沙箱

::: info 待补配图：从模板启动沙箱流程
- **建议来源**：`cubestor.html` →「生命周期」→「从模板启动」（建议截取「克隆 rootfs」或「挂接与启动」步骤）
- **画面内容**：Cubelet 读取已 `READY` 的模板 → 本机缺少模板工作层时先从 `remote` 按需 `prepare` → `clone` 派生沙箱独立 rootfs → `attach` 导出块设备接入 VM，运行期写入留在 `local`。
- **补图方式**：截图保存至 `docs/assets/cubestor-start-from-template.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-start-from-template.png" alt="从模板启动沙箱" width="720"></p>`
:::

1. **按需准备模板本地层**：Cubelet 读取模板元数据。如果当前节点还没有模板的 `local` 文件（例如首次在该节点使用某模板，或本地副本曾被回收），先调用 `cubestorcli prepare` 仅从 `remote` 复制 4 KiB 全局头与前缀元数据，**不需要预下载整卷数据**。
2. **派生沙箱独立 rootfs**：Cubelet 调用 `cubestorcli clone` 从模板 rootfs 派生当前沙箱的独立工作卷。克隆优先走底层文件系统 CoW（reflink / `copy_file_range`），为新卷写入独立身份并清空变更位；默认开启 `FOLLOW`，未改写块可直接复用同机模板父卷的页缓存。
3. **挂接块设备与恢复/启动**：Cubelet 调用 `cubestorcli attach` 将新 rootfs 挂接为块设备；完整模板同时复用模板只读 memory 卷的块设备（同一节点多沙箱共享同一份只读内存设备与页缓存），随后 VMM 从内存快照恢复或冷启动沙箱。
4. **运行期本地热读写**：沙箱启动后，所有新写入直接落在沙箱自己的 `local` 卷，热读取优先命中本地盘或父卷页缓存，仅在本地空缺时由 `cubestord` 穿透 `remote` 按需读块并按策略缓存到本地。

### 制作快照（运行中）

::: info 待补配图：运行中制作快照与后台发布流程
- **建议来源**：`cubestor.html` →「生命周期」→「制作快照」（建议截取「本地完成」与「后台发布」相关步骤）
- **画面内容**：Cubelet 冻结沙箱捕获一致点 → 生成独立 rootfs / memory 快照（关闭 `FOLLOW`）并本地快速返回 RPC（`remote_status=inprogress`）→ 后台异步 `sync` 上传脏块并原子发布元数据后置 `remote_status=ready`。
- **补图方式**：截图保存至 `docs/assets/cubestor-snapshot.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-snapshot.png" alt="制作快照与后台发布" width="720"></p>`
:::

运行中快照将「用户可见的同步 API 路径」与「跨机可用的异步上传路径」彻底拆开：

1. **冻结与一致点捕获**：Cubelet 冻结目标沙箱，排出 rootfs 块设备脏页。对于完整快照，若沙箱存在有效的内存基线（例如从模板或前序快照恢复），会优先**增量捕获**——先克隆内存基线卷，再由 VMM 仅把脏页写入克隆卷；无有效基线时自动回退为完整内存捕获。
2. **克隆独立快照卷（关闭 `FOLLOW`）**：Cubelet 调用 `cubestorcli clone` 从当前沙箱 rootfs 派生快照卷。由于原沙箱快照后仍会继续运行并改写原 rootfs，这里**显式关闭 `FOLLOW`**，确保原沙箱后续写入绝不会影响快照读取。
3. **本地提交即返回 API**：本地快照卷与本地恢复元数据写入完成后，原沙箱立刻解除冻结继续运行，快照 RPC 毫秒级返回；此时控制面记录 `remote_status=inprogress`，快照已可在本机立即使用，但尚不可跨节点消费。
4. **后台异步上传与原子发布**：`cubestorPublisher` 在后台 detached goroutine 中按固定顺序执行发布：
   - 先对快照数据卷（rootfs、memory）执行 `cubestorcli sync`：带 `DELTA` 标记的卷只扫描本地变更位为 `1` 的脏块上传至 `remote`（跳过仅缓存自共享层的 `FROM_SHARED` 块），并在关闭了 `--writeback` 的 JuiceFS 上 `fsync` 落稳、标记 `FULL`；
   - 数据卷全部落稳后，再将本地 `packages/` 下的恢复元数据文件逐一写入共享层临时目录并 `fsync`，写入 `.metadata-published` 标记，最后通过**目录原子 `rename`** 暴露到共享目录；
   - CubeMaster 轮询 `UploadStatus` 确认数据卷与元数据均发布完成后，将快照标记为 `remote_status=ready`。

### 从快照启动

从快照启动与从模板启动复用同一套底层卷能力，区别在于实例生命周期语义（从快照派生的是全新的独立沙箱实例，原快照保持不可变）：

1. Cubelet 校验快照 `catalog` 与当前节点的运行时（CPU / 内核）兼容性；
2. 对本机尚未准备的共享快照先 `prepare`，再从快照 rootfs `clone` 出新沙箱的独立工作卷；
3. `attach` 挂接新 rootfs 与（完整快照的）只读 memory 卷，VMM 冷启动或从内存快照恢复新实例；
4. 新实例的所有后续写盘都进入自己的 `local` 工作卷，互不影响原快照与其他同源实例。

### 暂停与本机恢复

::: info 待补配图：暂停与本机恢复流程
- **建议来源**：`cubestor.html` →「生命周期」→「暂停 / 本机恢复」（建议截取「固定暂停包」或「准备本机恢复」步骤）
- **画面内容**：源节点冻结沙箱并捕获增量内存 → 克隆固定暂停 rootfs、保留内存设备页缓存进入 `PAUSED` 并后台 `sync` → 本机恢复时派生新代 rootfs 并复用本机内存设备页缓存继续原实例。
- **补图方式**：截图保存至 `docs/assets/cubestor-pause-local-resume.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-pause-local-resume.png" alt="暂停与本机恢复" width="720"></p>`
:::

**暂停**：

1. Cubelet 冻结沙箱，按与快照相同的机制捕获内存（有有效基线时先克隆基线再仅写脏页）与 VM 状态；
2. 克隆固定暂停 rootfs 卷，排出内存设备脏页；同时**保持暂停包的内存设备处于挂接状态**，保留宿主机内核页缓存供后续快速本机恢复；
3. 写入本地 `catalog` 与 `sandbox spec` 并销毁原运行中 VMM 进程，沙箱即进入 `PAUSED` 状态并同步返回 API；
4. 后台 `cubestorPublisher` 异步调用 `cubestorcli sync` 将增量脏块发布到 `remote` 并原子发布元数据，使暂停包逐步达到 `remote_status=ready`。

**本机恢复**：

1. 源节点健康且可调度时，本机恢复**无需等待远端上传完成**，直接使用本地已完成的暂停包；
2. Cubelet 从暂停 rootfs `clone` 出新一代可写工作卷（开启 `FOLLOW`，未改写块直接复用父卷页缓存），并直接复用尚未卸载的本机内存块设备与内核页缓存；
3. VMM 加载 VM 状态并映射内存设备，极速恢复原沙箱实例继续运行。

### 跨机启动与跨机恢复

::: info 待补配图：跨节点启动与跨节点恢复流程
- **建议来源**：`cubestor.html` →「生命周期」→「跨机启动 / 恢复」（建议截取「目标节点准备」或「在目标节点恢复」步骤）
- **画面内容**：节点 A 完成数据卷 `sync` 与恢复元数据原子发布（`remote_status=ready`）→ 节点 B 读取共享元数据并 `prepare / clone` 建立本地工作层 → 节点 B 本机 `cubestord` 导出 `/dev` 设备拉起沙箱并按需读块缓存。
- **补图方式**：截图保存至 `docs/assets/cubestor-cross-node.png`，并替换本块为：
  `<p align="center"><img src="../../assets/cubestor-cross-node.png" alt="跨机启动与恢复" width="720"></p>`
:::

当快照需要在另一台节点启动，或暂停沙箱因源节点不可用、隔离维护或负载均衡需要调度到目标节点 `B` 恢复时：

1. **调度前置校验**：控制面检查两项硬条件——该模板/快照/暂停包已达到 `remote_status=ready`，且目标节点 `B` 与源节点 `A` 的 CPU 及内核兼容。
2. **目标节点读取共享元数据并 `prepare`**：目标节点 `B` 上的 Cubelet 仅识别包含 `.metadata-published` 标记的完整共享包（屏蔽正在上传的 `.tmp` 中间目录），随后调用 `cubestorcli prepare` 为所需卷在节点 `B` 的 `local` 目录建立头部与前缀（零预下载），再 `clone` 出可写 rootfs 工作卷。
3. **本机挂接与按需恢复**：节点 `B` 调用本机 `cubestorcli attach`，由节点 `B` 自己的 `cubestord` 导出 `/dev/nvmeXnY` 设备供 VMM 启动或恢复。恢复阶段与后续健康检查触发的缺页由节点 `B` 的 `cubestord` 按需从 `remote` 拉取数据块，并渐进 copy-up 到节点 `B` 的 `local` 缓存中。
4. **源节点无状态解耦与清理**：跨机恢复全程**不依赖源节点 `A` 继续在线或提供块设备**。跨机暂停恢复成功后，控制面通知源节点清理已失效的暂停残留卷与本机设备挂接。

## 关键协作机制设计

### 1. 为什么共享层 JuiceFS 必须关闭 `--writeback`

在纯 JuiceFS 后端中，`--writeback` 用于把同步写入暂存到本地 staging 目录以压低 API 延迟；但在 Cube + Cubestor 架构中，运行期热写入已经完全由 `local` 层（宿主机 XFS）承接，不再需要 JuiceFS 充当写缓存。

更重要的是，`cubestorcli sync` 返回时必须保证所有增量脏块已经真正持久化到对象存储，否则控制面一旦过早标记 `remote_status=ready`，目标节点立即读取时可能读到未落盘的数据。因此 Cubestor 强制要求共享层挂载关闭 writeback（`--writeback=false`），确保 `sync` 结尾的 `fsync` 语义等价于**对象存储已持久可见**。

### 2. 两阶段发布与「忙碌自动重试」

后台发布严格遵守**「先数据卷、后元数据」**的顺序：
- 只有所有数据卷（rootfs、memory）均完成 `cubestorcli sync` 且共享基线置 `FULL` 后，Cubelet 才会把恢复元数据 `fsync` 并通过目录原子 `rename` + `.metadata-published` 暴露给其他节点；任何中途崩溃都不会让目标节点看到“元数据已就绪但数据块不完整”的半成品。
- 当源节点刚暂停完又立刻被本机恢复、或有只读会话仍持有某卷排他锁时，`cubestorcli sync` 会返回忙状态（`errCubestorPublishBusy`）。`cubestorPublisher` 不会将其视为失败，而是在保持 `remote_status=inprogress` 的状态下按退避策略重试，待锁释放后自动完成发布。

### 3. 细粒度并发控制与超时分层

Cubelet 的 `HybridStore` 刻意**不设全局存储大锁**，以避免并发创建/克隆沙箱彼此串行化：

- **按卷名分片锁（`nameLocks` / `restoreLocks`）**：仅串行化同一个卷名的 `attach / detach / restore` 生命周期操作，互不相关的沙箱全并发推进，且引用计数归零时自动释放锁条目防止内存泄漏。
- **元数据超时与上传超时解耦**：`create / clone / attach / info` 等本地元数据命令默认使用较短超时（30s），能快速暴露 `cubestord` 异常；`sync` 上传命令的耗时随脏数据量与对象存储带宽线性变化，单独配置长超时（默认 5min），避免大脏页发布被误杀。

## 与 XFS、JuiceFS 方案的对比

| 维度 | XFS 后端 | JuiceFS 后端 | Cubestor 后端 |
|---|---|---|---|
| 运行期热路径 | 本地 XFS 文件 | 共享 FUSE（+ 本地读缓存 / writeback staging） | 本地 XFS 工作卷（经本机 `cubestord` NVMe/NBD） |
| 克隆方式 | `FICLONE`（reflink） | `copy_file_range`（复制 slice 引用） | `cubestorcli clone`（CoW 视图复制 + `FOLLOW` 复用父卷页缓存） |
| 跨机能力 | 不支持 | 支持（共享同一 FUSE 卷） | 支持（后台 `sync` 增量合并到共享基线 + 目标节点按需 `prepare`） |
| 高并发本机操作与恢复 | 最快，纯本地 | 受 FUSE、元数据网络与 staging 队列竞争影响 | 接近本地盘水平，热路径与后台上传隔离 |
| 共享后端扩展性 | 无 | 固定 JuiceFS（多种元数据/对象存储） | 默认 JuiceFS（`--writeback=false`），同时支持 C ABI `.so` 插件与 gRPC |
| 适用场景 | 单机高密度、无需跨机迁移 | 轻量部署、共享文件模型优先 | 兼顾高并发低延迟本机生命周期与跨节点迁移/重调度 |

## 小结

Cube + Cubestor 的协作架构可以概括为**「控制编排在 Cubelet、卷操作在 `cubestorcli`、在线块 I/O 在 `cubestord`、跨机可见在共享基线」**：

- **热冷分离**：在线写入和热读取完全留在宿主机本地 XFS 盘上，避免共享文件系统成为高并发瓶颈；
- **动静分离**：`cubestorcli` 管卷的创建、克隆与异步增量发布，`cubestord` 只做本机回环块导出与按块路由，互不干扰；
- **跨机解耦**：只通过 `remote` 共享基线与原子发布的恢复元数据跨节点交接，节点间不直连块协议，目标节点无需整卷预下载即可按需恢复。
