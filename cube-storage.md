# Cube XFS + JFS 分层存储方案

## 1. 目标与范围

本方案通过 `cubestord + cubestorcli` 向 Cube 提供统一的块设备接口：

- XFS 承担沙箱运行时的主要读写，降低直接访问 JuiceFS（JFS）的延迟。
- JFS 保存共享、可跨节点恢复的模板和快照 generation。
- rootfs 从模板制作开始就是 ext4 块设备，不考虑兼容或导入已有 ext4/raw 模板。
- memory 使用 raw 块设备，不能格式化为文件系统。
- `/dev/nbdX` 只是节点上的临时设备，不作为卷身份持久化。

`cubestord` 与 `cubestorcli` 由 CubeSandbox 仓库内的 `Cubestor/` 子工程编译产出，
不再依赖 nbdkit 及其插件。构建命令：

```bash
cd Cubestor && cargo build --release
# 产物：Cubestor/target/release/cubestord、Cubestor/target/release/cubestorcli
```

## 2. 总体架构

### 2.1 前端

- CubeMaster
  - 管理模板、快照及其 generation 状态。
  - 根据 `LOCAL_READY`、`REMOTE_READY` 决定能否在本机或跨节点恢复。
  - 调度时只传递 volume ID、generation 和 manifest，不传递 NBD 设备号。
- Cubelet
  - 调用 cubestorcli 创建、克隆、prepare、attach、detach、发布和删除卷。
  - 将 cubestorcli 返回的 `/dev/nbdX` 交给 hypervisor。
  - 编排模板制作、启动、暂停、恢复、快照和销毁流程。
- Hypervisor
  - rootfs：将 ext4 NBD 设备作为虚拟机块设备。
  - memory：将 raw NBD 设备作为 `MAP_PRIVATE` 的内存 backing。

### 2.2 后端

- cubestord
  - 常驻的存储服务进程，对外在 Unix socket 上提供标准 NBD 块设备。
  - 按 4 KiB 页查询本地 page map；本地命中时访问 XFS，未命中时从 JFS 读取并回填 XFS。
  - 控制面与数据面严格分离：**cubestord 从不创建卷、从不创建缺失的 local 文件**。
    卷的创建、导入、prepare、clone、sync、删除全部由 cubestorcli 完成。
- XFS local
  - 保存从 JFS 回填的 clean cache。
  - 保存尚未发布到 JFS 的 dirty overlay。
  - dirty overlay 在远端提交前是唯一数据副本，不能当作缓存淘汰。
- JFS shared
  - 所有节点挂载同一个共享目录。
  - 保存不可变的 rootfs/memory generation、manifest 和 commit marker。
  - 只有完成校验并提交的 generation 才能用于跨节点恢复。

节点目录固定为：

```text
/data/cubelet/storage/hybrid/
├── local/   # 节点本地 XFS：clean cache + dirty overlay
└── remote/  # JuiceFS 挂载点：共享 baseline 与已提交 generation
```

`remote/` 本身就是 JuiceFS mount point，不再使用
`/data/cubelet/storage/jfs/hybrid` 这样的二级目录。

### 2.3 配置文件（与 Cubelet 共享）

`cubestord` 和 `cubestorcli` 接受同一份 INI 配置文件，命令行参数覆盖同名键。
Cubelet 生成并复用该文件，因此调用 cubestorcli 时只需传子命令和卷名：

```ini
# /usr/local/services/cubetoolbox/Cubelet/config/cubestor.conf
[common]
threads = 16
pidfile = /run/cubestord.pid
log-level = info
log-file = /var/log/cubestord.log
stats-file = /run/cubestord.stats

[frontend]
type = nbd
socket = /run/cubestor.sock

[backend]
type = overlay
local-dir = /data/cubelet/storage/hybrid/local
shared-dir = /data/cubelet/storage/hybrid/remote
follow = true
```

配置生效后：

- `--unix SOCKET` 省略时取 `[frontend] socket`；
- `--local-dir` / `--shared-dir` 省略时取 `[backend]` 对应值；
- `--dir` 在 overlay 后端下默认指向 `shared-dir`。

Cubelet 内部所有调用都带 `-c <cubestor.conf>`，不再逐条拼装目录与 socket 路径。

## 3. 卷模型

每个模板或快照包含两个逻辑卷：

| 卷 | 块设备内容 | 运行时用途 | 运行时写入位置 |
| --- | --- | --- | --- |
| rootfs | ext4 文件系统 | 虚拟机系统盘 | XFS dirty overlay |
| memory | raw 内存镜像 | hypervisor 内存 backing | 匿名 CoW 页；快照时写入新卷 |

卷的持久身份由以下信息组成：

- volume ID
- generation
- logical size
- block/page size
- local/shared UUID
- checksum
- 状态与 commit marker

NBD 设备号只存在于当前节点的运行时映射表中。

## 4. 镜像格式

local 与 shared 使用同一套布局：

```text
[ 4096B header | block map | alloc bitmap | modified bitmap | 4096B data blocks ]
```

- `header`：magic `CUBESTOR`、字节序标记、`virtual_size`、`data_start`、
  `block_count`、`name`/`base_name`、16 字节 `uuid`/`base_uuid`、`priority`、
  `flags`、`generation`、`crc32`。
- `block map`：每 4 KiB 虚拟页一个 `u32`。
  `0` 表示未映射（`FULL` 时是零，否则回落到 shared），`0xffffffff` 表示显式零页，
  其余是物理块号，最高位表示该页是从 shared 回填的 cache（`sync` 不发布）。
- `alloc bitmap`：每个物理块一位，防止跨节点 `sync` 时块号冲突。
- `modified bitmap`：克隆卷用于判断某页是否已偏离 base。

`flags` 只有三个语义位：`CLEAN`（元数据一致）、`FULL`（整卷完整，
`ABSENT` 页恒为零；shared 上的 `FULL` 表示已发布）、`FOLLOW`（允许从本地 base 读未修改页）。

**格式不做兼容承诺。** 本项目仍在开发阶段，格式版本变化时直接重建卷，
不提供旧镜像迁移工具。`Cubestor/` 之外的任何旧格式数据都应丢弃。

## 5. 模板制作

### 5.1 rootfs 模板

不先生成普通 ext4 镜像文件，而是直接在 cubestorcli 提供的逻辑块设备上制作：

1. Cubelet 调用 `cubestorcli -c cubestor.conf overlay create --size SIZE --name NAME`
   创建 rootfs volume（shared 与 local 成对生成）。
2. Cubelet 调用 `cubestorcli -c cubestor.conf nbd attach --name NAME` 得到 `/dev/nbdX`
   （attach 会自动先 prepare 本地文件）。
3. 对 `/dev/nbdX` 执行 `mkfs.ext4`。
4. 将 `/dev/nbdX` 挂载到临时目录。
5. 在挂载目录中安装或复制模板 rootfs 内容。
6. 卸载文件系统，必要时执行 ext4 一致性检查。
7. 对 NBD export 执行 `cubestorcli -c ... nbd flush --device /dev/nbdX`。
8. `cubestorcli -c ... overlay sync --name NAME` 把本地增量发布到 JFS。
9. CubeMaster 将模板 rootfs 标记为 `REMOTE_READY`。

只能格式化 `/dev/nbdX`。不能直接对 JFS 中的 cubestor 底层文件执行 `mkfs.ext4`，
否则会覆盖 cubestor header、block map 等元数据。

### 5.2 memory 模板

memory 卷必须保持为 raw 块设备：

1. Cubelet 调用 `overlay create` 创建指定大小的 memory volume。
2. `nbd attach` 得到对应的 `/dev/nbdX`。
3. Hypervisor 或模板制作程序将完整内存镜像写入该设备。
4. 执行 flush，并用 `overlay sync` 发布到 JFS。
5. 校验并提交后，将 memory generation 标记为 `REMOTE_READY`。

rootfs 和 memory 必须作为同一模板 generation 对发布。只有两者及 manifest 均为
`REMOTE_READY`，模板才可被调度。

## 6. 从模板启动沙箱

1. CubeMaster 选择一个 `REMOTE_READY` 模板 generation 并调度节点。
2. Cubelet 先调用 `cubestorcli -c ... overlay prepare --name SOURCE`
   在目标节点本地 XFS 生成匹配 UUID 的 local 文件。
   **prepare 必须在 attach 之前执行**：cubestord 只服务已存在的 local 文件，
   缺失或 UUID 不匹配时会直接报错。prepare 是幂等的，local 已就绪时立即返回。
3. 为 rootfs 创建 writable child generation（`overlay clone`）。
4. memory 的 shared baseline 指向模板 memory generation。
5. Cubelet 分别 `nbd attach` rootfs 和 memory export，返回两个临时 NBD 设备。
6. Hypervisor：
   - 将 rootfs NBD 设备作为系统盘使用；
   - 对 memory NBD 设备建立 `MAP_PRIVATE` 映射并恢复虚拟机内存。
7. 冷数据首次读取时由 cubestord 从 JFS 读取，并回填本地 XFS。
8. 后续读取优先命中 NBD page cache 或 XFS。

rootfs 写请求进入 XFS dirty overlay。memory 的运行期写请求通过 `MAP_PRIVATE`
进入匿名 CoW 页，不直接修改模板 memory generation。

### 6.1 prepare 的语义与幂等性

- local 已存在且 `uuid`/`base_uuid` 与 shared 一致时，prepare 立即返回，不产生 I/O。
- local 缺失、header 不完整（上次初始化中断）或 UUID 不匹配时，在确认文件既未映射到
  `/dev/nbdX` 也未被 flock 的前提下重建。
- 只复制 shared 的 alloc bitmap 与 modified bitmap，不扫描 block map。

因此 Cubelet 可以在每次 attach 前无条件调用 prepare，不需要额外判断。

## 7. 暂停与恢复

### 7.1 暂停

暂停仅停止沙箱执行，不自动生成新的远端快照：

1. Cubelet 暂停 vCPU。
2. 排空 rootfs 块设备的在途请求。
3. 对 rootfs NBD 执行 `nbd flush --device /dev/nbdX`，保证本地 overlay 可恢复。
4. memory 的匿名页和现有 NBD mapping 保持不变。
5. 沙箱进入 paused 状态。

### 7.2 原地恢复

1. 检查原 NBD mapping 是否仍属于对应 volume/generation。
2. 如果映射仍有效，直接恢复 vCPU。
3. 如果映射失效，先 `overlay prepare`，再 `nbd attach` 相同 generation，
   并重建 hypervisor 所需映射。
4. 恢复 vCPU。

不能只根据 `/dev/nbdX` 是否存在判断映射有效，必须校验 export、volume ID 和 generation。

## 8. 制作快照

快照由 rootfs、memory、VM state 和 manifest 组成：

1. 暂停 vCPU，排空 rootfs I/O。
2. 对 rootfs NBD 执行 flush。
3. 通过 `nbd detach` 断开两个 export，确认 cubestord 已释放 local 文件锁。
4. 为 rootfs 克隆新的 snapshot generation（`overlay clone`）。
5. 以内存模板/上一个快照为 baseline，克隆新的 memory snapshot generation。
6. Hypervisor 将本次运行产生的 dirty memory pages 写入新 memory NBD 卷。
7. 对 rootfs 和 memory snapshot export 执行 flush。
8. 保存 VM state 和本地 manifest。
9. 所有本地数据持久化后，将快照标记为 `LOCAL_READY`，快照 API 可以返回。
10. 后台执行 `overlay sync --name`，把 rootfs、memory 的本地增量合并进 JFS。
11. 校验完成并写入 commit marker 后，标记为 `REMOTE_READY`。

`LOCAL_READY` 只保证源节点可以恢复；只有 `REMOTE_READY` 才允许跨节点恢复。

如果要求 ext4 文件系统级一致性，应在快照前由 guest 执行 freeze；
仅暂停设备 I/O 得到的是崩溃一致性快照。

### 8.1 为什么不再需要 seal

旧方案用 `seal` 把 `FROZEN` 标志写进 local header，作为"此卷不再接受写入"的持久证据，
再配合 `.pending/` 栅栏和 `sync --immutable` 解决三件事：捕获后不再写入、
页面缓存落盘、发布时对读者不可见。

Cube 侧的流程已经提供了更强的顺序保证：

- 快照对象在 `sync` 之前已经 `nbd detach`，cubestord 释放了 local 文件的 flock，
  不存在并发写入；
- 发布由 Cubelet 串行编排（`nameLocks` + `publishLocks`），不会与 attach 竞争；
- 快照对象发布前不会被任何沙箱 attach，不需要对读者保密。

因此 `seal`、`FROZEN` 标志、`.pending/` 栅栏和 `sync --immutable` 都从流程中删除，
`sync` 直接在当前 cube 流程保证的静默窗口内执行。

### 8.2 sync 的发布方式

`cubestorcli overlay sync` 直接在 shared 文件上原地合并：

1. 打开 local 与 shared，校验 shared 为 `CLEAN`、未 `FULL`，两侧 metadata 一致。
2. 清除 shared 的 `CLEAN` 位并落盘，作为"发布进行中"的标记。
3. 逐页合并：`ABSENT`/cache 页跳过，`ZERO` 页写 `ZERO`，
   脏页把 local 的物理块**写到 shared 的同一块号**（避免数据搬迁）。
4. 依次写 block map、modified bitmap，并用 `copy_file_range` 复制 alloc bitmap。
5. 最后写入 `CLEAN | FULL` header，标记发布完成。

相对"写临时文件再 rename"，原地发布省掉了整卷大小的元数据与目录操作开销，
代价是发布期间崩溃会留下 `!CLEAN` 的 shared，需要重新发布。
Cube 流程保证发布只在静默窗口内进行，因此这个代价可以接受。

`sync` 是幂等的：shared 已 `FULL` 时打印 `synced <name> already` 并以 0 退出，
后台发布重试不会变成失败。

## 9. 从快照启动

### 9.1 同节点启动

- `LOCAL_READY` 或 `REMOTE_READY` 均可使用。
- 优先复用本地 XFS 中已有的 generation 和 clean cache。
- 为 rootfs 创建新的 writable child，避免修改快照。
- memory snapshot 作为 `MAP_PRIVATE` backing。

### 9.2 跨节点启动

1. CubeMaster 只选择 `REMOTE_READY` 快照。
2. 目标 Cubelet 校验远端 commit marker 和 manifest。
3. 目标节点先执行 `overlay prepare`，在本地 XFS 生成 empty overlay。
4. 获取新的 writer lease 和 fencing epoch。
5. 连接新的 rootfs/memory NBD 设备。
6. Hypervisor 恢复 VM state 和 memory。
7. 工作集按需从 JFS 回源并回填目标节点 XFS。
8. 健康检查通过后更新沙箱节点绑定。

旧节点即使重新上线，也不能继续使用旧 lease 写入同一 generation。

## 10. 销毁与垃圾回收

销毁沙箱时：

1. 停止 hypervisor。
2. 解除 memory mmap。
3. `nbd detach` 断开 rootfs/memory 设备（detach 内含 flush 与释放栅栏）。
4. 关闭对应 export。
5. `overlay delete --dir LOCAL --dir REMOTE --name` 删除两侧文件。
6. 清理运行时设备映射。

本地数据按以下规则处理：

- 从 JFS 回填的 clean cache 可以保留，也可以按 LRU 淘汰。
- 已经 `REMOTE_READY` 的 local generation 可以作为缓存回收。
- 尚未发布的 dirty overlay 必须 pin，不能删除。
- 删除远端 generation 前，必须确认不存在 active lease、mmap pin、上传任务、
  模板/快照引用和后代 generation。

## 11. 状态机

```text
CREATING
   |
   v
ACTIVE_LOCAL
   |
   v
LOCAL_READY
   |
   v
PUBLISHING
   |
   v
REMOTE_READY
```

- `ACTIVE_LOCAL`：当前沙箱持有 writer lease。
- `LOCAL_READY`：本地 generation 已持久化，源节点可恢复（不再有独立的 SEALED 状态）。
- `PUBLISHING`：正在 `sync` 合并与校验，dirty overlay 不可删除。
- `REMOTE_READY`：shared 已 `CLEAN | FULL`，可以跨节点恢复。

状态只能单向推进。失败的发布不能覆盖上一个 `REMOTE_READY` generation。

## 12. 一致性要求

- cubestord 必须正确实现 NBD `FLUSH` 和 FUA 语义。
- 本地持久化顺序依次是 data、alloc bitmap、modified bitmap、block map、header。
- clone 源必须处于静默状态（已 detach 或受稳定 lease 保护）。
- 发布期间 shared 保持 `!CLEAN`，完成后才置 `CLEAN | FULL`；
  `!CLEAN` 的 shared 不允许被 cubestord 打开。
- manifest 必须同时引用匹配的 rootfs、memory 和 VM state。
- local/shared UUID 不匹配时禁止复用本地缓存（prepare 会自动重建 local）。
- clean cache 可丢；未发布 dirty overlay 不可丢。

## 13. 实现与验证重点

- rootfs volume 创建、ext4 格式化、挂载和模板填充。
- ext4 文件系统扩容需要同时支持块设备 resize 和 `resize2fs`。
- memory NBD 的 `MAP_PRIVATE` 缺页、readahead 和大内存性能。
- cubestord 重启、NBD timeout、断链后的 EIO 与恢复路径。
- FLUSH/FUA、节点重启、发布中断后的崩溃一致性（`!CLEAN` shared 的再发布）。
- prepare 的幂等性与并发 attach/clone/delete。
- JFS 未挂载时必须拒绝创建或发布，避免误写本地挂载点目录。
- 对比纯 JFS、XFS+JFS hybrid 和纯 XFS 的启动延迟、page-fault p99/p999、
  运行时 IOPS、快照耗时和恢复时间。
