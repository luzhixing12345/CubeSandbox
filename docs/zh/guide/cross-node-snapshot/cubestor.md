# Cubestor 服务配置

Cubestor 是一个专为沙箱设计的跨机存储后端服务，通过分层的设计兼顾性能与容量，它把读写拆成两层：

- **本地可写层（`local-dir`）**：位于宿主机本地数据盘，承接沙箱运行时的所有写入和热数据读取，保证接近本地盘的 I/O 性能。
- **共享基线层（`shared`）**：默认挂载一套独立的 JuiceFS 目录，实现多节点共享模板快照；同时也支持通过 **C ABI `.so` 插件**或 **gRPC** 对接其他文件系统以及非文件系统的共享存储。

沙箱运行时数据直接写在本机数据盘，需要跨机恢复（模板提交、快照、暂停）时由 `cubestorcli sync` 将增量块发布到共享层。它与原有的纯 `jfs` 后端相互独立，互不干扰。

::: warning 预览版
Cubestor（`backend=cubestor`）跨机存储方案目前处于 Preview 预览阶段，配置项、部署脚本及插件接口在后续版本中仍可能调整。默认搭配控制节点内置 Redis 与 MinIO 仅适用于快速体验；生产环境请切换到高可用的元数据引擎与对象存储，并完成测试验证。
:::

## 前置条件

- **NVMe 前端依赖（默认）**：节点内核支持 `nvme-tcp` 模块，且已安装 `nvme-cli`（存在 `nvme` 命令，例如 `yum install -y nvme-cli` 或 `apt-get install -y nvme-cli`）。如需切换为 NBD 前端，见下文[块设备前端与系统资源配置](#块设备前端与系统资源配置)。
- **默认共享层（JuiceFS）要求**：
  - 所有节点内核支持 FUSE（存在 `/dev/fuse`）并已启动 Docker；
  - 所有节点可访问同一套 Cubestor 专用元数据引擎与对象存储；
  - **不要与纯 `jfs` 后端共用同一个元数据 DB 或 volume 名称**。

## one-click 安装部署

默认 one-click 不会启用 Cubestor 存储方案，需要手动开启。

可以在安装前编辑 one-click 包中的 `.env`，也可以在安装完成后直接修改 `/usr/local/services/cubetoolbox/.one-click.env`：

```bash
# 安装前编辑
cp env.example .env
vim .env

# 或安装完成后编辑全局配置
vim /usr/local/services/cubetoolbox/.one-click.env
```

### 控制节点初始化

先在控制节点完成配置、初始化 Cubestor 专用共享卷并启动本节点服务，然后再操作计算节点。

默认模式下，初始化脚本会自动在控制节点启动一个**专供 Cubestor 使用的 Redis 容器**（监听 `6381` 端口，与纯 JFS 隔离），并复用控制节点内置 MinIO 创建 `cubestor` 桶。

> 默认内置 Redis / MinIO 仅适用于快速体验；生产环境请参考下文[更换存储](#更换存储)接入外部高可用元数据引擎与对象存储。

1. 在控制节点的配置文件中设置 `ONE_CLICK_ENABLE_CUBESTOR=1`：

```bash
ONE_CLICK_ENABLE_CUBESTOR=1
```

2. 在控制节点初始化 Cubestor 专用 JuiceFS 卷（**全集群只需执行一次**）：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cubestor/init.sh
```

3. 在控制节点挂载共享目录并启动 `cubestord`：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cubestor/mount.sh
```

`mount.sh` 会自动完成以下动作：
- 拉起 `cube-sandbox-cubestor.service`（挂载 Cubestor 专用 JuiceFS 到 `/data/cubelet/storage/cubestor/remote`，校验本地数据盘，生成 `cubestor.conf` 并启动 `cubestord`）；
- 设置开机自启；
- 更新 Cubelet 配置中的 `[cow.cubestor]` 段并重启 `cube-sandbox-cubelet.service`（不会影响原有的 `[cow.jfs]`）。

### 计算节点初始化

1. 编辑计算节点的 `/usr/local/services/cubetoolbox/.one-click.env`，设置 `ONE_CLICK_ENABLE_CUBESTOR=1`（若使用了外部存储，请保持 `CUBE_CUBESTOR_META_URL`、`CUBE_CUBESTOR_BUCKET` 等参数与控制节点一致）：

```bash
ONE_CLICK_ENABLE_CUBESTOR=1
```

2. 在每台计算节点执行挂载与启动（**不要在计算节点执行 `init.sh`**）：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cubestor/mount.sh
```

### 节点检查与验证

在控制节点和每台计算节点上执行检查脚本：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cubestor/check.sh
```

该脚本会依次校验 `cube-sandbox-cubestor.service` 状态、JuiceFS 挂载、本地数据盘、控制通道，并实际创建一个 4 MiB 临时卷跑完“建卷 → 挂载块设备 → 写入校验 → flush → 卸载 → 清理”全流程。正常输出类似：

```text
[cubestor-check] JuiceFS mount:    /data/cubelet/storage/cubestor/remote
[cubestor-check] local disk:       /data/cubelet/storage/cubestor/local
[cubestor-check] cubestor frontend:nvme
[cubestor-check] cubestor control: /run/cubestord.ctl
[cubestor-check] cubestor config:  /usr/local/services/cubetoolbox/Cubelet/config/cubestor.conf
[cubestor-check] end-to-end nvme create/write/read/flush/detach passed
```

检查通过后，创建模板时指定 `--backend cubestor` 即可使用 Cubestor 后端（已有 `xfs` / `jfs` 模板不会自动转换）：

```bash
cubemastercli tpl create-from-image \
  --name <模板名> \
  --image <镜像地址> \
  --backend cubestor
```

### 更换存储

#### 使用外部对象存储（COS / S3）

在控制节点和所有计算节点的 `.one-click.env` 中配置外部对象存储参数：

```bash
ONE_CLICK_ENABLE_CUBESTOR=1
CUBE_CUBESTOR_VOLUME_NAME="cubestor"

# 可继续使用控制节点 6381 独立 Redis，或改为外部 Redis 地址（新卷需使用空库）
CUBE_CUBESTOR_META_URL="redis://<redis-host>:6381/0"
CUBE_CUBESTOR_META_PASSWORD="<redis-password>"

# 以腾讯云 COS 为例
CUBE_CUBESTOR_STORAGE="cos"
CUBE_CUBESTOR_BUCKET="https://<bucket>-<appid>.cos.<region>.myqcloud.com"
CUBE_CUBESTOR_ACCESS_KEY="<COS-SecretId>"
CUBE_CUBESTOR_SECRET_KEY="<COS-SecretKey>"
```

随后按[控制节点初始化](#控制节点初始化)与[计算节点初始化](#计算节点初始化)流程执行 `init.sh`（仅控制节点）与 `mount.sh`（所有节点）。

> 目前不支持将已有数据从对象存储 A 直接热切换到对象存储 B，建议在初始化集群时就确定目标对象存储。

#### 使用外部元数据引擎

生产环境建议使用高可用 Redis 集群，或 JuiceFS 支持的 MySQL / PostgreSQL / TiKV 等元数据引擎。修改所有节点的 `CUBE_CUBESTOR_META_URL` 与 `CUBE_CUBESTOR_META_PASSWORD`：

```bash
CUBE_CUBESTOR_META_URL="mysql://user:@(10.0.0.20:3306)/cubestor"
CUBE_CUBESTOR_META_PASSWORD="<password>"
```

注意：**不要同时在 URL 中内嵌密码又设置 `CUBE_CUBESTOR_META_PASSWORD`**，初始化脚本会直接报错拒绝。

## 节点变更

### 新增节点

1. 按正常流程安装并加入新的 Cube 计算节点；
2. 在新节点的 `.one-click.env` 中写入 `ONE_CLICK_ENABLE_CUBESTOR=1` 及与集群一致的 `CUBE_CUBESTOR_*` 参数；
3. 在新节点执行：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cubestor/mount.sh
sudo /usr/local/services/cubetoolbox/scripts/cubestor/check.sh
```

> 新增节点只需执行 `mount.sh`，**不要再次执行 `init.sh`**。

### 停用 / 删除节点

先按[节点相关操作](/zh/guide/node-operations)隔离节点并清空该节点上的所有 Cubestor 沙箱，然后在待下线节点执行：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cubestor/mount.sh unmount
```

该命令会关闭 Cubelet 的 Cubestor 开关、重启 Cubelet 并停止 `cube-sandbox-cubestor.service`，**不会删除本地或共享层中已有的数据**。确认节点清空后，再在控制节点执行 `cubeopscli node delete <node-id>`。

## 配置说明

Cubestor 相关配置分为两层：
1. **one-click 环境变量（`.one-click.env`）**：控制 JuiceFS 挂载与服务生成参数；
2. **Cubestor 配置文件（`cubestor.conf`）**：`cubestord` 与 `cubestorcli` 共用同一份 INI 配置，默认路径为 `/usr/local/services/cubetoolbox/Cubelet/config/cubestor.conf`。

> 在 one-click 模式下，`cubestor-mount.sh` 每次启动 `cube-sandbox-cubestor.service` 时都会根据 `.one-click.env` 重新生成 `cubestor.conf`。修改运行中节点的配置后需要排空节点并重启 `cube-sandbox-cubestor.service`。

### 目录布局

```text
/data/cubelet/storage/cubestor/
├── local/                    # 本地可写层（CUBE_CUBESTOR_LOCAL_DIR）
├── remote/                   # 共享层 JuiceFS 挂载点（CUBE_CUBESTOR_REMOTE_DIR）
│   ├── snapshots/<id>/       # 模板与快照的元数据、guest 规格、VM 状态
│   ├── pause-snapshots/<id>/ # 暂停包
│   └── <name>                # 卷镜像基线（rootfs / memory）
└── packages/                 # 本节点待发布的运行时快照元数据暂存
```

`snapshots/`、`pause-snapshots/` 直接位于共享层挂载根目录，与卷镜像文件同处一层，因此任一节点都能解析同一份模板。

### 常用 `CUBE_CUBESTOR_*` 环境变量

| 变量 | 默认值 | 说明 |
|---|---|---|
| `ONE_CLICK_ENABLE_CUBESTOR` | `0` | 设为 `1` 启用 Cubestor 后端 |
| `CUBE_CUBESTOR_FRONTEND` | `nvme` | 块设备前端类型：`nvme`（`127.0.0.1:4420`，默认）或 `nbd`（`127.0.0.1:10809`） |
| `CUBE_CUBESTOR_NVME_IO_QUEUES` | `4` | NVMe 模式下的单控制器 I/O 队列数 |
| `CUBE_CUBESTOR_NBDS_MAX` | `64` | NBD 模式下的最大 `/dev/nbdN` 设备数量 |
| `CUBE_CUBESTOR_LOCAL_DIR` | `/data/cubelet/storage/cubestor/local` | 本地可写层目录 |
| `CUBE_CUBESTOR_REMOTE_DIR` | `/data/cubelet/storage/cubestor/remote` | 共享层 JuiceFS 挂载点（**集群所有节点必须一致**） |
| `CUBE_CUBESTOR_CACHE_DIR` | `/data/cubelet/cubestor-jfs-cache` | Cubestor 专用 JuiceFS 读缓存目录 |
| `CUBE_CUBESTOR_CACHE_SIZE_MB` | `102400`（100 GiB） | JuiceFS 读缓存上限（按需增长，建议不超过缓存盘可用空间的 70%–80%） |
| `CUBE_CUBESTOR_MOUNT_OPTS` | `--writeback=false` | **必须关闭 writeback**（见下方说明） |
| `CUBE_CUBESTOR_THREADS` | `16` | `cubestord` 工作线程数 |
| `CUBE_CUBESTOR_CONTROL_SOCKET` | `/run/cubestord.ctl` | 状态统计控制通道（Unix socket 路径或回环 `IP:PORT`） |
| `CUBE_CUBESTOR_SYNC_IOPS` / `CUBE_CUBESTOR_SYNC_BANDWIDTH` | 不限 | 限制 `cubestorcli sync` 发布时的 IOPS 与带宽（如 `200M`） |

> **为什么必须保持 `--writeback=false`？**
> Cubestor 自身已经把写入落在本地数据盘，并在快照/暂停时由后台 `cubestorcli sync` 异步发布到共享层。如果再打开 JuiceFS 的 `--writeback`，会叠加第二层异步缓存，导致 `sync` 执行 `fsync` 返回成功时数据实际上还未落到对象存储，破坏跨机恢复一致性。启动脚本也会直接拒绝 `--writeback=true`。

### 块设备前端与系统资源配置

`cubestord` 支持 **NVMe-oF/TCP（默认）** 和 **NBD** 两种块设备前端，两者均**只监听本机回环 TCP**（拒绝非回环地址与 Unix 域套接字），通过 `.one-click.env` 中的 `CUBE_CUBESTOR_FRONTEND` 选择：

| 前端类型 | 配置值 | 默认监听地址 | 宿主机前置要求 |
|---|---|---|---|
| **NVMe-oF/TCP（默认）** | `CUBE_CUBESTOR_FRONTEND=nvme` | `127.0.0.1:4420` | 内核支持 `nvme-tcp` 模块，且宿主机已安装 `nvme-cli`（存在 `nvme` 命令） |
| **NBD（可选）** | `CUBE_CUBESTOR_FRONTEND=nbd` | `127.0.0.1:10809` | 内核支持 `nbd` 模块与 NBD generic netlink |

选型与系统参数说明：

- **使用 NVMe-oF/TCP（默认）时**：
  - 需提前在各节点安装 `nvme-cli`（`cubestorcli attach/detach` 底层调用 `nvme connect` / `nvme disconnect`）。
  - 启动脚本会自动执行 `modprobe nvme-tcp`；如需调整单控制器 I/O 队列数，可设置 `CUBE_CUBESTOR_NVME_IO_QUEUES`（默认 `4`）。
  - 当前 NVMe 前端不启用 header/data digest 和 TLS，仅限本机回环接入。
- **切换为 NBD 时**：
  - 在 `.one-click.env` 中设置 `CUBE_CUBESTOR_FRONTEND=nbd`，启动脚本会自动执行 `modprobe nbd nbds_max=64 max_part=8`（可通过 `CUBE_CUBESTOR_NBDS_MAX` 和 `CUBE_CUBESTOR_NBD_MAX_PART` 覆盖）。
  - `nbds_max` 决定单节点可同时挂载的 `/dev/nbdN` 设备数量上限（每个运行中的沙箱通常会占用 1~2 块设备）。高密场景**务必在首次加载 `nbd` 模块前调大 `CUBE_CUBESTOR_NBDS_MAX`**（例如 `256` 或 `512`）；若模块已加载，需在空闲时卸载重装模块或重启宿主机后生效。
- **文件描述符上限**：高密场景下 `cubestord` 会同时打开较多卷句柄，one-click 的 `cube-sandbox-cubestor.service` 已默认配置 `LimitNOFILE=524288`；如手工拉起进程请同步调高 `ulimit -n`。

### 本地磁盘要求

`CUBE_CUBESTOR_LOCAL_DIR` 建议放在本地 XFS 数据盘上（one-click 安装本身要求 `/data/cubelet` 为 XFS，且 `mount.sh` / `check.sh` 会校验）。Cubestor 的本地层只依赖基础 POSIX 能力：

- 稀疏文件读写（`pread` / `pwrite` / `ftruncate`）；
- `fallocate(PUNCH_HOLE)` 释放块——不支持时自动降级为写零；
- `copy_file_range` 拷贝数据——不支持时降级为读+写；
- `SEEK_DATA` / `SEEK_HOLE` 只发布有数据的 extent——不支持时整段复制；
- `flock`、文件与目录 `fsync`、`statvfs`。

因此**不建议**把 `local-dir` 放在 tmpfs、NFS 或 FUSE 挂载点上。注意默认的 `xfs` 后端（cubecow）另需支持 reflink（`FICLONE`，`mkfs.xfs -m reflink=1`），这与 Cubestor 本地层是两件不同的事。

### 本地磁盘回收（`reclaim`）与逃生写配置

随着沙箱不断创建、克隆与发布，本地盘（`local-dir`）会累积历史 overlay 文件。Cubestor 在 `cubestor.conf` 的 `[backend]` 段提供了**自动磁盘回收（`reclaim`）**与**低空间逃生写（`shared-fallback`）**机制：

- **只删本地，不动共享**：`reclaim` 只会清理 `local-dir` 下的本地文件，**绝不会删除共享层（`shared`）中的基线数据**。
- **安全保护**：正在被设备打开的卷、或处于 `FALLBACK` 状态的卷不会被回收；删除前会加排他锁并重新核对 inode 与共享层状态，同时通过 `local-dir/.reclaim.lock` 与 `sync` 互斥。

#### 回收级别（`reclaim`）

| `reclaim` 级别 | 行为说明 |
|---|---|
| `0` | 关闭守护进程自动回收（在 `cubestorcli reclaim` 命令中表示试运行，仅打印候选列表） |
| `1`（默认） | 仅清理**共享层中已不存在同名基线**的孤儿本地文件 |
| `2` | 先执行级别 `1`；若本地盘空闲空间低于 `reclaim-low`，再按卷优先级从低到高清理**已完整 `sync` 到共享层**的本地文件，直到空闲空间恢复到 `reclaim-high` |

> 级别 `2` 按卷创建时标记的优先级从低到高淘汰：`temporary (0)` → `snapshot (1)` → `checkpoint (2)` → `template (3)`，常用模板基线最后才会被淘汰。

#### 关键配置项（`cubestor.conf` `[backend]` 段）

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `reclaim` | `1` | 回收级别：`0` / `1` / `2` |
| `reclaim-low` | 自动推导 | 触发级别 `2` 回收的本地盘空闲空间下限（单位 MiB） |
| `reclaim-high` | `2 * reclaim-low` | 级别 `2` 回收的目标空闲空间上限（单位 MiB，显式配置时必须 `> reclaim-low`） |
| `reclaim-interval` | `60` | 守护进程回收线程的巡检周期（秒，必须 `> 0`） |
| `shared-fallback-low` | `2048`（2 GiB） | 本地盘空闲空间降到此值及以下时，新写入自动**逃生落到 shared**，防止沙箱写失败 |
| `shared-fallback-high` | `4096`（4 GiB） | 本地盘空闲空间恢复到此值以上后切回写 local（设为 `0` 表示一超过 `low` 就恢复；与 `low` **同时显式设为 `0`** 才关闭逃生写） |
| `shared-cache` | `all` | 读 shared 冷页时是否回填到本地盘（`all` 回填 / `off` 不回填） |
| `shared-cache-max-io` | `256K` | 允许回填到本地的单次读长度上限，`0` 表示不限 |

省略 `reclaim-low` 时，Cubestor 会按磁盘容量自动计算：`max(1 GiB, min(磁盘容量 / 10, 5 GiB))`，并自动抬高到 `shared-fallback` 逃生带之上，避免“刚回收完又立刻触发逃生写”。

示例（开启按水位主动回收并配置逃生写阈值）：

```ini
[backend]
type = overlay
local-dir = /data/cubelet/storage/cubestor/local
shared-dir = /data/cubelet/storage/cubestor/remote
follow = true

# 开启按水位回收已 sync 的本地文件
reclaim = 2
reclaim-low = 10240
reclaim-high = 20480
reclaim-interval = 60

# 本地盘极低空间时的逃生写保护
shared-fallback-low = 2048
shared-fallback-high = 4096
```

也可随时通过 CLI 手动试运行或触发一次回收：

```bash
# 试运行（level=0，只列出将被回收的本地文件，不真正删除）
cubestorcli --config /usr/local/services/cubetoolbox/Cubelet/config/cubestor.conf reclaim --level 0

# 手动执行一次级别 2 回收
cubestorcli --config /usr/local/services/cubetoolbox/Cubelet/config/cubestor.conf reclaim --level 2
```

### 非文件系统共享后端（`.so` 插件与 gRPC 方案）

默认部署使用 JuiceFS 将共享层挂载为本地 POSIX 目录（`shared-dir`），但 **Cubestor 并不强绑定共享层必须是文件系统**。在 `cubestor.conf` 的 `[backend]` 段中，以下三种共享后端配置**三选一（互斥）**：

| 方式 | `cubestor.conf` 配置键 | 适用场景 |
|---|---|---|
| **内置目录（默认）** | `shared-dir` | 共享层为 JuiceFS、NFS 等 POSIX 目录；热路径直接 `pread`/`pwrite`，不经动态加载 |
| **C ABI `.so` 插件** | `shared-plugin` + `shared-plugin-config` | 共享层不是文件系统（如自研对象存储、分布式块/KV 存储），希望零跨进程开销直连 |
| **gRPC 转发** | `shared-grpc = HOST:PORT` | 共享存储适配逻辑运行在独立进程中，与 `cubestord` 进程隔离 |

#### `.so` 插件方案说明

当采用 `.so` 插件时，镜像格式解析、稀疏位图、`sync` 发布流程以及 `reclaim` 淘汰策略仍完全由 Cubestor 宿主机负责，插件只需按字节范围实现底层数据读写与卷控制：

- **数据面符号（必选）**：导出 `cubestor_shared_plugin_v1`（ABI 1，契约见 `Cubestor/plugins/include/cubestor_shared_plugin.h`），实现 `init`/`shutdown`、`capabilities`、`open_volume`/`close_volume`、`read_at`/`write_at`/`len`/`sync_data` 以及基于时间戳条件提交的 `commit_header`。
- **控制面符号（可选）**：导出 `cubestor_shared_plugin_control_v1`（ABI 1），实现 `create_volume`、`remove_volume`、`set_len`、`lock_exclusive`/`unlock`、`punch_hole`、`sync_directory`。实现后，`cubestorcli` 的 `create`/`clone`/`sync`/`delete`/`info`/`check`/`reclaim` 等命令都会自动走该 `.so` 插件。
- **参考实现**：Cubestor 仓库内已提供两份可直接参考的示例：
  - C ABI 插件参考：`Cubestor/plugins/shared-fs-so`
  - gRPC 服务参考：`Cubestor/plugins/shared-fs-grpc`

`cubestor.conf` 切换为 `.so` 插件的配置示例：

```ini
[backend]
type = overlay
local-dir = /data/cubelet/storage/cubestor/local
# 去掉 shared-dir，改用 shared-plugin
shared-plugin = /usr/lib/cubestor/libcubestor_shared_fs_so.so
shared-plugin-config = <透传给插件 init() 的配置文本或路径>
follow = true

# 若插件未在 capabilities 中声明 CAP_FALLBACK，需显式关闭逃生写
shared-fallback-low = 0
shared-fallback-high = 0
```

使用自定义 `.so` / gRPC 后端时需要注意：

1. **接口演进状态**：Shared 插件的 ABI、配置项与参考实现仍在积极开发中，不承诺跨版本二进制兼容，接入前应锁定 Cubestor 版本并在升级后重新编译验证。
2. **逃生写开关**：如果插件未声明 `CAP_FALLBACK` 能力位，必须将 `shared-fallback-low` 与 `shared-fallback-high` 显式设为 `0`。
3. **与 one-click 集成**：默认的 `cubestor-mount.sh` 启动时会挂载 JuiceFS 并覆写 `cubestor.conf` 为 `shared-dir` 模式；若使用自定义 `.so` 后端，需要自行维护 `cubestor.conf` 与 `cubestord` 启动方式，并确保 Cubelet 的模板/快照元数据目录在各节点间依然共享可见。

## 镜像分发（默认 JuiceFS 共享层）

默认共享层使用的 JuiceFS 客户端镜像为 `cube-sandbox-int.tencentcloudcr.com/cube-sandbox/juicefs:ce-v1.4.1`。在 `.env` 中设置 `MIRROR=cn` 可切换为 `-cn` 镜像。

离线环境可提前 `docker load` 导入镜像，并在 `.one-click.env` 中设置 `CUBE_CUBESTOR_JFS_IMAGE` 指向本地镜像名。所有节点应保持同一 JuiceFS 镜像版本。

## 常见排障

### 服务无法启动

先查看 systemd 与容器/进程日志：

```bash
journalctl -u cube-sandbox-cubestor.service -n 200 --no-pager
tail -n 100 /var/log/cubestord.log
docker logs cube-sandbox-cubestor-jfs
docker logs cube-sandbox-cubestor-redis
```

常见原因：

- **`nvme CLI (nvme-cli) is required` 或 `modprobe nvme-tcp/nbd` 失败**：未安装 `nvme-cli` 或宿主机内核缺少 `nvme-tcp` / `nbd` 模块。
- **`Cubestor requires JuiceFS writeback disabled`**：`CUBE_CUBESTOR_MOUNT_OPTS` 误开了 `--writeback`，需保持 `--writeback=false`。
- **JuiceFS 挂载失败**：检查 `/dev/fuse`、Docker 服务状态、以及各节点的 `CUBE_CUBESTOR_META_URL` / `CUBE_CUBESTOR_META_PASSWORD` / 对象存储凭证是否一致。
- **`... is not a JuiceFS mount`**：`CUBE_CUBESTOR_REMOTE_DIR` 已存在但已被占用或挂载点被覆盖，先 `mount.sh unmount` 再重试。

### Cubelet 报 `cubestor storage is not configured`

确认 `.one-click.env` 中 `ONE_CLICK_ENABLE_CUBESTOR=1`，然后重新执行 `mount.sh` 或重启 Cubelet（`cubelet-start.sh` 每次启动都会依据 `.one-click.env` 同步 `[cow.cubestor]` 配置）：

```bash
sudo systemctl restart cube-sandbox-cubelet.service
```

### 挂载块设备报无可用 `/dev/nbdN`（NBD 模式）

使用 NBD 前端时，可检查当前占用情况与内核 `nbds_max` 上限：

```bash
cat /sys/module/nbd/parameters/nbds_max
cubestorcli --config /usr/local/services/cubetoolbox/Cubelet/config/cubestor.conf devices
```

如存在残留的僵死 NBD 绑定，可执行脚本清理空闲残留设备：

```bash
sudo /usr/local/services/cubetoolbox/scripts/systemd/cubestor-mount.sh cleanup-stale-nbd
```

若确属业务并发超出默认 64 块设备上限，请在 `.one-click.env` 中调大 `CUBE_CUBESTOR_NBDS_MAX` 后重新加载 `nbd` 模块并重启服务。

### `remote_status` 长时间停在 `inprogress`

快照或暂停创建成功后，Cubelet 会在后台执行 `cubestorcli sync` 将本地增量合并进共享层，完成后 `remote_status` 才会变为 `ready`。可排查：
- 查看源节点 Cubelet 日志中 `cubestor publish` 相关报错；
- 检查共享层挂载状态（`findmnt /data/cubelet/storage/cubestor/remote`）与对象存储带宽/连通性；
- 检查是否配置了过低的 `CUBE_CUBESTOR_SYNC_BANDWIDTH` / `CUBE_CUBESTOR_SYNC_IOPS` 限速。

### 模板/快照远端只有 2 MiB

本地 overlay 未发布：`cubestorcli sync` 未在提交或关闭时执行成功。检查 `remote_status` 与 Cubelet 日志中 `cubestor publish` 的结果，并核对共享层镜像文件大小是否与本地一致。
