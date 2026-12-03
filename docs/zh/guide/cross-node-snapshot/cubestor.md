# Cubestor 服务配置

Cubestor 是一个专为沙箱设计的跨机存储后端服务，通过分层的设计兼顾运行时性能与存储容量，它把读写拆成两层：

- **本地读写层（`local-dir`）**：位于宿主机本地数据盘，承接沙箱运行时的所有写入和热数据读取，保证接近本地盘的 I/O 性能。
- **共享基线层（`shared`）**：通过 JuiceFS 实现模板/快照的跨节点共享，对接远端共享存储；
  > Cubestor 支持各种类型的存储后端，包括文件系统/对象存储/块存储等等，可以通过 **C ABI `.so` 插件**或 **gRPC** 对接其他文件系统以及非文件系统的共享存储。

::: warning 预览版
Cubestor 跨机存储方案目前处于 Preview 预览阶段，配置项、部署脚本及插件接口在后续版本中仍可能调整。默认搭配控制节点内置 Redis 与 MinIO 仅适用于快速体验；生产环境请切换到高可用的元数据引擎与对象存储。
:::

**请注意**，如需使用 Cubestor 请在安装完成后详细阅读[配置说明](#配置说明)了解相关概念，以便针对系统存储情况进行配置。

## 前置条件

- 内核要求：
  - 依赖 nvme 模块或 nbd 模块；
  - 所有节点内核支持 FUSE；
- 网络要求：所有节点可访问同一个元数据引擎与存储服务；

可以使用如下脚本快速检查内核是否满足要求：

```bash
# 未安装时可在 one-click 安装包目录中执行
sudo ./scripts/cubestor/check.sh dep

# 已安装后可在节点执行
sudo /usr/local/services/cubetoolbox/scripts/cubestor/check.sh dep
```

## one-click 安装部署

默认 one-click 不会启用 Cubestor 存储方案，需要手动开启。

可以在安装前编辑 one-click 包中的 `.env`，也可以在安装完成后修改全局配置文件：

```bash
# 安装前编辑
cp env.example .env
vim .env

# 或安装完成后编辑全局配置
vim /usr/local/services/cubetoolbox/.one-click.env
```

### 控制节点初始化

首先应在控制节点完成配置，然后再操作计算节点。

Cube 默认使用控制节点上的 Redis 作为 JuiceFS 元数据引擎，使用控制节点上的 MinIO 作为对象存储。

> 默认内置 Redis / MinIO 仅适用于快速体验；生产环境请参考下文[更换元数据/对象存储](#更换元数据-对象存储)接入外部高可用元数据引擎与对象存储。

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

### 计算节点初始化

1. 编辑计算节点的 `/usr/local/services/cubetoolbox/.one-click.env`，设置 `ONE_CLICK_ENABLE_CUBESTOR=1`：

```bash
ONE_CLICK_ENABLE_CUBESTOR=1
```

2. 在每台计算节点执行挂载与启动：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cubestor/mount.sh
```

### 节点检查与验证

在控制节点上执行检查脚本：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cubestor/check.sh
```

应当输出类似如下内容，说明所有节点均成功挂载 JuiceFS 卷：

```bash
# sudo /usr/local/services/cubetoolbox/scripts/cubestor/check.sh
JuiceFS volume
  Name:           cubestor
  Storage:        s3
  Bucket:         http://<control-node-ip>:9000/cubestor
  Active clients: 3
  Used space:     8.6 TiB

Active client sessions
  SID  CLIENT HOST   REPORTED ADDRESSES  MOUNT PATH                             MOUNT TIME
  ---  ------------  ------------------  -------------------------------------  ------------------------------
  49   ed85d68ceee4  172.17.0.2          /data/cubelet/storage/cubestor/remote  2026-12-02T05:15:36.66075283Z
  47   b556a2193863  172.17.0.3          /data/cubelet/storage/cubestor/remote  2026-12-02T05:15:23.404114799Z
  48   714102171f00  172.17.0.2          /data/cubelet/storage/cubestor/remote  2026-12-02T05:15:30.324340875Z
```

检查通过后，创建模板时指定 `--backend cubestor` 即可使用 Cubestor 后端：

```bash{7}
cubemastercli tpl create-from-image \
  --image cube-sandbox-cn.tencentcloudcr.com/cube-sandbox/sandbox-code:latest \
  --writable-layer-size 1G \
  --expose-port 49999 \
  --expose-port 49983 \
  --probe 49999 \
  --backend cubestor
```

### 更换元数据/对象存储

#### 使用外部元数据引擎

> Cube 默认提供的 Redis 仅适用于快速体验；生产环境建议使用高可用 Redis 集群，或 JuiceFS 支持的 PostgreSQL / TiKV 等元数据引擎。

**控制节点和所有计算节点都要配置同一个 `CUBE_CUBESTOR_META_URL` 与 `CUBE_CUBESTOR_META_PASSWORD`**

```bash
CUBE_CUBESTOR_META_URL="mysql://user:@(10.0.0.20:3306)/cubestor"
CUBE_CUBESTOR_META_PASSWORD="<password>"
```

> 如需迁移已有元数据，请参考 JuiceFS 官方的[元数据备份与迁移文档](https://juicefs.com/docs/zh/community/backup_and_restore/)。

#### 使用外部对象存储

对象存储参数只在 `init.sh` 格式化卷时用到，因此只需要修改控制节点的配置文件即可，计算节点无需修改。

```bash
# 空卷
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

## 配置说明

cubestor 的所有配置位于 `/usr/local/services/cubetoolbox/.one-click.env`，修改之后重启 cubestor 服务即可生效

```bash
sudo systemctl restart cube-sandbox-cubestor.service
```

`CUBE_CUBESTOR_*` 配置参数众多，但大部分参数无需修改，只需关注以下几个关键配置

### 存储空间管理

| 变量 | 默认值 | 说明 |
|---|---|---|
| `CUBE_CUBESTOR_CACHE_DIR` | `/data/cubelet/cubestor-jfs-cache` | Cubestor 专用 JuiceFS 读缓存目录 |
| `CUBE_CUBESTOR_CACHE_SIZE_MB` | `102400`（100 GiB） | 读缓存大小上限 |

cubestor 的存储相关目录有三个

```bash
/data/cubelet/storage/cubestor/
├── local/                    # 本地可写层
│   └── tpl-xxx-rootfs/memory # 模板基线（rootfs/memory）
├── remote/                   # 共享层 JuiceFS 挂载点
│   └── tpl-xxx-rootfs/memory # 卷镜像基线（rootfs/memory）

/data/cubelet/cubestor-jfs-cache/  # Cubestor 专用 JuiceFS 读缓存目录
│   └── chunk
```

- local 目录为本地读写层，作为远端存储的本地缓存
- remote 目录挂载为 JuiceFS，对接远端存储，不实际存储数据
- cubestor-jfs-cache 目录为 juicefs 读缓存目录，默认限额 100 GiB

> juicefs 读缓存目录大小默认的 100 GiB 是一个**上限而不是预留空间**，缓存按需增长。磁盘可用空间不足 100 GiB 时挂载不会失败，读缓存只会增长到实际可用的大小；

### local磁盘回收策略

local 目录用于远程存储的本地缓存，随着 cube 沙箱的日常使用，local 目录会逐渐累积文件，需要定期回收以释放空间。

| 变量 | 默认值 | 说明 |
|---|---|---|
| `CUBE_CUBESTOR_LOCAL_QUOTA` | `100G` | local 目录本地层硬上限（XFS 目录配额）|
| `CUBE_CUBESTOR_MAX_OPEN_FILES` | 不设置（沿用 `524288`） | `cubestord` 及其 JuiceFS 子进程的 fd soft limit，可设到内核上限 |
| `CUBE_CUBESTOR_RECLAIM` | `2` | 回收级别：`0` 关闭 / `1` 仅清理孤儿 / `2` 追加淘汰已同步的本地副本 |
| `CUBE_CUBESTOR_RECLAIM_LOW` | `10240`（10 GiB） | **剩余空间**水位线下限（MiB），空闲空间降到此处开始级别 2 回收 |
| `CUBE_CUBESTOR_RECLAIM_HIGH` | `51200`（50 GiB） | **剩余空间**水位线上限（MiB），空闲空间恢复到此处停止回收 |
| `CUBE_CUBESTOR_RECLAIM_INTERVAL` | `60` | 守护进程回收线程的巡检周期（秒，必须 `> 0`） |
| `CUBE_CUBESTOR_COMMAND_TIMEOUT_MS` | `30000` | Cubelet 调用 `cubestorcli` 的超时（元数据类命令）|
| `CUBE_CUBESTOR_SYNC_TIMEOUT_MS` | `300000` | 仅 `cubestorcli sync`（合并到共享层）的超时 |

> one-click 默认级别 `2` 而非 `1`：级别 `1` 只清理共享层已不存在同名基线的孤儿文件，节点持续创建/发布沙箱时本地层仍会一直增长直到写满；级别 `2` 会在剩余空间跌破 `RECLAIM_LOW` 时才追加淘汰**已完整同步到共享层**的本地副本，空闲节点不会被回收。
>
> 这些键由 `mount.sh` 在每次启动时按 `.one-click.env` 写入 `cubestor.conf`，因此改 env 重启服务即可生效，无需修改 `cubestor.conf`。若完全不设置（例如手工运行 `cubestord`），则回落到 `cubestord` 自身的默认值 `reclaim=1`。
>
> 水位值指的是 **local 配额内的剩余空间**，不是整块数据盘的剩余空间；配额的语义见[本地层容量配额](#本地层容量配额)。

> local 目录配额依赖 xfs 的能力（`xfs_quota`），需要文件系统以 `prjquota` 挂载。

#### 本地层容量配额

`CUBE_CUBESTOR_LOCAL_QUOTA`（默认 `100G`）用 **XFS 目录（project）配额**给 `local` 目录加硬上限，避免本地层写满与 Cubelet、JuiceFS 缓存、CubeS3lvol 共享的数据盘。

```bash
# 支持 20G / 20g / 20480M / 20GiB / 20480MiB，以及裸数字（按 MiB 解释）
# 102400 即 100G，与 CUBE_CUBESTOR_CACHE_SIZE_MB 的单位一致；0 或 off 表示不设上限
CUBE_CUBESTOR_LOCAL_QUOTA=100G
# 配额使用的 XFS project ID，固定值可让重启复用同一条配额
# CUBE_CUBESTOR_LOCAL_QUOTA_PROJECT_ID=4242
```

前置条件是 `local` 所在文件系统必须以 `prjquota` 挂载。该项**只能在挂载时启用**：对已以 `noquota` 挂载的 XFS 执行 `mount -o remount,prjquota` 会返回成功但配额仍关闭，必须改 `/etc/fstab` 后重新挂载。

```bash
# /etc/fstab
/dev/<data-disk>  /data/cubelet  xfs  defaults,noatime,prjquota  0 2
sudo umount /data/cubelet && sudo mount /data/cubelet
```

配额在 `cube-sandbox-cubestor.service` **每次启动时重新应用**，因此改完 `.one-click.env` 只需 `sudo systemctl restart cube-sandbox-cubestor.service` 即可生效。几点行为约定：

- **幂等**：`project -s` 递归标记已有文件，历史上已写入的 overlay 也计入配额，重启不会新建 project。
- **同时决定 `statvfs`**：设了配额后 `cubestord` 看到的 `local` 总量就是配额值，`reclaim` 的水位与 `shared-fallback` 阈值按配额推导，无需另外调整。
- **调小被拒绝**：新配额小于当前已用量时保留原配额并告警，避免所有写入立刻 `EDQUOT`；需先腾出空间再重启。
- **不阻断启动**：未以 `prjquota` 挂载、缺少 `xfsprogs`、或 project ID 已被同一文件系统上其他目录占用时，打印告警并跳过配额，`cubestord` 照常启动（project ID 冲突时用 `CUBE_CUBESTOR_LOCAL_QUOTA_PROJECT_ID` 换一个）。
- **校验**：`scripts/cubestor/check.sh` 在报告末尾打印 `Local quota:` 一行；配置了配额但未生效时直接失败。

超限写入返回 `EDQUOT`，在 NVMe 前端转为 `NS_NO_CAP`、NBD 前端转为 `ENOSPC`，与磁盘写满表现一致。

<!-- | `CUBE_CUBESTOR_SHARED_FALLBACK_LOW` | `2048`（2 GiB） | 本地盘空闲空间降到此值及以下时，新写入自动**逃生落到 shared**，防止沙箱写失败 |
| `CUBE_CUBESTOR_SHARED_FALLBACK_HIGH` | `4096`（4 GiB） | 本地盘空闲空间恢复到此值以上后切回写 local（设为 `0` 表示一超过 `low` 就恢复；与 `low` **同时显式设为 `0`** 才关闭逃生写） |
| `CUBE_CUBESTOR_SHARED_CACHE` | `all` | 读 shared 冷页时是否回填到本地盘（`all` 回填 / `off` 不回填） |
| `CUBE_CUBESTOR_SHARED_CACHE_MAX_IO` | `256K` | 允许回填到本地的单次读长度上限，`0` 表示不限 | -->


### 其他配置参数

| 变量 | 默认值 | 说明 |
|---|---|---|
| `CUBE_CUBESTOR_NBDS_MAX` | `64` | NBD 模式下的最大 `/dev/nbdN` 设备数量 |
| `CUBE_CUBESTOR_SYNC_IOPS` / `CUBE_CUBESTOR_SYNC_BANDWIDTH` | 不限 | 限制模板快照上传时的 IOPS 与带宽（如 `200M`） |

### 块设备前端与系统资源配置

- **文件描述符上限**：高密场景下 `cubestord` 会同时打开较多卷句柄。one-click 的 `cube-sandbox-cubestor.service` 以 `LimitNOFILE=524288:infinity` 启动（soft 保持历史的 524288，hard 放到内核上限 `fs.nr_open`），启动脚本再按 `CUBE_CUBESTOR_MAX_OPEN_FILES` 抬高 soft limit，因此**修改该项只需改 env 并重启服务，无需编辑 unit 文件**（systemd 不会对 unit 里的 `${VAR}` 做展开，所以值不能直接写在 unit 里）：

```bash
# 不设置时保持 524288；可设到内核上限（通常 1073741816）
CUBE_CUBESTOR_MAX_OPEN_FILES=1048576
```

  超过 hard limit 的值会被自动收敛到 hard limit；非法值或提升失败只告警并沿用原值，不会阻止服务启动。如手工拉起进程请自行 `ulimit -n` 同步调高。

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
| `1` | 仅清理**共享层中已不存在同名基线**的孤儿本地文件 |
| `2`（one-click 默认） | 先执行级别 `1`；若本地盘空闲空间低于 `reclaim-low`，再按卷优先级从低到高清理**已完整 `sync` 到共享层**的本地文件，直到空闲空间恢复到 `reclaim-high` |

> 级别 `2` 按卷创建时标记的优先级从低到高淘汰：`temporary (0)` → `snapshot (1)` → `checkpoint (2)` → `template (3)`，常用模板基线最后才会被淘汰。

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


## 节点变更

### 新增节点

1. 按正常流程安装并加入新的 Cube 计算节点；
2. 在新节点的 `.one-click.env` 中写入 `ONE_CLICK_ENABLE_CUBESTOR=1`
3. 如果修改了元数据/后端存储等配置，需要同步集群一致的 `CUBE_CUBESTOR_*` 参数；
4. 在新节点执行：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cubestor/mount.sh
```

> 新增节点只需执行 `mount.sh`，**不要再次执行 `init.sh`**。

### 停用 / 删除节点

先按[节点相关操作](/zh/guide/node-operations)隔离节点并清空该节点上的所有 Cubestor 沙箱，然后在待下线节点执行：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cubestor/mount.sh unmount
```

该命令会关闭 Cubelet 的 Cubestor 开关、重启 Cubelet 并停止 `cube-sandbox-cubestor.service`，**不会删除本地或共享层中已有的数据**。确认节点清空后，再在控制节点执行 `cubeopscli node delete <node-id>`。


## 常见排障

### 服务无法启动

先查看 systemd 与容器/进程日志：

```bash
journalctl -u cube-sandbox-cubestor.service -n 200 --no-pager
tail -n 100 /data/log/cubestor/cubestord.log
docker logs cube-sandbox-cubestor-jfs
docker logs cube-sandbox-cubestor-redis
```

常见原因：

- **`modprobe nvme-tcp` / `modprobe nbd` 失败**：宿主机内核缺少 `nvme-tcp` 或 `nbd` 模块。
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

### 沙箱写入报 `EDQUOT` / `No space left on device`，但磁盘还有空间

本地层撞上了目录配额，不是磁盘写满。定位与处理：

```bash
# 看配额用量与上限（project ID 见下一行输出）
sudo xfs_quota -x -c 'report -p -h -b' "$(findmnt -rn -T /data/cubelet/storage/cubestor/local -o TARGET)"
sudo xfs_io -c stat /data/cubelet/storage/cubestor/local | grep projid
```

- 用量接近 hard limit：调大 `CUBE_CUBESTOR_LOCAL_QUOTA` 后重启 `cube-sandbox-cubestor.service`，或先执行 `cubestorcli reclaim --level 2` 腾出本地空间。
- 完全没看到 `Local quota` / project 号是 `0`：文件系统未以 `prjquota` 挂载，按[本地层容量配额](#本地层容量配额)改 `fstab` 后重挂。
- 想临时解除上限：设 `CUBE_CUBESTOR_LOCAL_QUOTA=0` 并重启服务（已有配额条目会保留但不再调整，需要彻底移除时用 `xfs_quota -x -c 'limit -p bhard=0 4242' "$(findmnt -rn -T /data/cubelet/storage/cubestor/local -o TARGET)"`）。
