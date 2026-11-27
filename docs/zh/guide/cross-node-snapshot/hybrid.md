# Hybrid（本地 XFS + 远端 JuiceFS）存储部署

Hybrid 后端把沙箱运行时读写放在本地 XFS，并把 JuiceFS 作为共享远端层。
它与原有的纯 JuiceFS 后端相互独立：

```text
/data/cubelet/storage/hybrid/
├── local/     # 本机 XFS 数据
└── remote/    # Hybrid 专用 JuiceFS 挂载点

/data/cubelet/storage/jfs/   # 原有纯 JuiceFS 后端，不受影响
```

本文适用于 one-click 安装包。当前 Hybrid 已在 c1/c2/c3 三节点集群上验证模板
制作、从模板启动、暂停、恢复、快照和从快照启动。`REMOTE_READY` 的跨节点
发布状态机与故障注入验收仍未完成，不应把本文步骤视为生产级跨节点可靠恢复
能力已经就绪。

## 数据布局与发布语义

Hybrid 把一份数据分成两半，理解这一点是排查问题的前提：

```text
<shared_dir>/                     # 共享远端（JuiceFS）
├── <name>                        # 卷镜像基线（rootfs / memory）
└── hybrid/
    ├── snapshots/<id>/           # 模板与快照的元数据、guest 规格、VM 状态
    └── pause-snapshots/<id>/     # 暂停包
<local_dir>/<name>                # 本机 XFS 的 overlay page map
```

两点必须记住：

1. **目录元数据在共享远端。** `snapshots/`、`pause-snapshots/` 与卷镜像同处
   `shared_dir`，因此任一节点都能解析同一份模板；若把它放在本机 XFS，模板
   只会存在于构建它那台机器上。
2. **本地 overlay 必须显式发布。** cubestor 的写先落在 `local_dir` 的 page
   map 里，只有 `cubestorcli sync` 才会把脏页合并进共享镜像。Cubelet 在
   模板 rootfs 提交、模板 memory 关闭和暂停包克隆时都会执行这一步；漏掉它
   的表现是远端镜像只有 2 MiB 头部，恢复出的 guest 内存全零并立即 reset。
3. 模板只在**单节点**构建。Hybrid 的构建产物落在共享目录，多节点并行构建会
   在同一目录抢建同名 `tpl-<id>-build-rootfs` 并报 `already exists`；
   CubeMaster 因此把 Hybrid 模板固定到一个可调度节点上构建。


## 构建安装包

Hybrid 数据面由本仓库 `Cubestor/` 子工程提供，构建机只需要 CubeSandbox 仓库：

```text
/data/CubeSandbox
└── Cubestor/          # cubestord + cubestorcli
```

`build-release-bundle-builder.sh` 在构建容器里执行
`cargo build --release` 编译 Cubestor，并打包两个二进制：

```text
Cubestor/target/release/cubestord
Cubestor/target/release/cubestorcli
```

然后构建 one-click 安装包：

```bash
cd /data/CubeSandbox
./deploy/one-click/build-release-bundle-builder.sh
```

如需跳过编译、直接使用已有产物，可设置 `CUBESTORD_BIN_SRC` 与
`CUBESTORCLI_BIN_SRC`；变量可以写在 `deploy/one-click/build.env` 中。

安装包内应包含：

```text
hybrid/bin/cubestord
hybrid/bin/cubestorcli
scripts/cube-hybrid/
```

这些程序依赖目标机的动态库。部署前可执行 `ldd` 检查；出现 `not found`
时必须先安装对应动态库。临时构建产物还可能依赖构建环境提供的
`libtdsp.so` 和 `libonion.so`，因此应使用与构建机兼容的目标机。

## 安装与配置

在安装包的 `.env` 中设置：

```bash
ONE_CLICK_ENABLE_HYBRID=1
CUBE_HYBRID_META_PASSWORD="请修改为独立密码"
```

控制节点在使用 one-click 自带 MinIO 时会自动生成 Hybrid bucket，并以
控制节点 IP 推导 `redis://<控制节点IP>:6381/0`。使用外部服务时显式配置：

```bash
CUBE_HYBRID_META_URL="redis://redis.example.com:6379/0"
CUBE_HYBRID_BUCKET="https://object.example.com/cube-hybrid"
CUBE_HYBRID_ACCESS_KEY="..."
CUBE_HYBRID_SECRET_KEY="..."
```

计算节点必须配置相同的 metadata、bucket 和凭据。不要让 Hybrid 与纯 JFS
共用 metadata DB 或 volume 名称。

执行安装：

```bash
sudo ./install.sh
```

安装器把 `cubestorcli` 和 `cubestord` 安装到：

```text
/usr/local/bin/cubestorcli
/usr/local/bin/cubestord
```

两者共用同一份配置文件，由 `cube-hybrid-mount.sh` 在每次启动时生成：

```text
/usr/local/services/cubetoolbox/Cubelet/config/cubestor.conf
```

该文件包含 `socket`、`local-dir`、`shared-dir`，所以 Cubelet 调用 CLI 时只需要
写子命令和卷名，例如 `cubestorcli -c cubestor.conf overlay prepare --name VOL`。

安装本身不会自动格式化或挂载 Hybrid。

## 初始化与挂载

只在控制节点初始化一次 Hybrid 专用 JuiceFS volume：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cube-hybrid/init.sh
```

然后在控制节点和每台计算节点执行：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cube-hybrid/mount.sh
```

该脚本会：

1. 把 Hybrid 专用 JuiceFS 挂载到
   `/data/cubelet/storage/hybrid/remote`；
2. 检查 `/data/cubelet/storage/hybrid/local` 所在文件系统是 XFS；
3. 生成 `cubestor.conf` 并启动 `cubestord`，创建 `/run/cubestor.sock`；
4. 只修改 Cubelet 的 `[cow.hybrid]` 配置并重启 Cubelet。

它不会修改 `[cow.jfs]`，原有纯 JFS 挂载点仍是
`/data/cubelet/storage/jfs`。

## 检查

每个节点都可执行：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cube-hybrid/check.sh
```

检查会验证 systemd、JuiceFS、XFS、Unix socket，并创建一个临时 4 MiB
卷完成 NBD 写入、读取、flush 和 detach 测试，结束后删除临时数据。

也可手工查看：

```bash
systemctl status cube-sandbox-hybrid.service
findmnt /data/cubelet/storage/hybrid/remote
findmnt /data/cubelet/storage/hybrid/local
test -S /run/cubestor.sock
/usr/local/bin/cubestorcli -c /usr/local/services/cubetoolbox/Cubelet/config/cubestor.conf nbd devices
docker logs cube-sandbox-hybrid-jfs
```

## 使用 Hybrid 后端

创建模板时指定 Hybrid：

```bash
cubemastercli tpl create-from-image \
  --name <模板名> \
  --image <镜像> \
  --backend hybrid
```

后续沙箱启动、暂停、恢复和快照操作沿用 Cube 原有 API。已用下列命令在三节点
集群上完成端到端验证：

```bash
# 从模板启动
curl -s -X POST http://127.0.0.1:3000/sandboxes \
  -H 'Content-Type: application/json' \
  -d '{"templateID":"tpl-<id>","timeout":300}'

# 暂停 / 恢复
curl -s -X POST http://127.0.0.1:3000/sandboxes/<sandbox-id>/pause
curl -s -X POST http://127.0.0.1:3000/sandboxes/<sandbox-id>/resume

# 快照，再用快照 ID 作为 templateID 启动新沙箱
curl -s -X POST http://127.0.0.1:3000/sandboxes/<sandbox-id>/snapshots
```

验证要点：模板的 `remote/tpl-<id>-{rootfs,memory}` 应与本地 overlay 同等大小
（而不是 2 MiB）；恢复出的沙箱 `state` 应保持 `running`。

## 常见问题

| 现象 | 原因与处理 |
| --- | --- |
| `The specified bucket does not exist` | MinIO 缺桶。`minio-postcheck.sh` 会用镜像内置的 `mc` 幂等创建 `CUBE_S3_BUCKET`；确认 `cube-volumes` 存在，或手工 `mc mb`。 |
| `cubestorcli ... already exists` | 共享目录里残留同名 `build-rootfs`，或多个节点并行构建。Cubelet 会在构建前清理该临时名，CubeMaster 已限制 Hybrid 单节点构建。 |
| `hybrid storage is not configured` | 升级覆盖了 `config.toml`。`cubelet-start.sh` 每次启动都会按 `.one-click.env` 重写 `[cow.hybrid]`，确认 `ONE_CLICK_ENABLE_HYBRID=1` 后重启 Cubelet。 |
| `template ... is not available locally` | 模板元数据不在共享目录。确认 `snapshots/` 位于 `shared_dir/hybrid`，且节点已挂载同一 remote。 |
| guest 启动即 `VmExit::Reset` | 本地 overlay 未发布，远端 memory 只有 2 MiB 头部。检查 `cubestorcli sync` 是否在提交/关闭时执行，并核对远端文件大小。 |


## 停用

先删除或迁移本节点全部 Hybrid 沙箱，再执行：

```bash
sudo /usr/local/services/cubetoolbox/scripts/cube-hybrid/mount.sh unmount
```

停用会关闭 Cubelet 的 Hybrid 开关、停止 cubestord 和 Hybrid JuiceFS 挂载，
但不会删除 local、remote、Redis 或对象存储中的数据。

## 并发与性能诊断

Cubelet 记录 NBD worker 的 PID、进程启动时间、socket 和 export 名称。
设备缓存命中时直接校验对应 sysfs/proc 信息，避免每次启动 CLI 枚举所有设备；
并发缓存缺失共用一次正在进行的发现，不缓存“未挂载”结果。
NBD 编号和 PID 都可能复用，不能仅凭设备存在或容量非零复用绑定。

每次 attach 之前 Cubelet 都会先执行 `overlay prepare`。`cubestord` 只服务已存在
且 UUID 与 shared 一致的 local 文件，从不自行创建；`prepare` 在 local 已就绪时
立即返回，因此可以无条件调用而不增加开销。

Cubelet 的 detach 由 worker 身份校验后直接 `nbd detach --device`，
设备归属通过 `/sys/block/nbdN/pid` 与进程命令行交叉验证。

已存在本地 overlay 的 canonical 模板内存（`tpl-tpl-*-memory`）允许最多四个并发克隆：
源对象持共享锁，目标持独占锁；完成捕获的 `tpl-snap-*` 快照源也使用共享锁。
活跃沙箱和其他来源保留独占源锁。
cubestord 的卷缓存锁只保护镜像索引和同名打开/关闭状态；文件 I/O 和 flock
在全局锁外执行。不同镜像可以同时打开，同名镜像需等待前一次打开或关闭完成。

需要排查 CLI 耗时时，可给 Cubelet 设置 `CUBE_HYBRID_COMMAND_TRACE=/tmp/hybrid-commands.log`。
每次 CLI 调用记录时间、耗时（微秒）、是否失败和参数（含自动注入的 `-c`）。该开关默认关闭。
它只统计命令耗时，不包含命令前等待对象锁的时间。结合 `CUBE_COMMIT_STAGE_TRACE`
和暂停阶段计时可以区分命令耗时与其他等待。

重启 Cubelet 后应等待 9999 端口就绪，并确认依赖它的 `cube-sandbox-cube-egress.service`
及 `cube-sandbox-cube-egress-net.service` 正常运行，再进行生命周期基准。

### 捕获与发布

Hybrid 不再有 `seal`、`FROZEN` 头部标志、`.pending/` 栅栏和 `sync --immutable`。
这些机制原本用于三件事：捕获后禁止写入、页面缓存落盘、发布时对读者不可见。
Cube 的快照流程现在直接提供了更强的顺序保证：

- 捕获在 guest 冻结后完成，rootfs/memory 的写入已经停止；
- 发布由 Cubelet 串行编排（同名的读锁 + `restoreLocks`），不会与 attach 竞争；
- 快照对象在发布前不会被任何沙箱 attach，无需对读者保密。

因此流程简化为：

1. 捕获收尾只保留 NBD 设备（恢复要立刻映射同一个 export），不做持久化动作；
2. 后台 publisher 对每个对象执行一次 `overlay sync --name NAME`；
3. `sync` 原地把 local 增量合并进 shared，成功后 shared 头部为 `CLEAN | FULL`。

`sync` 的幂等性依赖 shared 的 `FULL` 位：已发布的对象再次 sync 会打印
`synced NAME already` 并以 0 退出，后台重试不会变成失败。

发布与恢复/快照源克隆共用对象读锁；删除、捕获收尾等操作仍持写锁。
恢复设备分配另用同名互斥锁，避免并发恢复重复 attach。
跨节点恢复仍必须遵守 Master 的 `remote_status=ready` 门禁；未发布的 shared
（`!CLEAN`）不能作为完整镜像使用。

### 快照提交的快速路径与 flush 诊断

Hybrid 的快照 clone 由 CLI 原子拒绝已存在的目标，提交入口不再逐个预检查
目标对象。clone 输出包含 `size <virtual_size>`，Cubelet 直接复用该尺寸，不再
额外启动进程；header 解析只在本进程没有该输出时作为兜底。本进程成功创建且
尚未尝试 attach 的对象使用创建记录跳过设备枚举；开始 attach 后清除此记录，失败时
仍可重新发现设备。该记录不跨进程重启，也不把普通发现的空结果缓存起来。

### Hybrid JuiceFS 的上传完成语义

Hybrid 专用挂载使用 `CUBE_HYBRID_MOUNT_OPTS=--writeback=false`。Hybrid 已有本地
XFS 缓存和后台发布器，不再开启 JuiceFS 的第二层异步写缓存。挂载脚本会拒绝启用
writeback；普通 JFS 后端的配置不受影响。

后台 publisher 对 rootfs/memory 各执行一次 `overlay sync --name`。`sync` 会先
fsync 共享文件、更新位图并最后写入 `CLEAN | FULL` 头部，之后 Cubelet 才报告
ready；Master 下一次状态轮询更新 `remote_status`。这不表示 API 返回与 ready
同时发生。共享侧 clone 也执行 fsync，关闭 writeback 后这部分前台耗时可能增加。

修改运行中节点的配置需要重挂载，不能只修改 `.one-click.env`。应先停止新调度，
确认无存活沙箱、无待持久化内存且 JuiceFS staging 已上传完，再停止 Cubelet、
断开空闲导出、重启 Hybrid 服务及 Cubelet。不要删除 staging 数据。

### 运行时快照元数据的本地提交

新制作的运行时快照（含暂停包）先将 `config.json`、`state.json`、
`metadata.json` 和 catalog 等元数据写入本地
`<storage-work>/hybrid/packages/{snapshots,pause-snapshots}/<id>`，完成必要的
文件与目录同步后返回。同节点恢复优先使用该包；旧快照或本地元数据不存在时，
回退到 JuiceFS 上原有的 `hybrid/{snapshots,pause-snapshots}/<id>`。
模板构建仍沿用共享目录布局。

后台发布先完成内存/rootfs 数据上传，再将元数据复制到 JuiceFS 临时目录，
同步文件和目录，最后原子重命名为共享包。只有数据与元数据均完成发布才报告
`remote_status=ready`。新格式 catalog 的 `hybrid_metadata_version=1` 和包内
`.metadata-published` 标记用于区分完整发布与暂存目录；旧格式保持兼容。
共享 catalog 保存共享路径，因此未升级的节点也能读取完成发布的新快照。
删除时等待本进程的发布任务结束，再清理数据对象和本地、共享两份元数据。
