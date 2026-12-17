# Conductor Lite 0.1.0 · 个人作业自动补交与网页监测

把 `conductor.pyz` 复制到要运行的机器。需要 Python 3.10 或更高版本（含 sqlite3、zlib），用普通账号运行，不需要 pip、管理员权限或外部数据库。目标环境为 Linux、macOS 或 Windows 的 WSL。首版在 Linux 实测。每个工作目录只管自己的一批作业，网页可选。

## 先用三个小任务试一下

在解压得到的 conductor-lite 目录运行。若只下载单文件，先进入它所在的目录。下文的 APP 变量在新终端需重新设置为这个文件的绝对路径。

```bash
APP="$PWD/conductor.pyz"
mkdir trial && cd trial
python3 -I "$APP" demo
```

打开终端显示的地址，输入终端里的临时演示密钥，稍等几秒能看到 3 项完成。在另一终端进入 trial，运行 `python3 -I "$APP" key` 也可查看密钥。演示只在本机计算，按 Ctrl+C 关闭演示。不要在集群登录节点上运行 demo。下次在原目录分别启动 hub 和 run，可继续查看同一批记录。每次全新试用换空目录。

## 选择运行场景

| 场景 | 在哪里启动 | 使用方法 |
| --- | --- | --- |
| 个人电脑或私有服务器 | 实际执行程序的那台机器 | local 模式，每个空位启动一个前台命令 |
| 共享 Slurm 集群 | 管理员允许提交作业的主机 | slurm 模式，按自己账号已有在队数量计算余量 |
| 多个站点集中查看 | 能常开的任一主机 | 启动一个 hub，每个站点向它上报，浏览器只读 |

每台机器用**不同的站点名**和独立目录。一个集群账号建议只有一个补交器。把同一份清单分别导入两台机器会执行两遍，跨站分工时请分开清单。本工具没有跨机同步文件的功能。

### 个人电脑或私有服务器

在新目录启动。只进入自己信任的工作目录，作业按你的账号权限执行。

```bash
mkdir -p "$HOME/workstation-queue" && cd "$HOME/workstation-queue"
python3 -I "$APP" init --site workstation
python3 -I "$APP" doctor
python3 -I "$APP" add
python3 -I "$APP" run --drain
python3 -I "$APP" status
```

以上先执行 3 个无害示例。正式使用时在 add 前替换 jobs.jsonl。查看 `.lite/logs/example-1.out` 和 `.err`。持续接收新任务时把 `run --drain` 换成 `run`，在另一个终端同一目录执行 add 即可。配置在启动时读取，修改后需重新启动 run。

### Slurm 共享集群

把 APP 与计算脚本、数据放在集群允许的位置。工作目录和日志路径须在提交机与计算节点上以相同路径可见，支持 SQLite 文件锁。先检查本校分区、核时、队列限额和登录节点常驻规则。在不允许常驻的站点，按站方规定用定时任务调用 `run --once`，或手动重复该命令。

```bash
mkdir -p "$HOME/cluster-queue" && cd "$HOME/cluster-queue"
python3 -I "$APP" init --site cluster --backend slurm
```

参照 examples/slurm.json 填写 config.json 中的 slurm_args，例如 `["--partition=cpu","--time=00:10:00","--cpus-per-task=1","--mem=1G"]`，按本站实际名称替换。先将 slots 改成 1，把 jobs.jsonl 换成一行小任务，再运行以下命令。

```bash
python3 -I "$APP" doctor
python3 -I "$APP" add
python3 -I "$APP" run --once
python3 -I "$APP" status --json
```

核对原生作业号和输出，再运行 `run` 持续补交。doctor 仅检查环境，不提交任务。使用 sbatch、squeue、sacct，支持普通单作业、单集群和纯数字作业号。会计服务不可用时，消失的作业保留为待核实。暂不支持自动路由到多个集群或提交数组。Slurm 模式只在计算节点内执行清单命令，资源请求写进 slurm_args。需要加载软件时让命令执行自己的启动脚本，例如 `["bash","job.sh","input.dat"]`。脚本内的 #SBATCH 注释不会生效。

## 放入自己的作业

每行一个 JSON 对象。id 在本工作目录永久唯一，使用 1–48 个字母、数字、下划线或短横线，以字母或数字开头。argv 是参数数组，不自动解释管道、通配符或变量。cwd 默认为工作目录本身，必须是已存在的内部相对目录。不要让命令转入后台。为各项准备互不冲突的输出路径。

```json
{"id":"case-001","argv":["python3","solve.py","input-001.dat"]}
{"id":"case-002","cwd":"cases","argv":["bash","job.sh","input 02.dat"]}
```

批量生成清单时先把 examples/generate.py 复制到工作目录并按计算命令调整，再运行 `python3 generate.py inputs/*.dat > batch.jsonl` 和 `python3 -I "$APP" add batch.jsonl`。示例按相对路径生成 ID。清单只记录命令，不快照输入。不要原地改变已排队任务的脚本或输入。

同 ID 同命令再次导入会跳过，内容冲突则整批回滚。计算失败会记录并释放空位，默认不重试。状态不明确时不盲重交。只有核实旧作业已结束且确需新计算时才给新版本另取 ID。

## 监测中心放在哪里都可以

**同机使用**。在已初始化的工作目录，将 config.json 的 hub_url 改为 `http://127.0.0.1:8765`。从同一目录开两个终端，分别运行 `python3 -I "$APP" hub` 和 `python3 -I "$APP" run`。用 key 子命令查看密钥。浏览器打开该地址登录。

**独立监测机**。在监测机新目录先运行 init --site center、key、hub。站点和监测机之间只传计数、剩余空间、可用的本机资源读数及最近 12 个任务标识和状态。不同机器无需共享数据库。在每个计算站点的工作目录运行 `python3 -I "$APP" key --install`，按提示粘贴中心密钥，再配置该站的 hub_url。不要把密钥写进命令参数、截图或发给别人。

中心仅监听回环地址。以下命令里的 monitor-host 是使用者自己配置的 SSH 主机别名。在允许 SSH 转发的环境中，可从站点向中心建立隧道。

```bash
ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:18765:127.0.0.1:8765 monitor-host
```

该站 hub_url 填 `http://127.0.0.1:18765`。个人电脑查看远程中心时也可在电脑上单独建立同类隧道。若中心只能主动连接集群，在中心执行 `ssh -N -o ExitOnForwardFailure=yes -R 127.0.0.1:18765:127.0.0.1:8765 cluster-host`，集群使用相同的本地地址。遵守当地网络策略，不允许转发时可使用已有受信 HTTPS 反向代理的独立根域名，或仅用本地状态命令。不需要公网暴露端口。

页面每 5 秒刷新，默认 90 秒无新快照标离线，离线站点不参与汇总。使用 `hub --port 8765 --stale 180` 可调整，阈值应大于上报周期并留出余量。多站点要校准系统时间。单一密钥同时能查看和上报，适合一个人管理自己的机器。不同用户分别初始化和保管自己的中心。浏览器没有启动、停止或修改计算的接口。

## 运行和恢复

| 子命令 | 行为 |
| --- | --- |
| run | 持续轮询，Ctrl+C 停补交，在跑任务按原环境继续 |
| run --once | 做一轮对账和补位，最多 32 条，稍后再调用以更新结果 |
| run --drain | 处理至当前队列结束。全部成功返回 0，有失败或未决时返回非零 |
| pause / resume | 暂停或恢复发放新任务，保留正在执行的任务 |
| status --json --limit 200 | 从本地账本读取计数和最近记录，含用于核对的作业 token |
| doctor | 检查磁盘、数据库、Slurm 工具可见性 |

- slots 是作业数上限，单个程序的线程数要自行设置。例如四线程程序开两个槽位可能占八核。Slurm 的上限会扣除本人已在原生队列中的其他作业，队列分配由集群决定。
- interval 为轮询间隔秒数，本地最小 0.2，Slurm 最小 5。min_free_mb 按 MiB 检查工作区和作业目录。Linux local 模式可额外填整数 max_cpu 和 max_ram，例如 85 和 80。达到任一百分比时暂停补位，缺少相应读数也会等待。它们根据启动前采样决定发放，不能硬限制资源，也不终止现有作业。
- 进程重启后回到**原目录**运行 run。保留 .lite，避免复制运行中的队列到另一台机器。status 是上次对账结果，代理停止后需再次 run 才更新。
- unknown 表示提交结果、运行进程或会计回执不明。Slurm 有作业号时继续自动查询，无号时停止站点新提交，用 status --json 的 token 对照 Slurm 作业名、历史和输出。确认终态并停掉 run 后，可执行 `python3 -I "$APP" resolve case-001 --as failed --evidence "已核对调度器历史和日志"`。可选 succeeded 或 failed，命令会留下记录。没有证据时保留待核实。
- 主机断电、账号退出清理进程、文件系统异常、外部用户同时提交均可能影响运行。重要工作请使用站方认可的进程托管，先跑少量样例。程序只按退出码或原生终态记录结果，不判断科学正确性。

## 从源码构建与验证

```bash
python3 build.py
python3 -B -m unittest discover -v
LITE_STRESS=200 python3 -B -m unittest tests.test_stress
```

构建产物在 dist。源码包内包含模拟 Slurm 和实际本地子进程测试。只在临时目录运行。详见 DESIGN.md。
