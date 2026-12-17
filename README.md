# Conductor Lite

**个人电脑、私有服务器和 Slurm 集群上的作业自动补交工具。** 写好任务清单，设定同时运行或排队的作业数。一个作业结束，程序就从清单里补上下一个。可以在自己选的机器上开一个网页，集中查看各站点进度。

A lightweight job runner for local machines and Slurm clusters, with an optional self-hosted, read-only dashboard. Python 3.10+ with SQLite and zlib. No pip packages required.

[**下载完整 ZIP**](https://github.com/asakiyumeyo/conductor-lite/releases/download/v0.1.0/conductor-lite-0.1.0.zip)　[单文件程序](https://github.com/asakiyumeyo/conductor-lite/releases/download/v0.1.0/conductor.pyz)　[版本说明](https://github.com/asakiyumeyo/conductor-lite/releases/tag/v0.1.0)　[SHA-256 校验值](https://github.com/asakiyumeyo/conductor-lite/releases/download/v0.1.0/SHA256SUMS)

## 第一次使用

下载上面的完整 ZIP，解压后在含有 `conductor.pyz` 的目录打开终端。需要 Python 3.10 或更高版本。请在自己的电脑或允许直接计算的服务器上试用，避开集群登录节点。

```bash
APP="$PWD/conductor.pyz"
mkdir trial && cd trial && python3 -I "$APP" demo
```

在同一台电脑上打开终端给出的地址，填入演示密钥。看到 3 项完成，就可以按 Ctrl+C 退出了。再次试用时换一个空目录。

![三个站点的作业总览，使用示例数据](docs/dashboard.png)

上图用示例数据展示三个站点。单机演示只显示一个站点。

## 换成自己的任务

| 使用场景 | 从哪里开始 |
| --- | --- |
| 个人电脑、私有服务器 | 选择 local 模式，按程序实际线程数设并发，替换任务清单。 |
| 共享 Slurm 集群 | 按站点规则设置分区、时间和资源。先试一个小作业，核对原生作业号和输出，再开启持续补交。 |
| 跨机器查看进度 | 在任选的一台常开主机启动监测中心，各站主动上报。通过 SSH 隧道等受信连接查看，中心离线时各站仍能工作。 |

详细步骤见[中文使用手册](portable/README.md)和[配置、任务清单示例](portable/examples)。每个站点独立管理任务，请先分好清单。同一清单导入两台机器会执行两遍。建议使用小写任务 ID，避免只靠大小写区分日志名。只运行可信任务，密钥留在本机。

**验证范围**　首版在 Linux 上运行过真实本地任务。Slurm 接口使用模拟调度器测试，实际集群、macOS 和 WSL 还需现场验证。失败和状态不明的作业需要人工核对，程序不会自动重跑它们。详见[设计与恢复机制](portable/DESIGN.md)。

## 从源码构建

GitHub 自动生成的 Source code 压缩包需要自行构建。想直接运行请用上方的完整 ZIP。在仓库根目录执行以下命令，产物会写入 `portable/dist/`。

```bash
cd portable
python3 build.py
python3 -B -m unittest discover -v
```
