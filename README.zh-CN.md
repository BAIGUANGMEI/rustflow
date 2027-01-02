<h1 align="center">
  <img src="docs/assets/rustflow.svg" alt="rustflow" width="100%" />
</h1>

<p align="center">
  <strong>用 Python 或 Rust 编写工作流，交给 CPU 或 NVIDIA GPU Worker 执行。</strong><br />
  一个 Rust 可执行文件就能启动调度器、API 和 Web 工作台。
</p>

<p align="center">
  <a href="https://github.com/BAIGUANGMEI/rustflow/releases/latest"><img src="https://img.shields.io/github/v/release/BAIGUANGMEI/rustflow?color=ef6412&amp;label=rustflow" alt="最新版本" /></a>
  <a href="https://github.com/BAIGUANGMEI/rustflow/actions/workflows/ci.yml"><img src="https://github.com/BAIGUANGMEI/rustflow/actions/workflows/ci.yml/badge.svg?branch=main" alt="持续集成" /></a>
  <a href="#开源协议"><img src="https://img.shields.io/badge/Apache--2.0%20OR%20MIT-356083" alt="Apache-2.0 OR MIT" /></a>
</p>

<p align="center">
  <a href="#项目优势">项目优势</a> ·
  <a href="#快速开始">快速开始</a> ·
  <a href="#系统架构">系统架构</a> ·
  <a href="#性能对比与基准图表">性能实测</a> ·
  <a href="README.md">English</a>
</p>

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/assets/orders-zh.png" />
  <img src="docs/assets/orders-zh.gif" width="100%" alt="订单日报的任务依赖图、甘特图和三渠道汇总表。load_orders 在第二次尝试时成功。" />
</picture>

<p align="center">
  首次读取模拟超时，重试成功后，两个任务并行统计 120 笔订单的数量和销售额。<br />
  <a href="examples/orders.py">示例代码</a> · <a href="docs/assets/orders-zh.gif">录屏（15 秒）</a> · <a href="https://baiguangmei.github.io/rustflow/zh/demo">在线体验</a>
</p>

## 项目优势

- **按部署选择算力。** 短任务可以交给 CPU 工作池，密集计算可以合并成批交给 GPU 工作池。即使两个 Worker 上报同一张卡，共用数据库的实例也只会发放一份[整卡租约](docs/gpu.md)。[查看 CPU 与 GPU 实测](#cpu-与-gpu-worker-实测)
- **中断后复用已有结果。** 用[检查点和持久化步骤](docs/durable-execution.md)保存进度，重试时复用已确认的结果。对于执行结果未知的操作，先核对再用 `rustflow run resume` 恢复。
- **等待期间释放 Worker 槽位。** 部署的流程设置 `suspend_on_wait=True` 后，可以等待[定时器、外部信号或人工审批](docs/durable-waits.md)，再用同一运行 ID 继续执行。在工作台的「等待中心」或用 `rustflow wait list --kind approval` 查看待办。
- **按运行结果构建任务图。** 用[动态 DAG](docs/dynamic-dag.md)根据上游结果选择分支、展开并行任务或执行有上限的循环。不同阶段可以导出 [Mermaid 快照](docs/dynamic-dag.md#diagram-snapshots)。

## 快速开始

### 启动服务

从 [v0.12.6 发布页](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.12.6) 下载对应平台的命令行工具压缩包和 Python wheel。压缩包内置 Web 工作台和 SQLite，安装 wheel 需要 Python 3.11 或更新版本。

<details>
<summary>Linux、macOS 和 Windows 下载链接及 SHA-256 校验文件</summary>

| 平台 | 命令行工具及工作台 | Python SDK |
| --- | --- | --- |
| Linux x86_64 | [tar.gz](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-x86_64-unknown-linux-gnu.tar.gz) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-x86_64-unknown-linux-gnu.tar.gz.sha256) | [wheel](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-manylinux_2_28_x86_64.whl) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-manylinux_2_28_x86_64.whl.sha256) |
| macOS arm64 | [tar.gz](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-aarch64-apple-darwin.tar.gz) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-aarch64-apple-darwin.tar.gz.sha256) | [wheel](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-macosx_11_0_arm64.whl) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-macosx_11_0_arm64.whl.sha256) |
| Windows x64 | [ZIP](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-x86_64-pc-windows-msvc.zip) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-x86_64-pc-windows-msvc.zip.sha256) | [wheel](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-win_amd64.whl) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-win_amd64.whl.sha256) |

[安装指南](https://baiguangmei.github.io/rustflow/zh/guide/quickstart)提供校验文件、配置 PATH 和从源码构建的命令。

</details>

把压缩包解压到可写目录，进入该目录后启动服务。

```sh
./rustflow server start
```

Windows PowerShell 用户运行 `.\rustflow.exe server start`。打开[本地工作台](http://127.0.0.1:4200/)，保持服务运行。首次启动时，rustflow 会在当前目录创建 `rustflow.db`。

### 运行 Python 工作流

另开一个终端，进入 wheel 所在目录。以下命令适用于 Linux 和 macOS，请只下载本机对应的 wheel。

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install ./rustflow-0.12.6-cp311-abi3-*.whl
```

<details>
<summary>Windows PowerShell 安装命令</summary>

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install .\rustflow-0.12.6-cp311-abi3-win_amd64.whl
```

</details>

把下面的代码保存为 `sales.py`。三个渠道的销售额可以独立计算，工作流用 `.submit()` 提交任务，再用 `.result()` 取回结果并求和。

```python
from rustflow import flow, task


@task
def subtotal(orders, price):
    return orders * price


@flow
def daily_revenue():
    web = subtotal.submit(72, 25)
    app = subtotal.submit(36, 30)
    store = subtotal.submit(12, 45)
    return web.result() + app.result() + store.result()


print(daily_revenue())
```

运行 `python sales.py`，终端会输出 **3420**。在工作台的「运行记录」中打开 `daily_revenue-run`，即可查看三个任务。示例直接在当前 Python 进程里执行，无需另启 Worker。

要复现录屏，下载 [orders.py](examples/orders.py) 并运行 `python orders.py`。打开 `daily_orders-run`，在「产出物」中查看渠道日报。

## 系统架构

![SDK、工作台和 Webhook 共用一个端口。Worker 通过 gRPC 接收任务，服务端把状态写入数据库，通过消息代理分发实时事件。](docs/assets/architecture-zh.svg)

- 用 Cron、固定间隔或 RRULE **安排定时运行**。可以设置并发上限，指定服务恢复后补跑哪些任务。
- 用 **Webhook 触发工作流**。服务端在同一事务中保存事件、发件箱记录和自动化收件箱记录，提交后才返回 `202`。消息代理中断时，服务端仍能从数据库读取事件并执行规则。[事件投递与恢复](docs/event-recovery.md)
- 将工作流**分配给 Worker**。Worker 通过 gRPC 接收任务，以本地进程、Docker 容器或 Kubernetes Job 执行。部署多个服务端副本时，使用 PostgreSQL 和共享消息代理。[部署指南](docs/deployment.md) · [Helm 部署](deploy/helm/rustflow/)
- **调度原生 GPU 作业**。Process 和本机 Docker Worker 支持按型号和显存独占分配设备。用 `rustflow gpu list` 检查硬件，用 `rustflow gpu plan` 预览选卡。Worker 失联时，系统会保留已激活的租约，确认原作业退出后才能[安全回收设备](docs/gpu.md#recover-a-held-device-after-worker-loss)。

同一实例的工作区共享业务数据。需要数据隔离的团队应使用独立实例。

## 性能对比与基准图表

### CPU 与 GPU Worker 实测

**只做 1 次矩阵乘法，CPU 更快。每批做 8 次或 32 次，GPU 更快。** 每条工作流连续执行 32 次乘法时，从提交到确认完成的中位耗时从 Ryzen 9 9950X 的 **1,812.8 毫秒** 降至 GeForce RTX 5080 的 **669.9 毫秒**，缩短了 **63%**。

![rustflow v0.12.6 两类 Worker 的端到端耗时与计算耗时分布。单次乘法的端到端中位耗时为 CPU 474.9 毫秒、GPU 621.2 毫秒，每批 8 次时分别为 765.5 和 623.7 毫秒。](docs/assets/workers-0126-zh.svg)

实测使用 **v0.12.6** 正式版 CLI 和 Python SDK，在同一台 Windows 主机上通过两个 Process 工作池运行同一条工作流，数据库为 PostgreSQL 17。每次运行都启动新的 Python 进程，用 MKL（16 线程）或 cuBLAS 计算相同的 3,072 × 3,072 FP32 矩阵乘法。rustflow 负责预留 GPU、按 UUID 绑定进程并在进程退出后释放设备。240 条计时工作流全部通过，测试结束后没有残留 GPU 租约。

<details>
<summary>查看空载对照和各批次耗时（毫秒）</summary>

每组预热 2 次，正式测量 30 次。总耗时包含进程启动、数据传输和查询完成状态的时间。计算耗时覆盖第一次调用到整批计算结束，GPU 端等待设备同步完成。空载组保留调度和进程启动步骤，不调用计算库。

<!-- workers:v0.12.6 -->

| 每批乘法次数 | CPU 总耗时 P50 / P95 | GPU 总耗时 P50 / P95 | CPU 计算 P50 | GPU 计算 P50 |
| --- | ---: | ---: | ---: | ---: |
| 空载 | 197.4 / 230.2 | 229.9 / 254.8 | — | — |
| 1 | 474.9 / 575.7 | 621.2 / 677.6 | 48.6 | 145.6 |
| 8 | 765.5 / 798.1 | 623.7 / 652.2 | 347.8 | 156.4 |
| 32 | 1,812.8 / 1,905.7 | 669.9 / 779.7 | 1,384.0 | 193.4 |

客户端每次只提交一条工作流。结果包含应用和计算库的开销，仅适用于这组硬件与负载，不能据此单独衡量调度器开销或推算集群吞吐量。

</details>

[复现实验](benchmarks/workers/README.md) · [逐次耗时与结果摘要](docs/performance/0.12.6-workers/runs.json) · [GPU 配置指南](docs/gpu.md)

### 五个工作流平台的订单处理实测（rustflow v0.6.6）

五个平台在同一台 Linux Docker 主机上依次运行，分别使用全新的 PostgreSQL 17 数据库。每个平台执行 **1,008 条工作流**，每条工作流用 5 个相互依赖的 Python 任务处理 1,000 笔合成订单。共计 5,040 条计时工作流全部通过结果摘要校验，数据库中的工作流和任务完成数均符合预期。

![五个平台在 1、4、16 并发下的吞吐量，以及 16 并发下从提交到确认完成的耗时分布](docs/assets/order-etl-066.svg)

16 并发下，Windmill 和 rustflow 的吞吐量分别为 **41.36** 和 **39.32 条工作流/秒**，P95 耗时分别为 **439** 和 **534 毫秒**。Airflow、Dagster 和 Prefect 的三轮吞吐量范围有重叠。[纯 Python 串行基线](docs/performance/0.6.6-scale/summary.csv)执行相同业务逻辑，单批耗时中位数为 2.72 毫秒。

每个平台的服务和 Worker 共用 8 个逻辑核，数据库与压测客户端分别使用另外 4 核和 2 核。调度方式、任务间的数据传递和状态轮询都会影响结果，不能据此推算多节点集群容量。

<details>
<summary>查看各并发级别的吞吐量、延迟和图表说明</summary>

<!-- scale:services -->

| 平台 | 1 并发（条/秒） | 4 并发（条/秒） | 16 并发（条/秒） | 16 并发 P50（毫秒） | 16 并发 P95（毫秒） |
|---|---:|---:|---:|---:|---:|
| Windmill 1.924.2 | 3.33 | 12.63 | 41.36 | 422.8 | 438.9 |
| rustflow 0.6.6 | 3.19 | 10.89 | 39.32 | 418.5 | 533.6 |
| Apache Airflow 3.4.1 | 0.66 | 2.27 | 3.90 | 4,084.2 | 5,053.5 |
| Dagster 1.13.35 | 0.72 | 2.51 | 3.84 | 4,063.1 | 5,392.5 |
| Prefect 3.10.0 | 0.55 | 1.89 | 3.83 | 4,107.4 | 4,964.7 |

左图的点表示三轮吞吐量中位数，误差线表示最小值到最大值。右图包含每个平台在 16 并发下的全部 720 条记录，耗时覆盖提交、排队、执行及确认完成。客户端每隔 100 毫秒查询一次状态，因此部分样本呈带状分布。

</details>

<details>
<summary>rustflow v0.6.6 的 SQLite、PostgreSQL 与 gRPC 压力测试</summary>

![七组固定负载下 SQLite WAL 与 PostgreSQL 17 的耗时中位数和三轮范围](docs/assets/storage-stress-066.svg)

Windows 上的原生基准使用 release 构建，分别连接本地 SQLite 文件和 Docker 中的 PostgreSQL。在 PostgreSQL 上，128 个并发客户端每秒认领 **17,888** 条运行。另一组 gRPC 测试用 64 并发执行 1,000 条双任务工作流，客户端全部完成用时 **8.68 秒**，从开始到后台投递全部排空共用 **17.13 秒**。

</details>

<details>
<summary>查看状态转换与调度计算微基准</summary>

![13 项纯内存计算的样本分布和均值的 95% 自助法置信区间](docs/assets/hotpaths-066.svg)

每项包含 100 个 Criterion 样本，耗时不含数据库读写和网络通信。

</details>

[详细结果与适用范围](docs/benchmarks.md) · [原始数据](docs/performance/0.6.6-scale/) · [复现命令](benchmarks/scale/README.md)

## 文档

- [在线文档](https://baiguangmei.github.io/rustflow/zh/) · [Python SDK](https://baiguangmei.github.io/rustflow/zh/guide/sdk-python) · [Rust SDK 与 CLI](https://baiguangmei.github.io/rustflow/zh/guide/sdk-rust-cli) · [API 参考](docs/api.md)
- [架构设计](docs/architecture.md) · [Docker Compose](docker-compose.yml) · [健康探针](docs/api.md#probe-behavior) · [故障演练与稳定性测试](docs/soak.md)
- [变更日志](CHANGELOG.md) · [贡献指南](CONTRIBUTING.md) · [反馈问题](https://github.com/BAIGUANGMEI/rustflow/issues)

## 开源协议

可选择 [Apache-2.0](LICENSE-APACHE) 或 [MIT](LICENSE-MIT) 协议使用本项目。
