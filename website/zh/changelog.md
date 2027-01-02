# 更新日志

以下内容与仓库根目录 `CHANGELOG.md` 保持一致。

## [0.12.6] — 2027-01-02

### GPU 租约回收与真机验证
- 使用 `rustflow db reconcile-gpu` 预览遗留租约。确认原进程退出后，管理员可按认领版本回收设备并记录原因。使用单张 RTX 5080 在 SQLite 和 PostgreSQL 17 上验证 CUDA 计算、双 Worker 竞争、取消、异常退出和 Worker 失联恢复。

## [0.12.5] — 2027-01-02

### GPU 资源工作台
- 在工作池编辑器配置整卡需求。在中英文管理界面查看显存、利用率、温度、功耗与调度原因，从设备租约打开运行详情。Worker 列表不再返回注册会话标识。

## [0.12.4] — 2027-01-02

### 原生 GPU 作业执行
- Process 和 Docker Worker 启动前复核设备，按物理 UUID 绑定并在确认退出后回收租约。新增两个驱动的可选 CUDA 真机校验。

## [0.12.3] — 2027-01-02

### 显存感知的 GPU 调度
- 按型号、单卡容量和剩余显存选择满足要求的最小规格，排除已被占用的卡。`rustflow gpu plan` 可预览本机选卡结果。普通 Worker 在候选筛选时跳过 GPU 池。

## [0.12.2] — 2027-01-02

### GPU 整卡独占与持久化租约
- 工作池可声明整卡需求。SQLite 与 PostgreSQL 在认领事务中整组预留设备，拦截重复分配。未启动的失效分配自动回收，已启动的租约需确认退出。执行绑定将在后续版本接入。

## [0.12.1] — 2027-01-02

### GPU Worker 设备监控
- Process 和本机 Docker Worker 可用 `--gpu` 开启 NVML 监控。两种数据库均校验会话，采集失败时清空设备列表。

## [0.12.0] — 2027-01-02

### 原生 NVIDIA 设备发现
- 新增 `rustflow gpu list`，按需调用 NVML 读取物理 GPU 标识、显存与可用的遥测信息。CPU 工作流无需安装显卡驱动。

## [0.11.6] — 2027-01-02

### 移动端运行记录和键盘操作
- 手机上分行展示运行字段，放大触控区域。弹窗支持焦点循环和关闭后返回，耗时图支持键盘查看，界面响应减少动态效果偏好。命令面板和全局弹窗按需加载，新增使用临时数据库验证筛选、日志和断点恢复的浏览器测试。

## [0.11.5] — 2027-01-02

### Worker 和运维视图
- 按状态、名称或 ID 过滤 Worker，从队列直接查看运行，按需展开作业模板。操作员可从总览进入等待收件箱，全局管理员还能查看待投递和死信计数，无需加载任务明细。

## [0.11.4] — 2027-01-02

### 并行任务图和时间线
- 可折叠任务键和上游依赖相同的四个及以上已完成任务。甘特图支持搜索、按耗时优先排序和键盘打开日志，排队任务不再显示虚构的耗时条。

## [0.11.3] — 2027-01-02

### 失败诊断与断点恢复
- 运行详情显示失败任务并可直接查询对应日志。按需浏览检查点的步骤名、版本和时间。符合条件的部署运行失败或崩溃后，可确认发起独立的恢复运行，沿用服务端校验。

## [0.11.2] — 2027-01-02

### 跨页检索与分享
- 运行列表和命令面板支持跨页查找运行、流程、部署名称及运行和执行 ID。链接保留筛选、分组和分页信息，切换工作区时清除原选择。

## [0.11.1] — 2027-01-02

### 运行趋势和状态联动
- 总览按创建时间统计 SQLite 和 PostgreSQL 中整个时间段的运行，点击状态可查看同一范围的记录。成功率仅计入完成、失败和崩溃，耗时图展示最近 18 次运行。

## [0.11.0] — 2027-01-02

### 更宽松的管理界面
- 统一放大按钮、字号、表格行高与控件间距。手机上可展开筛选，任务图默认纵向布局。运行列表、图表和任务详情中的状态随语言切换。

## [0.10.6] — 2027-01-01

### 唤醒恢复与发布验证
- 提供最近一次成功扫描的时间，按页汇总写入失败日志。用两个后台副本验证 PostgreSQL 整页拒写后的恢复，在发布包中校验等待中心和监控指标，并更新中英文操作指南。

## [0.10.5] — 2027-01-01

### 运行详情与等待记录查询
- 在运行详情中就地查看和处理挂起的等待，按执行 ID 和等待键查询已结束记录及处理人、请求 ID。修正已暂停运行的状态和时间展示。

## [0.10.4] — 2027-01-01

### 等待操作确认与安全重试
- 支持在工作台确认审批、拒绝、发送 JSON 信号及取消等待。提交前核对执行 ID 与等待键，响应丢失时复用原请求 ID 重试，发生冲突后刷新最终结果。

## [0.10.3] — 2027-01-01

### 工作台等待中心
- 在中英文工作台按类型筛选审批、信号和计时器，分页查看待办、截止时间和阻塞数量。仅在操作员打开单条详情时读取请求内容，支持手机布局。

## [0.10.2] — 2027-01-01

### 探针限时与故障恢复验证
- 存储探测限时两秒，健康快照不可用时 /healthz 返回 503，/livez 保持独立。采集失败时继续暴露进程指标，并通过 rustflow_collector_up 标识缺失的数据。CI 加入 PostgreSQL 阻塞与恢复测试。

## [0.10.1] — 2027-01-01

### 等待积压与唤醒诊断
- 新增等待摘要接口与 Prometheus 指标，按类别统计待办数量和最长等待时间，区分可恢复与部署阻塞的运行，单独记录调度成功、版本冲突和失败。

## [0.10.0] — 2027-01-01

### 避免等待恢复被前排故障阻塞
- PostgreSQL 和 SQLite 按索引分页，每轮最多扫描四页。即使前排运行持续失败，后续运行也能被扫描，回到起点后重试，并通过版本检查保护已取消的运行。

## [0.9.6] — 2027-01-01

### 审批唤醒验证与动态 DAG 图
- 新增 `to_mermaid()` 动态流程图导出，补全等待接口的 OpenAPI 定义。以两个 API 副本共享 PostgreSQL 验证并发审批只唤醒一次，并在各平台发布前验证等待和信号重试。

## [0.9.5] — 2027-01-01

### 取消等待与迟到信号
- 支持在命令行、Python 和 HTTP 中以认证身份取消等待并记录原因。已完成或过期的等待不能被改写，迟到信号不会重新启动已取消的运行。

## [0.9.4] — 2027-01-01

### 待办列表与操作员命令行
- 分页查看等待中的记录，列表不含审批内容与信号数据。`rustflow wait` 支持查看详情、发送信号和提交审批决定。

## [0.9.3] — 2027-01-01

### 部署流程挂起与唤醒
- 通过 `suspend_on_wait=True` 在等待期间释放 Worker 槽位。计时结束、信号送达或审批完成后，后台服务校验路由与运行版本，在同一运行 ID 上恢复。

## [0.9.2] — 2027-01-01

### 人工审批
- 支持发起审批、设置期限、通过或拒绝。要求已认证的操作员或管理员提交决定，服务端记录身份、时间和备注。Python 分别处理拒绝和超时。

## [0.9.1] — 2027-01-01

### 外部信号
- 新增可选截止时间的持久化信号等待。并发投递只接受一个结果，同一请求重试可以读取原值。支持同步与异步等待。

## [0.9.0] — 2027-01-01

### 持久化计时器
- 在 SQLite 和 PostgreSQL 中按逻辑执行保存计时器。进程和服务端重启后沿用原截止时间，支持操作员 API 与同步、异步 Python 调用。

## [0.8.6] — 2027-01-01

### 动态 DAG 规模与故障恢复验证
- 节点完成后释放出边内存，增加百万节点调度基准、SDK 与 CLI 端到端压测、SQLite 与 PostgreSQL 中途崩溃恢复演练，并在跨平台发布流程验证动态执行与结果复用。

## [0.8.5] — 2027-01-01

### 动态 DAG 持久化与恢复
- `DAG(durable=...)` 可校验各阶段定义，复用已确认的节点结果与循环决策。结果不明时暂停，可以按循环轮次、映射位置或归约分组核对后继续。

## [0.8.4] — 2027-01-01

### DAG 子工作流生命周期
- `DAG.subflow` 支持同步与异步子工作流，记录父任务和根运行、隔离运行上下文并传播失败。修复 SQLite 内存库空闲回收及获取连接时取消检查可能导致的状态丢失。

## [0.8.3] — 2027-01-01

### 运行时展开与树形归约
- 在图级并发上限内将列表结果展开为任务，按输入顺序分组归约。相邻映射和归约层只记录对应位置的依赖，避免生成全连接边。

## [0.8.2] — 2027-01-01

### 有界循环执行
- DAG.loop 将迭代展开为有上下游关系的独立任务，支持零次执行和迭代上限。修复 v0.8.1 源码中 rrweb-cssom 的锁文件版本，恢复前端全新安装。

## [0.8.1] — 2027-01-01

### 条件分支与动态路由
- 支持按布尔值或字符串选择任务，未选中的任务不提交。汇合节点记录所选任务的真实运行标识。

## [0.8.0] — 2027-01-01

### 动态 DAG 调度
- Rust 调度器在执行前检查依赖和环。Python DAG 支持前向引用、限制并行提交量，以及根据已完成的结果追加节点。

## [0.7.6] — 2027-01-01

### 崩溃恢复验证
- 修复浮点数往返精度和多字节内容传输问题。在 SQLite 和 PostgreSQL 验证作业异常退出、服务端重启、结果核对和重复恢复。跨平台发布包加入检查点复用与冲突测试。

## [0.7.5] — 2027-01-01

### 部署运行恢复
- 支持对失败或崩溃的部署使用 run resume 恢复。保留原始参数与根运行标识，针对同一来源的并发请求复用一次恢复尝试。重新进入前需核对执行中断的步骤。

## [0.7.4] — 2027-01-01

### 检查点检查工具
- 新增按执行标识分页查询元数据的接口。命令行 checkpoint list 只列出步骤、版本和时间，checkpoint get 可显式读取指定结果。

## [0.7.3] — 2027-01-01

### 异步步骤恢复
- 支持用 run_async 并行执行异步步骤。取消时等待在途写入完成，中断且结果未知的步骤保留待核对状态。

## [0.7.2] — 2027-01-01

### 可恢复的 Python 步骤
- 执行前记录意图，重新进入时核对输入并复用已提交结果。对结果不明的步骤，须核实后按版本确认结果或允许重试。外部操作仍需幂等保护。

## [0.7.1] — 2027-01-01

### Python 检查点接口
- 使用 Checkpoints 跨运行保存和读取进度。拒绝有损 JSON 转换，明确区分检查点不存在、空值和版本冲突。

## [0.7.0] — 2027-01-01

### 持久化检查点存储
- SQLite 和 PostgreSQL 支持按版本原子写入 JSON 检查点，单个值上限为 1 MiB。读写接口要求操作员或管理员权限。升级时先由一个服务端应用迁移 22。

## [0.6.6] — 2027-01-01

### 稳定性与故障恢复验证
- 使用真实 Worker、Python SDK、PostgreSQL 和 Redis 重复发送同一业务键，持续核对任务结果、队列排空及实际时长，记录进度。
- 独立验证消息中断、调度副本接管及恢复，短时测试通过。72 小时长测在约 2 小时 12 分钟时提前停止，停前 794 个业务键对应 794 个已完成工作流，投递队列为空。实测范围见 docs/soak.md。

## [0.6.5] — 2027-01-01

### Helm 与 Kubernetes
- 新增服务端与可选 Kubernetes Worker 的 Helm Chart，支持命名空间权限、Secret 和健康探针。镜像从标签源码构建，部署时指定仓库。
- 增加真实集群 Job 创建、日志回传及清理验证，说明见 deploy/helm/rustflow。

## [0.6.4] — 2027-01-01

### 历史归档与日志保留
- db archive-runs 分页导出已结束运行，保留数据库运行记录。
- db archive-logs 按批导出旧日志。显式指定 --prune 才会在落盘及逐条核对后清理对应正文。迁移 21 保留日志 ID 以防重放。

## [0.6.3] — 2027-01-01

### 服务可观测性
- 接通 observability.otlp_endpoint，支持 OTLP/gRPC 批量导出及 W3C 父级追踪上下文。请求使用路由模板，省略原始网址和查询参数。
- Prometheus 新增 HTTP 和 gRPC 请求延迟直方图，计时截至返回响应头。

## [0.6.2] — 2027-01-01

### 调度器多副本协调
- 可在各 PostgreSQL 调度副本开启 scheduler.sharding，基于数据库时间刷新成员租约，按部署 ID 分摊计算。
- 成员变化时重建调度游标，交接期间由持久化计划键去重。迁移 20 仅用于 PostgreSQL，默认保持原调度行为。

## [0.6.1] — 2027-01-01

### 分布式 Worker 轮询
- 同一工作池的空闲流共享短时到期检查，收到通知后立即认领，保留会话校验和容量约束。
- 新增多进程 Worker 压测，核对注册、数据库负载、任务分配、失败上报及退出。

## [0.6.0] — 2027-01-01

### 百万级运行历史
- 在独立 PostgreSQL 17 数据库通过 HTTP 接口测试百万条运行记录，核对升级前后的排序、过滤、空页及深分页。
- 迁移 19 为运行历史、状态和部署查询增加稳定排序索引。升级前请备份并为建索引预留维护时间和磁盘空间。

## [0.5.6] — 2027-01-01

### 负载与性能回归验证
- 调度器按主连接池预算并行处理不同部署，最多同时评估 8 个。同一部署保持顺序执行。
- 新增集中到期基准，逐条核实计划键，重复执行同一轮调度检查重复创建。
- scripts/check_performance.py 支持独立 SQLite 和临时 PostgreSQL 17，覆盖调度、认领、分发、gRPC 和积压恢复，可对相同负载比较耗时中位数。
- CI 检查各套测试的计数和计时结果，实测数据及适用范围见 docs/benchmarks.md。

## [0.5.5] — 2027-01-01

### 投递积压恢复
- 按批读取并确认成功任务，失败项独立重试，过期的租约无法确认已重新分配的工作。
- 新增 backlog 基准，预先写入发布与自动化任务，核对事件 ID 和队列清空时间。

## [0.5.4] — 2027-01-01

### 任务认领与数据库连接池
- PostgreSQL 以页为单位提交认领结果和审计记录，保留任务优先级和并发控制。
- Prometheus 新增主连接池当前连接数、空闲连接数和上限。SQLite 展示写入池。

## [0.5.3] — 2027-01-01

### PostgreSQL 事件存储
- 分批写入事件和两条投递队列，验证跨批次冲突回滚与顺序。
- 第 18 个迁移为历史事件和资源查询增加索引，大表升级请预留维护时间。
- 基准可调整连接池及认领批大小，JSON 输出延迟样本数。

## [0.5.2] — 2027-01-01

### 自动化规则索引
- 按版本缓存已解析的规则，按事件名前缀筛选候选项，保留通配符和规则顺序，重叠匹配只评估一次。
- 第 17 个迁移记录规则变更。各个副本在后续事件处理时读取最新版本。

## [0.5.1] — 2027-01-01

### 调度器增量扫描
- 两种数据库按变更版本和到期任务读取部署，利用下一次唤醒时间跳过空闲部署。
- 冷启动或时钟回退会重建索引。手动任务和补偿调度继续生效，统计值为每轮实际评估数。
- 每个副本独立维护进度，应用第 16 个迁移前请备份数据库。

## [0.5.0] — 2027-01-01

### 后台服务与调度性能基准
- gRPC 基准启用调度、自动化及投递服务，单独记录排空队列用时。出现死信或超时会报错。
- 支持独立选择测试项目和设置部署、规则数量，验证空闲扫描后及时发现新部署。
- PostgreSQL 基准只接受空的临时数据库。复现步骤见 docs/benchmarks.md。

## [0.4.3] — 2027-01-01

### 事件可靠性验收
- 消息服务在启动时不可用，服务器仍能持久化并重试投递。取消信号订阅可重连，定时器初始化遇到临时存储故障会再次恢复。
- 增加 PostgreSQL 17、Redis 7、NATS JetStream 隔离演练，覆盖拒写、进程终止、确认丢失、真实租约到期和双副本重试，并验证修复部署后可重放原始动作。
- 优化手机端投递队列的显示，并补齐中文失败原因。
- 从 0.3.x 升级前请按恢复指南备份并停掉旧实例。入站请求应使用稳定幂等键，外部服务应配合去重。

## [0.4.2] — 2027-01-01

### 死信和恢复
- 在工作台的“事件 → 投递恢复”中查看消息发布、规则处理和动作队列，也可使用管理 API。
- 全局管理员可以核对后重新入队单条死信。重放记录操作人及原因，过期请求会被拒绝。外部动作重放前应核对实际结果。
- 健康检查和 Prometheus 提供积压量、最长等待时间和死信数。迁移前停止旧实例。

## [0.4.1] — 2027-01-01

### 自动化动作恢复
- 规则和定时触发器在同一个事务中写入有序动作快照，后台执行器可接管过期租约并单独重试失败动作。
- 创建工作流和出站 Webhook 使用稳定的幂等键。外部业务需要自行按键去重。
- 升级前停止旧服务。待执行快照含配置的 Webhook 请求头，请保护好数据库及备份。

## [0.4.0] — 2027-01-01

### 可靠事件投递
- Webhook 在一个事务中保存事件、消息投递和规则处理记录。可使用按入口隔离的 Idempotency-Key 重试，同键不同内容返回 409。
- 发布任务支持租约到期恢复。消息系统拒写期间仍能从数据库处理规则。工作流及任务状态更新与事件在同一事务中提交。
- 升级前备份并停止旧实例。历史事件不会自动重放，此版本的动作仍在内存中执行。

## [0.3.6] — 2027-01-01

### 事件投递诊断
- 投递失败时记录事件 ID，并增加 Prometheus 计数。/healthz 展示降级状态，/livez 检查进程存活，/readyz 检查存储和最近 30 秒的投递故障。
- 新增 PostgreSQL 与 Redis 联合故障测试及只读核对查询。此版本遇到发布失败仍需人工核对。

## [0.3.5] — 2027-01-01

### Worker 启动检查
- CLI Worker 先订阅取消信号，并确认任务仍处于领取时的 `Pending` 版本。启动被拒、检查失败或确认前控制流断开时，Worker 会跳过启动。
- SQLite 和 PostgreSQL 在同一次查询中核对工作池、任务归属、当前会话和待启动版本。同名 Worker 重新注册后，旧会话无法通过后续启动检查。
- 即使启动响应迟迟未返回，Worker 也能处理取消。旧任务不会替新任务确认取消。读取状态、建立订阅或上报带版本号的启动前状态变更遇到临时错误时，每项操作最多重试两次，共用 15 秒。启动事件不会自动重发。

### 升级
- 先升级所有服务端，再重启 CLI Worker。数据库结构与 v0.3.4 相同。现有 gRPC 客户端可省略新字段。使用 Rust 结构体字面量的调用方可设置 `ReportInfraEventRequest.expected_version` 为 `None` 来保留原有行为。
- 跳过启动后仍处于 `Pending` 的任务按回收超时配置处理。取消请求可能与驱动启动同时发生，涉及外部写入的任务应支持幂等执行。

## [0.3.4] — 2027-01-01

### 日志传输与存储
- SQLite 和 PostgreSQL 改为批量写入。使用相同 ID 重试 gRPC 请求时，已写入的日志保留原文，新日志继续入库，每个 ID 只触发一次实时通知。`accepted` 只统计收到响应的那次请求新增的记录。REST 写入和 gRPC 空 ID 仍会生成新 ID。
- Rust 和 Python SDK 关闭会话时分批排空日志。SDK 和 Worker 遇到临时错误时复用原 ID 重试。SDK 日志发送器按 UTF-8 字符边界拆分超长消息。队列已满或重试耗尽时仍可能丢失日志。
- 长连接收到少量日志也会在 100 毫秒后触发写入。服务端关机中断日志流时返回 `Unavailable`，便于客户端重试。PostgreSQL 将日志和 Worker 诊断文本中的空字节显示为 `␀`，避免进程失败后任务卡在等待状态。
- 历史和实时日志统一采用微秒精度的时间闭区间，`WARN` 和 `WARNING` 可以互相匹配。SSE 订阅可添加 `report_gaps=true` 接收缓冲区溢出提示。收到提示或重连后请重新查询历史并按 ID 合并。

### 升级
- 请先升级所有服务端，再重启 Worker 并更新 SDK。从 v0.3.3 升级无需迁移数据库。自定义存储后端若会跳过批次中的部分日志，需要实现 `insert_logs_returning_ids`，返回本次实际新增的 ID。

## [0.3.3] — 2026-12-31

### Worker 日志与取消
- Process 和 Docker 读取跨块输出时保留超长行的后半段、空行和完整的 UTF-8 字符。超长行按每段最多 64 KiB 拆分，每路输出另存最后 4 KiB 用于诊断。实时队列满时仍可能丢弃片段。
- 直接子进程退出后最多再读 500 毫秒输出，容器退出后最多再读 2 秒。后台进程继承管道不再无限拖延退出。Worker 最多等 5 秒发送剩余日志。Windows 改用可取消的管道，Unix 取消进程组无需外部 `kill` 命令。
- 创建 Docker 容器期间收到取消信号会跳过启动并按 ID 清理容器。启动请求挂起时也可以取消。CI 新增真实 Docker 容器测试。
- Docker 在启动容器前连接原始输出流，避免 `json-file` 跨记录时损坏字符。直接连接不可用时会退回日志接口，此时日志驱动可能已经替换部分字符。
- 关闭 Worker 时可中断挂起的注册或任务流连接。排空超时后，启动前中断的作业保持待执行状态，便于服务端回收。
- Kubernetes 在作业结束后转发最多 200 行、64 KiB 的合并日志。状态轮询和日志读取可被取消，重试与清理均有超时。测试使用真实客户端和内存模拟 API，尚未连接真实集群。

### 升级
- 请用新版 CLI 重启 Worker。从 v0.3.2 升级无需修改服务端、SDK 或数据库。需要在父进程退出后继续写日志的后台进程应重定向输出。Kubernetes Worker 除创建和删除 Job 外，还需能读取 `jobs/status`、列出 `pods` 并读取 `pods/log`。

## [0.3.2] — 2026-12-31

### 内嵌工作台加载优化
- 服务端在编译时预压缩工作台和 API 文档。支持 gzip 的客户端可以减少下载量。浏览器通过 ETag 确认入口文件是否更新，并复用文件名带内容哈希的脚本。
- 打开总览时无需加载其他 11 个页面或运行详情。任务依赖图和 Markdown 渲染器只在有对应内容时加载。使用 Cargo 编译仍无需 Node、外部 CDN 或独立静态服务器。
- 升级后旧标签页加载脚本失败时，导航仍可使用，用户可以手动重新加载页面。各平台的发版测试会检查 CLI 内嵌资源的 gzip 响应和条件请求。

### 升级说明
- 从 v0.3.1 升级无需迁移数据库或更新 SDK 和 Worker。更新服务端后刷新工作台。请将 `/`、`/docs` 和所有 `/assets/*` 请求转发到同一版本，并保留 `Vary: Accept-Encoding`、`ETag` 与 `If-None-Match`。只有文件名带哈希的脚本可以长期缓存。

## [0.3.1] — 2026-12-31

### 工作台计数与分页
- 概览统计全部工作池、在线 Worker 和启用规则。SQLite 与 PostgreSQL 通过一条查询提供完整总数和前 5 个池的预览，接口为 `GET /api/v1/overview`。请求失败可重试。
- 工作池选择器使用 `GET /api/v1/work-pools?summary=true` 读取所有分页，省去作业模板。默认查询仍返回完整配置。部署编辑器只查询所选池的队列。
- 管理页每页显示 5 个池或 20 条自动化规则，只轮询当前页的 Worker 与队列。命令面板按完整名称直接打开工作池，Flow、Deployment 与 Block 的共享查询统一取前 200 条。
- 窄屏保留页面标题和常用操作。手机上的时区、自动刷新、语言与主题设置移至导航侧栏。

### 升级
- 相比 v0.3.0 没有新增数据库迁移。请先更新全部服务端，再刷新内嵌工作台。使用接口路径白名单的代理需允许新的概览接口，沿用项目原有鉴权。从 v0.2.x 升级时请同时遵循 v0.3.0 的 SDK 和 Worker 升级说明。

## [0.3.0] — 2026-12-31

### 部署下载
- HTTP 和 S3 拉取步骤可保存并执行 `max_bytes` 和 `max_files`。请填写正整数，每步上限为 104,857,600 字节、10,000 个条目，省略时采用上限。压缩包目录也计入条目，S3 前缀跨页累计，解压另有 512 MiB 上限。
- API 和 Python SDK 在保存前检查来源。设置自定义限制后，Python 会先访问 `GET /openapi.json`，写入后再核对返回字段。反向代理需开放此公开接口。私网 HTTP 访问由 Worker 端配置，`allow_private_network=True` 仅用于本地直接执行。
- S3 目录同步分块写入磁盘，自动关闭响应及 SDK 创建的客户端，遇到缺失或重复的分页令牌时停止。HTTP 和 S3 压缩包超过 4 MiB 时使用临时磁盘空间。每个文件成功写入后才替换。直接调用时，后续文件失败不会回滚先前已写入的文件。

### 工作台
- 可视化表单和 JSON 编辑器都会检查来源与限制。JSON 输入错误时可恢复上次有效列表。Block 候选按类型筛选，保存实际名称。请检查此前选中的名称是否带有多余的类型前缀。
- 手动关闭通知、移出队列、切换工作区或卸载页面时，相关计时器会被清除。

### 升级
- 先升级全部服务端，再更新注册环境和各 Worker 中的 Python SDK。重启 Worker 和常驻进程，重新注册受影响的部署，核实已保存的限制。旧服务端会丢弃这些字段，旧执行器也可能忽略限制。相较 v0.2.5 无新增数据库迁移。
- Rust 源码中，原有 `PullStep::HttpArchive` 和 `PullStep::S3Pull` 构造表达式需增加 `max_bytes: None, max_files: None`。模式匹配不读取新字段时可使用 `..`。已序列化的旧步骤仍可读取。

## [0.2.5] — 2026-12-31

### 工作池与队列
- 工作池和队列列表支持用 `?name=` 精确查询。创建时传入 `if_not_exists: true` 可保留已有配置。普通更新仍会覆盖设置。
- Python 注册部署前会去除名称两端的空白，按名称查询目标。即使注册与管理员写入同时发生，SQLite 和 PostgreSQL 也会保留管理员设置的模板、暂停状态、优先级和并发限制。

### 部署执行
- 当源码与旧字节码缓存记录的文件大小、修改秒数相同时，Python 仍会读取本地入口和辅助模块的最新源码。
- Python 在注册前检查部署选项和 `serve()` 运行限制。两种数据库均拒绝空白部署名、工作池名、池类型和格式错误的模板或参数定义。
- 即使未设置参数定义，运行参数也必须是 JSON 对象。非法参数不会再因 `cancel_old` 策略而取消正在执行的任务。

### 升级
- 先升级全部服务端，再更新 SDK 和 Worker，重启 `flow.serve()` 进程。旧服务端会忽略 `if_not_exists`，分页兼容逻辑无法防止并发覆盖。请复核此前可能被重置的配置。相较 v0.2.4 无新增数据库迁移。
- 有并发写入的自定义存储后端应原子实现 `WorkPoolRepo::get_or_create_work_pool` 和 `WorkQueueRepo::get_or_create_work_queue`。

## [0.2.4] — 2026-12-31

### 调度正确性
- SQLite 和 PostgreSQL 会在启用部署前逐条校验实际使用的规则。更新失败时保留原版本，未完成的规则可以暂停保存。
- `POST /api/v1/schedules/preview` 支持可选的 RFC 3339 字段 `default_anchor`。编辑已有部署时传入 `created_at`，可保留原触发时间和过期状态。显式指定的间隔起点或 RRULE 开始日期优先。
- 工作台保留多行 RRULE，取消已过期的预览请求，阻止提交空白规则和非整数间隔。删除规则需明确移除对应行。

### 即将触发与补跑
- 最近触发列表会检索全部已启用的定时部署，修复只检查最新 500 个部署导致的漏报。服务端仅保留所需数量的最早时间，同一部署的重合规则合并为一条。
- 固定间隔及 UTC、`Etc/` 固定时区的简单 RRULE 可直接定位目标时间范围。其他时区的简单规则在步长至少一分钟且没有 `COUNT` 时可跳过历史周期，时钟变化仍交给原调度库处理。
- 复杂 RRULE、当地时间下小于一分钟或带次数限制的规则仍按步扫描。即使语法正确，超过 50,000 步也可能计算失败。

### 升级
- 先升级服务端，再刷新工作台。旧规则报错时请先检查规则再启用。相较 v0.2.3 无新增数据库迁移。
- Rust 调用方可继续使用 `rustflow_services::schedule`。复制工作区或打包源码时需包含新增的 `rustflow-schedule` crate。

## [0.2.3] — 2026-12-31

### 流程注册
- Python 运行、部署和 `serve`、Rust 默认运行、工作台留空标签时均保留已有标签和更新时间。SQLite 和 PostgreSQL 对已注册的流程只读查询，并发首次注册也不会覆盖显式写入的标签。
- 省略 HTTP `labels` 或 gRPC `labels_json` 即可保留标签。传入 JSON 对象会整体替换，传入 `{}` 会清空。gRPC 会去除流程名与命名空间两端的空白，拒绝空名称和空命名空间，要求标签与运行参数为 JSON 对象。

### 幂等性与重试
- 使用幂等键重试时，Rust `FlowRunner` 可以接续相符且尚未启动的记录，避免重复执行业务代码。gRPC 会拒绝空白键和流程、调度归属或参数不匹配的重试。
- 创建流程运行时提供幂等键，SDK 可在响应丢失后自动重试。未提供幂等键的流程创建、任务创建及租约申请会直接返回传输错误。操作可能已提交，再次尝试前请检查已有记录或已用并发名额。

### 升级
- 先升级所有服务端，再升级 SDK 和 Worker。刷新工作台并重启常驻客户端。旧客户端仍可能显式发送 `{}`。本次更新无法恢复之前已清空的标签。相对 v0.2.2 无新增数据库迁移。
- 支持并发写入的自定义存储应覆盖 `FlowRepo::get_or_create_flow`，在插入冲突时保留已有数据。

## [0.2.2] — 2026-12-31

### 部署执行
- `execute_entrypoint()` 现在用指定工作目录导入模块和打开相对路径，结束后恢复本地模块与搜索路径。支持类中的静态方法和包内相对导入。同一进程先后执行同名模块时，后一次会加载当前部署的代码。
- 需要拉取代码的部署默认推断相对入口。远端目录结构不同时请显式指定入口。SDK 会在注册前检查调度间隔、并发上限等参数。

### 流程参数
- 流程与子流程的历史记录包含显式传入的位置参数。执行器和 `flow.serve()` 支持仅限位置的参数，并用数组传入 `*args`。
- 枚举与 Pydantic v2 模型按 JSON 格式传输。嵌套、递归和同名模型分别保留自己的定义。枚举或模型转换失败时，业务函数不会执行。

### 调度与升级
- 服务端同时接受 `rrule` 和旧拼写 `r_rule`，HTTP 响应使用 `rrule`，数据库保持原格式。相较 v0.2.1 无新增迁移。
- 先升级服务端，再更新 Python SDK 和 Worker，重启 `flow.serve()` 并重新注册部署以更新入口和参数定义。由于 Python 线程共享工作目录和导入状态，同一解释器中的 `execute_entrypoint()` 直接调用按顺序执行。并行运行不同目录的代码时请使用进程 Worker。

## [0.2.1] — 2026-12-31

### 调度与重试
- `catch_up_all` 达到单轮扫描上限后会在下一轮继续。即使已有超过 10,240 个连续调度记录，后面的缺失任务也能得到补跑。修改部署、将窗口向前移动或重启调度器后会重新检查。
- SQLite 与 PostgreSQL 能区分首次写入和幂等重试。多个调度器并发执行时，只有成功插入任务的一方计入创建数量。并发 gRPC 重试和 HTTP 补跑会返回同一任务，避免重复发布创建事件和增加指标。
- 手动触发、定时调度和自动化会先保存替代任务，再取消旧任务。重试、刚被领取和延期执行的任务受到保护，过期的取消决策不会误伤这些任务。

### 数据库性能
- 普通排队不再查询活跃任务。`cancel_new` 通过索引检查容量，`cancel_old` 只读取可取消的旧任务 ID 与版本。
- 在 Windows 本地调试构建、SQLite、500 个活跃任务且每个任务参数为 4 KiB 的条件下，普通排队请求的中位耗时从 19.55 毫秒降至 1.26 毫秒。该结果仅代表使用 HTTP 长连接进行的单接口对比。

### 升级说明
相较 v0.2.0 无新增数据库迁移。先升级所有服务端。从 v0.1.x 升级时，随后更新 SDK 和 Worker，最后重启 `flow.serve()`。自定义存储后端应原子实现 `FlowRunRepo::create_flow_run_with_outcome` 来识别并发写入，默认实现只能识别顺序重试。

## [0.2.0] — 2026-12-31

### Worker 任务分发
- Python `flow.serve()` 改用新增的 `PollDeploymentWork` 接口。SQLite 与 PostgreSQL 在领取事务内检查部署、Worker 会话和剩余容量。多个部署共用工作池时，每个托管流程只领取自己的任务。
- 每批轮询只读取一次各部署的代码配置。读取失败的任务以 `AwaitingDeployment` 名称回到队列，30 秒后可重试。其他就绪任务可继续执行，逾期判断仍使用原定时间。
- Worker 启动执行器时只解析一次部署的相对工作目录，保留用户显式配置的环境变量。

### Python 运行
- 领取到无效参数或参数转换失败时，SDK 会在执行用户代码前报告错误。执行器拒绝不合法的参数和拉取步骤 JSON。显式传入 `--pull-steps '[]'` 可覆盖环境变量中的拉取步骤。
- Windows、Linux 和 macOS 发版测试会使用实际安装的 CLI 和 wheel 在共享工作池内验证部署隔离。

### 升级说明
请**先升级所有服务端**，再升级 Python SDK 和 Worker。共享工作池前，请重启原有的 `flow.serve()` 进程。旧服务端不支持 `PollDeploymentWork` 时，新 SDK 会停止托管。原有 `PollWork` 和 `StreamWork` 客户端仍可领取整个池内的任务。自定义 gRPC 服务端需实现新接口，自定义存储后端需在 `FlowRunRepo::claim_work` 中实现部署筛选。相比 v0.1.4 不需要新增数据库迁移。

## [0.1.4] — 2026-12-31

### 部署参数
- 工作台和交互文档使用同一套校验逻辑，与 Rust 服务端共用 25 组测试数据，覆盖嵌套对象、本地引用、Unicode 字符串、数字边界及数组重复项。
- 触发表单可以区分省略参数、显式传入 `false` 和 `null`。Python SDK 不再把 `Any | None` 限制为只能传入空值。
- 工作台对引用链的每一层只解析一次。服务端一次遍历完成数组去重，首次超出校验步数限制时即停止处理。

### 定时运行
- SQLite 和 PostgreSQL 会在启用或更新定时部署前检查默认参数。校验失败时保留原有配置。手动部署和暂停中的草稿允许稍后补齐参数。
- 调度器在创建未来运行、补回遗漏运行或取消已有运行前，先检查旧部署的参数。

### 升级说明
相较 v0.1.3 无新增数据库迁移。请检查已启用的定时部署的默认参数。校验不通过时，调度器会记录错误并跳过该部署，修正后可恢复。升级 SDK 后，重新注册受影响的 Python 流程以更新已保存的参数定义。

## [0.1.3] — 2026-12-31

### Python 任务执行
- 流程退出时等待已提交的依赖链完成，即使流程失败，也保留收尾期间的任务日志。深层依赖失败或取消时，下游任务会收到对应结果，不再因递归回调超限而挂起。
- 异步取消会等待已提交的原生状态变更返回，再按实际版本释放租约并结束运行。同步和异步任务在等待重试或并发名额时均可响应服务端取消。
- `@task` 和 `@flow` 均支持省略括号。`.serve()` 使用运行时选择的工作区。三个平台的发布检查加入了单线程同步与异步混合任务链。

### 结果存储与部署参数
- 缓存缺失或损坏时返回 `CachedResult` 引用。合法的 JSON 空值和字符串 `"DELAY"` 会按原值返回。
- S3 读取限定在配置的存储桶和前缀内，支持包含特殊字符的对象键，并会关闭响应流。
- 无效的重试和并发参数会在定义任务时报错。Python 参数即使允许空值，在未声明默认值时仍为必填项。

### 工作台切换工作区
- 重新连接时清空已展开的变量值、编辑草稿和选中项。此前切换到另一个工作区后，同名变量可能仍然显示上一个工作区的值。
- 取消旧连接中未完成的请求。延迟返回的响应不会在新工作区重新弹出登录框，也不会让批量取消操作在新工作区继续执行。

### 升级说明
相较 v0.1.2 无新增数据库迁移。更新服务端后请刷新已打开的工作台页面。升级 Python wheel，重启工作进程，并通过 `.deploy()` 或 `.serve()` 刷新部署参数定义。允许省略的可空参数请显式写出默认值，如 `label: str | None = None`。

## [0.1.2] — 2026-12-31

### 重试与自动化
- 自动化队列中的 256 个任务位置全部占用时，等待空位接收动作后再确认消息，避免已经记入去重表的触发丢失动作。
- 流程和任务从 `AwaitingRetry` 恢复时，即使客户端没有再次传入尝试次数，也会延续计数、递增退避时间，并在达到重试上限后停止。
- 记录进程事件、处理崩溃或取消报告前校验运行归属。旧客户端仍可仅携带所属 Worker ID 上报。

### 数据库性能与并发
- 有效租约通过一条条件更新完成续租。乱序到达的续租请求不会缩短有效期，两种数据库均按精确时长检查边界。
- PostgreSQL 通过一条查询按顺序获取队列和部署锁，并在读取候选任务时同步读取限额。遇到新限额的锁竞争时，认领方可以跳过受阻队列，继续处理其他任务。
- 发布前在 Linux、macOS、Windows 上用打包后的 CLI 和 Python Wheel 联合执行一个带重试的流程。

### 升级说明
相对 v0.1.1 没有新增数据库迁移。提供重试参数时，请使用整数。`attempt` 范围为 1 至 2147483647，`max_retries` 范围为 0 至 2147483646，均包含端点。参数无效时服务端拒绝变更状态。

## [0.1.1] — 2026-12-31

### Worker 与调度
- 同一 Worker 的并发工作流连接共享容量上限。SQLite 和 PostgreSQL 在认领事务中检查工作池归属、暂停状态和 Worker 会话。
- 改由数据库按队列和部署汇总活跃运行数，避免每轮认领都向调度器传输所有活跃记录。
- 修复错失调度补偿、调度冲突、未启动运行的取消和孤儿任务重试上限问题。已被替换的 Worker 会话无法继续认领任务。

### 事件、SDK 与 Web 界面
- Redis 和 NATS 消费者显式确认消息。规则处理失败时允许重投，同一消息匹配的其他规则仍可执行。
- 两种内置数据库都在同一事务内更新主动触发计时器和事件去重记录。各条规则独立清理过期记录。
- 修复工作区传递、Python 任务提交和断线重连问题。改进工作区校验、密钥脱敏、SSE 刷新和 Windows 下内嵌界面构建的一致性。

### 从 v0.1.0 升级
先备份数据库并停止旧服务，再使用新版二进制执行 `rustflow db migrate --config rustflow.toml`，应用 0009–0011 迁移。迁移器兼容旧版 Windows 换行符，仍会拒绝内容被修改的 SQL。建议同步升级服务端、Worker 和 Python SDK，以启用会话跟踪。下载对应平台的压缩包和 Wheel 后，请用配套的 `.sha256` 文件校验。

## [0.1.0] — 2026-12-31

### M11 — 重启韧性、展示时区、运行阶段分组、Radix UI 原语与全栈审计加固
- **错失补偿与逾期过期（`0008` 迁移）**：新增 `MisfirePolicy`（`skip` | `catch_up_latest` | `catch_up_all`）、`catchup_window_secs`、`late_run_expiration_secs` 及 `[scheduler]` 配置（`poll_interval_secs`、`lookahead_secs`、`max_runs_per_deployment`、`default_catchup_window_secs`、`default_late_run_expiration_secs`）。
- **Worker 会话追踪、孤儿任务恢复与优雅排空**：新增 `workers.session_id`、`flow_runs.worker_id` / `worker_session_id`、`[reaper]` 恢复策略（`startup_grace_secs`、`pending_timeout_secs`、`orphan_pending_action`、`orphan_running_action`、`max_orphan_requeues`）、`StreamWork` 背压重入队、Worker `--drain-timeout-secs` 优雅关机（`draining` / `offline` 状态）及 `m11_resilience_recovery` 集成测试。
- **Web UI 时区切换、运行阶段与 Radix UI 原语**：新增全局展示时区切换器（`Local` / `UTC` / IANA 时区）、`Active` / `Upcoming` / `Past` 运行阶段徽章与分组视图（含实时倒计时）、部署错失/过期策略配置与 `draining` Worker 状态徽章，并将表单下拉与开关升级为 Radix UI 原语（`@radix-ui/react-select`、`@radix-ui/react-switch`）。
- **全栈审计加固**：修复 SQLite/PostgreSQL 存储、核心服务、服务端鉴权/SSE、Worker（Process/Docker/K8s）驱动、Python SDK（`pull_steps`、ResultStore、日志桥接、任务取消）与 Web UI 的多项边界缺陷。

### M10 — 现代化内嵌 React 19 + TypeScript + Vite + Tailwind 工作台升级
- **前端工程架构（`web/`）**：用模块化 **React 19 + TypeScript + Vite 6 + Tailwind CSS v4 + TanStack Query v5 + `@xyflow/react`** SPA 替换原 4,433 行单文件 JS 原型，经确定性单包构建（`scripts/sync-embedded.mjs`）同步至零 CDN 内嵌资源（`crates/rustflow-server/src/ui/{index.html,app.css,app.js}`，保留 `docs.html`）。纯 `cargo build` 无需 Node。
- **调度辅助端点与测试**：新增 `GET /api/v1/deployments/upcoming` 与 `POST /api/v1/schedules/preview`（已纳入 OpenAPI 3.1.0），通过 `m10_webui_api` 验证（含 Basic Auth SSE）。
- **12 个视图、交互式 DAG 与可视化构建器**：按视图按需拉取（`keepPreviousData`）、`fetch()` SSE 流（支持 `Bearer` / `Basic` / `X-Rustflow-Workspace` 请求头）、编译期完备校验的全量 EN/ZH i18n、亮暗双主题、`Ctrl/Cmd+K` 全局命令面板、总览时间窗口吞吐与即将触发调度、Flow Runs 多维筛选与批量取消、`@xyflow/react` 交互式 DAG（缩放/平移/全屏/`LR`/`TB`/血缘高亮）、Follow Tail 日志台、安全 GFM Markdown 产出物（`marked` + `DOMPurify`）、顶层 **Artifacts 画廊**、可视化 **`Pull Steps`** 与 **`Automations`** 构建器、未来 5 次调度时间实时预览及 Open / Bearer / Basic Auth 弹窗。
- **测试与 CI**：新增 Vitest 测试集（`dagLayout`、`sse`、`schemaForm`、`markdown`、`components`）与 `.github/workflows/ci.yml` 中的 `web-ui` 任务；刷新 `webui-dashboard.png` 与 `webui-inspector.png`。

### M9 — Phase 2.2 动态代码分发 `pull_steps` 与 Phase 2.3 Worker 实时 `stdout`/`stderr` 日志流
- **内核、`0007` 迁移、Proto 与 API**：新增 `PullStep` 枚举（`git_clone` / `s3_pull` / `http_archive` / `set_working_directory`）、`WorkAssignment.pull_steps_json`、OpenAPI `PullStep` Schema 与 `RUSTFLOW_PULL_STEPS` 环境变量注入。
- **Worker 实时流式日志**：在 `ProcessDriver` 与 `DockerDriver` 实现 `InfraDriver::execute_with_logs`，`RustflowWorker` 通过 `OrchestrationService::StreamLogs` 按行批量上报（`worker.process` / `worker.docker`，`stdout` → `INFO`，`stderr` → `ERROR`），并在终态上报前排空剩余日志缓冲。
- **Python `pull_steps` 执行器**：新增 `rustflow/pull.py`（`git_clone_step`、`s3_pull_step`、`http_archive_step`、`set_working_directory_step`、`execute_pull_steps`），支持 `SecretCredential` 注入与脱敏、`S3Bucket`/`AwsCredentials` 对接、Zip Slip / 软链 / 工作区越界防护及 `--pull-steps` CLI 参数。

### M8 — Python 闭环（`deploy()`、`python -m rustflow execute`、原子并发 `serve()` 与取消联动）
- **内核、`0006` 迁移与 Proto**：`Deployment` / `UpsertDeployment` 与 `WorkAssignment` 新增可选 `entrypoint` 和 `working_dir` 字段。
- **控制面与 Worker**：新增 `POST /api/v1/flows`；Worker 订阅 `SubscribeSignals` 在收到取消信号时强杀运行中子进程，并妥善处理 `process_cancelled` / `Cancelling` → `Cancelled` 竞态。
- **SDK 与 Python Runner**：PyO3 新增 `NativeWorkerClient`；新增 `rustflow/runner.py`（`RustflowLogHandler`、兼容 Windows 路径的 `parse_entrypoint` 与参数反序列化）、`python -m rustflow execute`、免常驻 `flow.deploy(...)` 及基于原子 `PollWork` 的并发 `flow.serve(...)`。

### M7 — P2 安全治理、Artifacts、DAG 拓扑、实时日志、强类型 Blocks 与 CLI
- **内核、Proto 与双引擎存储（`0005` 迁移）**：新增 `task_runs.upstream_task_run_ids(_json)`（含 Proto 字段与 SQLite/PostgreSQL）、`artifacts`、`block_types`、`blocks`、`workspaces`（默认内置 `default`）、`api_keys`（SHA-256 哈希）、`audit_logs`、`LogRepo::query_logs`（转义 `LIKE`）与 `AutomationRepo::delete_automation`，均已纳入一致性测试套件。
- **服务端 `LogHub`、RBAC、Basic Auth 与治理**：新增广播式 `LogHub` + `GET/POST /api/v1/logs` + 实时 SSE `GET /api/v1/logs/stream`；升级 `ApiAuth` 支持 `Admin`/`Operator`/`Viewer` RBAC、静态 `scoped_keys`、HTTP `basic_auth`、动态 DB `api_keys`（`rf_*`）、`X-Rustflow-Workspace` 隔离与自动 `audit_logs` 记录，同时透明保留本地无鉴权 open-admin 模式。
- **Artifacts、强类型 Blocks 与自动化删除**：内置 6 种 Block 类型（`secret-credential`、`postgres-connector`、`aws-credentials`、`slack-webhook`、`s3-bucket`、`http-webhook`），支持 Schema 校验、AES-256-GCM 敏感字段加密与响应脱敏；新增 `/api/v1/artifacts*`、`/api/v1/block-types`、`/api/v1/blocks*` 与 `DELETE /api/v1/automations/{id}`。
- **Python SDK 与管理 CLI**：`.submit()` 新增 `wait_for=` 与递归 `upstream_task_run_ids` 捕获；新增 `create_markdown_artifact` / `create_table_artifact` / `create_link_artifact` / `create_progress_artifact` / `list_artifacts`、强类型 `Block` 包装类（`SecretCredential`、`PostgresConnector`、`AwsCredentials`、`SlackWebhook`、`S3Bucket`），以及 CLI `profiles.json`、`--workspace`、`run logs --follow`、`artifact`、`block`、`automation`、`auth`、`audit`、`profile` 子命令。
- **Web UI Workbench**：新增全局 **Logs**（`#logs`）、**Blocks**（`#blocks`）与 **Access & Audit**（`#access`）视图；运行抽屉新增 **Gantt / DAG** SVG 拓扑切换、**Artifacts** 渲染器、按任务筛选的实时 SSE 日志流及 Auth 弹窗中的 Workspace 选择器。

### M6 — P1 调度、工作队列与运行时治理对齐
- **Work Queues 工作队列**：新增 `work_queues` 表（`0004` SQLite/PostgreSQL 迁移）、`WorkQueueRepo`、`GET/POST /api/v1/work-pools/{id}/queues`、`GET/DELETE /api/v1/work-queues/{id}`、按优先级原子认领并自动跳过暂停或满载队列（零队头阻塞），以及 `work-queue` CLI 子命令。
- **令牌桶并发衰减**：在 SQLite 与 PostgreSQL `LeaseRepo` 中实现 `slot_decay_per_second` 小数级衰减及实时 `active_slots` 上报。
- **JSON Schema 参数校验**：新增零依赖 `rustflow_core::schema` 校验器（支持 `$defs`/`$ref`、`anyOf`/`oneOf`/`allOf`、`enum`/`const`、边界与 `additionalProperties`），在部署触发与补数时执行服务端强校验；升级 Python `build_parameter_schema` 与 Web UI 动态表单。
- **部署并发与多调度**：新增 `concurrency_limit`、`collision_strategy`（`enqueue` | `cancel_new` | `cancel_old`）、`schedules: Vec<Schedule>`、`DELETE /api/v1/deployments/{id}` 及对应 CLI 与 UI 支持。

### M5 — Prefect 核心体验对齐
- **存储与原子桶**：`0003` 迁移新增 `deployments.parameter_schema` 与 `variables` 表，以及消除多副本竞态的原子 SQL `increment_or_reset_reactive_bucket`。
- **安全与多活控制**：支持可选常量时间 API Key 鉴权（`server.api_keys`）、AES-256-GCM 静态密钥加密（`server.secret_key`）、`ServerRole`（`all` / `api` / `background` + `--role`）、跨节点取消中继与 `WorkPool.paused` 生效。
- **补数与变量 API**：`POST /api/v1/deployments/{id}/backfill`、`/api/v1/variables`、`root_flow_run_id` 筛选以及更新后的 OpenAPI 3.1.0 `/docs`。
- **Python SDK 升级**：`async def` `@flow`/`@task`、`.submit()` / `.map()`、子流谱系、`LocalResultStore` / `S3ResultStore`、变量读写函数、`build_parameter_schema` 与 `flow.serve(...)`。
- **管理 CLI 与 Workbench UI**：新增 `flow`、`run`、`deployment`、`work-pool`、`concurrency`、`variable` CLI 命令；升级 Web UI（API Key 输入、变量管理、Schema 动态表单、补数弹窗与子流钻取）。

### M4 — 生产加固、Kubernetes 驱动、基准测试与发布就绪
- `CancellationToken` 贯通 SSE 与 gRPC 长流实现优雅关机。
- 出站 HTTPS Webhook 支持 `rustls`（`ring` + `webpki-roots`）。
- 可选 `KubernetesDriver`（`--features kubernetes`，`kube 5.3` + `k8s-openapi 0.29`）。
- NATS JetStream 实机测试、`criterion` 微基准与 `rustflow-bench` CLI。
- 多阶段 `Dockerfile`、`docker-compose.yml`、双协议许可与 `.github/workflows/release.yml`。

### M3 — 事件总线、自动化、Web UI 与 Docker 驱动
- 可插拔 `EventBroker`（`InMemoryBroker`、`RedisStreamsBroker`、可选 `NatsBroker`）。
- `EventIngestor` 先落库后扇出、Reactive 滑窗规则、Proactive `DelayQueue` SLA 定时器（含重启恢复）。
- `EventService` gRPC、`POST /webhooks/{slug}`、SSE 流、Prometheus `/metrics`、零 CDN 内嵌 Web UI 与 `DockerDriver`（`bollard 0.22`）。

### M2 — 调度器、Worker 与 Python SDK
- Cron / 锚定 Interval / RFC 5545 RRule 调度器、`SchedulerService` 与 `LeaseReaperService`。
- Hybrid Push+Pull Worker、MiniJinja 模板渲染与 `ProcessDriver`。
- PyO3 0.30（`abi3-py311`）Python SDK（`@flow`、`@task`、`CachedResult`、`get_run_logger()`）。

### M1 — 编排规则管道、控制面与 Rust SDK
- 无 I/O 纯内存 `RulePipeline`（经 `proptest` 验证）。
- 单端口 Axum 0.8 + Tonic 0.14 (`h2c`) Server、CAS 状态转换与 `SignalHub` 实时取消流。
- `rustflow-sdk-core` 与 `rustflow-sdk-rust`。

### M0 — 工作区底座与双引擎存储
- Rust Edition 2024 Workspace（`unsafe_code = "forbid"`）、UUIDv7、`figment` 分层配置、`protoc-bin-vendored` 契约以及 SQLite WAL / PostgreSQL 双实现与一致性套件。
