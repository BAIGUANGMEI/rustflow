# 项目概览

rustflow 是用 Rust 编写的开源工作流编排引擎。**工作流（Flow）** 是组织执行顺序的函数，**任务（Task）** 是可以单独重试、缓存和监控的步骤。

按[快速开始](/zh/guide/quickstart)运行第一个工作流，也可以先在浏览器里[体验演示](/zh/demo)。

## 编写工作流

- **[Python](/zh/guide/sdk-python)** 用 `@flow` 和 `@task` 标记函数，用 `.submit()` 并发执行彼此独立的任务。
- **[Rust](/zh/guide/sdk-rust-cli)** 用 `FlowRunner` 启动工作流，按任务设置重试策略或缓存键。

本地运行只需 SQLite。要定时执行，先注册部署，再启动同一工作池中的 Worker。Worker 可通过本地进程、Docker 容器或 Kubernetes Job 运行工作流。

## 内置控制台 {#workbench}

启动服务后打开 `http://127.0.0.1:4200/`，在总览中查看近期运行、即将触发的调度和 Worker 状态。

![近期运行和调度总览](/assets/webui-dashboard.png)

打开一条运行记录，可以查看任务依赖、对比各步骤耗时，并检查日志和结果。

![单次运行的任务依赖和详情](/assets/webui-inspector.png)

::: details 通过反向代理访问控制台

将 `/`、`/assets/*` 和 `/docs` 转发到相同版本的服务端。打开新页面、查看任务依赖图或显示 Markdown 时，工作台会按需加载脚本。如果升级前打开的标签页提示加载失败，请先保存尚未提交的修改，再重新加载该标签页。

服务端支持预压缩的 gzip 文件。请让代理遵循 `Vary: Accept-Encoding`，并透传 `ETag` 与 `If-None-Match`。只有文件名包含内容哈希的 `/assets/chunk-*.js` 可以长期缓存。每次访问时，HTML、`app.js` 和 `app.css` 都需要向服务端确认是否有更新。API、SSE 与 gRPC 应单独配置缓存策略。
:::

## 部署与恢复

多实例部署可选用 [PostgreSQL 搭配 Redis 或 NATS](/zh/guide/deployment#cluster)。多个调度副本可以分担调度工作，也可通过 Helm 部署 Worker。

重试 Webhook 请求时可以复用同一个 `Idempotency-Key`。收到 `202` 表示事件已持久化。要确认后续工作是否完成，请查看对应的运行记录。

进一步了解[系统架构](/zh/guide/architecture)、[API](/zh/api/reference)和[性能测试](/zh/guide/benchmarks)。
