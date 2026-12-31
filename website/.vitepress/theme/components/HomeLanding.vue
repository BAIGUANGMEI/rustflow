<script setup lang="ts">
import { computed, ref } from 'vue'
import { useData, withBase } from 'vitepress'
import ArchitectureDiagram from './ArchitectureDiagram.vue'
import BenchmarkShowcase from './BenchmarkShowcase.vue'

const { lang } = useData()
const isZh = computed(() => lang.value.startsWith('zh'))
const prefix = computed(() => (isZh.value ? '/zh' : ''))

type CodeTab = 'python' | 'rust' | 'cli' | 'docker'
const activeCodeTab = ref<CodeTab>('python')
const copied = ref(false)
const activeScreenshot = ref<'dashboard' | 'inspector'>('dashboard')

const codeSnippets: Record<CodeTab, { label: string; lang: string; code: string }> = {
  python: {
    label: 'Python SDK',
    lang: 'python',
    code: `from rustflow import flow, task, get_run_logger

@task(retries=2, retry_delay_seconds=0.5, cache_key="daily-v1")
def extract():
    get_run_logger().info("extracting 500 orders")
    return {"rows": 500}

@flow(name="daily-etl", namespace="analytics", api_url="http://127.0.0.1:4200")
def pipeline():
    return extract()

if __name__ == "__main__":
    print(pipeline())`,
  },
  rust: {
    label: 'Rust SDK',
    lang: 'rust',
    code: `use std::time::Duration;
use rustflow_sdk_rust::{ClientConfig, FlowOptions, FlowRunner, RustflowClient, TaskOptions};

let client = RustflowClient::connect(
    ClientConfig::new("http://127.0.0.1:4200"),
).await?;

let exec = FlowRunner::run(
    &client,
    FlowOptions::new("analytics", "daily-etl"),
    |ctx| async move {
        ctx.run_task(
            TaskOptions::new("extract").with_retries(2, Duration::from_millis(200)),
            |tctx| async move {
                tctx.log_info("extracting rows");
                Ok::<_, String>(500u32)
            },
        ).await
    },
).await?;`,
  },
  cli: {
    label: 'Single Binary CLI',
    lang: 'bash',
    code: `# Launch full control plane + SQLite WAL + embedded Web UI
cargo run -p rustflow-cli -- init-config --output rustflow.toml
cargo run -p rustflow-cli -- db migrate --config rustflow.toml
cargo run -p rustflow-cli -- server start --config rustflow.toml

# Web UI:      http://127.0.0.1:4200/
# API Docs:    http://127.0.0.1:4200/docs
# Metrics:     http://127.0.0.1:4200/metrics`,
  },
  docker: {
    label: 'Docker Compose',
    lang: 'bash',
    code: `# Production cluster: PostgreSQL 17 + Redis 7 + server + worker
docker compose --profile app up -d --build

# Optionally add NATS JetStream event broker
docker compose --profile nats up -d nats`,
  },
}

const kpis = computed(() => [
  {
    value: '174.6',
    unit: 'tasks/s',
    label: isZh.value ? '5 步 ETL 吞吐（Prefect 21.8×）' : '5-Step ETL (21.8× Prefect)',
  },
  {
    value: '576.8',
    unit: 'ms',
    label: isZh.value ? '控制面冷启动（快 14.8×）' : 'Cold Server Startup (14.8× faster)',
  },
  {
    value: '21.8',
    unit: 'MB',
    label: isZh.value ? '峰值 RSS 内存（低 11.4×）' : 'Peak Server RSS (11.4× lower)',
  },
  {
    value: '149',
    unit: 'ns',
    label: isZh.value ? '纯内存 RulePipeline 评估' : 'RulePipeline Hot Path',
  },
])

const features = computed(() => [
  {
    badge: 'Single Port',
    title: isZh.value ? '单二进制 · 单端口复用' : 'Single Binary, Single Port',
    desc: isZh.value
      ? '同一 TCP 端口同时承载 gRPC（h2c）、HTTP/JSON REST、SSE 实时流、Prometheus /metrics、OpenAPI /docs 与内嵌 Web UI。'
      : 'Serves gRPC (h2c), HTTP/JSON REST, SSE streams, Prometheus /metrics, OpenAPI /docs, and the embedded Web UI on one TCP port.',
  },
  {
    badge: 'Dual Storage',
    title: isZh.value ? 'SQLite WAL / PostgreSQL 17' : 'Dual Storage Engines',
    desc: isZh.value
      ? '本地采用单写池 + 并发只读池物理分离的 SQLite WAL；生产零改代码切换 PostgreSQL 17 与 FOR UPDATE SKIP LOCKED，15 个仓储 trait 共享 18 场景一致性套件。'
      : 'SQLite WAL (physical single-writer + read-only pool split) locally, or PostgreSQL 17 (FOR UPDATE SKIP LOCKED) in production—15 repository traits verified by an 18-scenario suite.',
  },
  {
    badge: 'Zero I/O',
    title: isZh.value ? '亚微秒纯内存 RulePipeline' : 'Sub-Microsecond RulePipeline',
    desc: isZh.value
      ? '终态保护、取消传播、缓存命中、并发闸门与指数退避重试完全 I/O 无关，经 proptest 属性测试验证，评估耗时 149–453 ns。'
      : 'Pure, I/O-free state pipeline enforcing terminal guards, cancel propagation, cache hits, concurrency gates, and exponential backoff—verified with proptest.',
  },
  {
    badge: 'Hybrid Workers',
    title: isZh.value ? 'Push + Pull 混合 Worker' : 'Hybrid Push + Pull Workers',
    desc: isZh.value
      ? 'WorkNotifyHub 实时推送 + 250ms 拉取兜底，MiniJinja 动态渲染模板，支持 Process、Docker 与 Kubernetes（--features kubernetes）驱动。'
      : 'Low-latency WorkNotifyHub push with 250 ms pull fallback, MiniJinja templates, and pluggable Process, Docker, and Kubernetes drivers.',
  },
  {
    badge: 'Event-Driven',
    title: isZh.value ? 'Reactive & Proactive 自动化' : 'Event-Driven Automations',
    desc: isZh.value
      ? 'EventIngestor 先落库后扇出至 InMemory / Redis / NATS；内置滑窗阈值规则与重启可恢复的 DelayQueue SLA 定时器。'
      : 'Durable-before-fanout EventIngestor on InMemory, Redis Streams, or NATS; sliding-window Reactive rules and crash-recoverable DelayQueue SLA timers.',
  },
  {
    badge: 'M5–M11 Parity',
    title: isZh.value ? '企业级治理、重启韧性与现代工作台' : 'Governance, Resilience & Modern Workbench',
    desc: isZh.value
      ? '覆盖 flow.deploy()、pull_steps、Worker 实时日志流、重启错失补偿与孤儿恢复、fail-closed 鉴权、Artifacts、强类型加密 Blocks、RBAC/审计日志、优先级队列、令牌桶衰减与 React 19 工作台。'
      : 'flow.deploy(), pull_steps, live worker log streaming, misfire catch-up & orphan recovery, fail-closed auth, Artifacts, encrypted Blocks, RBAC/Audit logs, priority queues, decay, and React 19 workbench.',
  },
])

const quickSteps = computed(() => [
  {
    num: '01',
    title: isZh.value ? '初始化并启动控制面' : 'Init & Start Control Plane',
    cmd: 'rustflow init-config --output rustflow.toml && rustflow db migrate && rustflow server start',
    desc: isZh.value
      ? '几秒内拉起 SQLite WAL 数据库、调度器、gRPC 服务与内嵌 Web 控制台（默认 127.0.0.1:4200）。'
      : 'Brings up SQLite WAL, scheduler, gRPC server, and embedded Web UI on 127.0.0.1:4200 in seconds.',
  },
  {
    num: '02',
    title: isZh.value ? '用 Python 或 Rust 编写 Flow' : 'Run Your First Flow',
    cmd: 'maturin develop && python my_flow.py',
    desc: isZh.value
      ? '使用 @flow / @task 装饰器或 Rust FlowRunner，获得重试退避、缓存、日志批处理与子流谱系。'
      : 'Write workflows with @flow / @task decorators or Rust FlowRunner for retries, caching, and log batching.',
  },
  {
    num: '03',
    title: isZh.value ? '按需扩展集群与 Worker' : 'Scale to Production Cluster',
    cmd: 'docker compose --profile app up -d --build',
    desc: isZh.value
      ? '通过 RUSTFLOW_* 环境变量一键切换至 PostgreSQL 17 + Redis/NATS，并启动 Docker 或 K8s Worker。'
      : 'Switch to PostgreSQL 17 + Redis/NATS via RUSTFLOW_* env vars and deploy Process, Docker, or K8s workers.',
  },
])

async function copyCode() {
  if (typeof navigator === 'undefined' || !navigator.clipboard) return
  try {
    await navigator.clipboard.writeText(codeSnippets[activeCodeTab.value].code)
    copied.value = true
    setTimeout(() => {
      copied.value = false
    }, 1800)
  } catch {
    copied.value = false
  }
}
</script>

<template>
  <div class="rf-page-shell landing-root">
    <!-- Hero -->
    <section class="hero-grid">
      <div class="hero-copy">
        <div class="hero-badges">
          <span class="rf-badge rf-badge-brand">v0.1.0 · Rust Edition 2024</span>
          <span class="rf-badge rf-badge-ok">unsafe_code = "forbid"</span>
          <span class="rf-badge rf-badge-neutral">Apache-2.0 OR MIT</span>
        </div>

        <h1 class="hero-title">
          <span class="hero-gradient">rustflow</span>
          <template v-if="isZh">
            <br />高性能动态工作流编排引擎
          </template>
          <template v-else>
            <br />Dynamic workflow orchestration built in Rust
          </template>
        </h1>

        <p class="hero-lead">
          <template v-if="isZh">
            汲取 Prefect 的代码优先开发体验，兼顾<strong>单二进制 + SQLite WAL 开箱即用</strong>与
            <strong>PostgreSQL + Redis/NATS 生产集群</strong>。核心状态机与并发控制下沉 Rust，Python 开发者通过 PyO3 享受原生
            <code>@flow</code> / <code>@task</code>。
          </template>
          <template v-else>
            Inspired by Prefect's code-first ergonomics—engineered for both
            <strong>single-binary SQLite out-of-the-box</strong> and
            <strong>PostgreSQL + Redis/NATS production clusters</strong>. State rules, leases, and
            log batching run in Rust; Python developers get GIL-releasing <code>@flow</code> /
            <code>@task</code> via PyO3.
          </template>
        </p>

        <div class="hero-actions">
          <a :href="withBase(`${prefix}/demo`)" class="rf-btn rf-btn-primary">
            {{ isZh ? '体验在线交互 Demo →' : 'Launch Interactive Demo →' }}
          </a>
          <a :href="withBase(`${prefix}/guide/quickstart`)" class="rf-btn">
            {{ isZh ? '快速开始指南' : 'Quickstart Guide' }}
          </a>
          <a
            href="https://github.com/BAIGUANGMEI/rustflow"
            target="_blank"
            rel="noopener"
            class="rf-btn"
          >
            GitHub
          </a>
        </div>

        <div class="kpi-strip">
          <div v-for="kpi in kpis" :key="kpi.label" class="kpi-card">
            <div class="kpi-value rf-tnum">
              {{ kpi.value }}<span class="kpi-unit">{{ kpi.unit }}</span>
            </div>
            <div class="kpi-label">{{ kpi.label }}</div>
          </div>
        </div>
      </div>

      <div class="hero-code-card rf-card">
        <div class="code-card-head">
          <div class="code-tabs" role="tablist">
            <button
              v-for="(snippet, key) in codeSnippets"
              :key="key"
              type="button"
              role="tab"
              :aria-selected="activeCodeTab === key"
              class="code-tab"
              :class="{ active: activeCodeTab === key }"
              @click="activeCodeTab = key as CodeTab"
            >
              {{ snippet.label }}
            </button>
          </div>
          <button type="button" class="rf-btn rf-btn-sm" @click="copyCode">
            {{ copied ? (isZh ? '已复制' : 'Copied') : (isZh ? '复制' : 'Copy') }}
          </button>
        </div>
        <pre class="hero-pre rf-mono"><code>{{ codeSnippets[activeCodeTab].code }}</code></pre>
        <div class="code-card-foot">
          <span class="rf-mono">127.0.0.1:4200</span>
          <span>
            {{ isZh ? '单一端口同时提供 gRPC (h2c) + REST + SSE + Web UI' : 'Single port: gRPC (h2c) + REST + SSE + Web UI' }}
          </span>
        </div>
      </div>
    </section>

    <!-- Embedded Web UI Preview -->
    <section class="rf-section">
      <div class="rf-section-head">
        <h2>{{ isZh ? '内置零 CDN 依赖的 React 19 工作台' : 'Embedded Zero-CDN React 19 Workbench' }}</h2>
        <p>
          {{ isZh
            ? '基于 React 19 + TS + Vite 6 + Tailwind v4 + @xyflow/react 构建并内嵌进单二进制（纯 cargo build 无需 Node），涵盖 12 个视图、Ctrl+K 命令面板、交互式 Task DAG、Pull Steps / Automations 可视化构建器、实时调度预览与 Basic/Bearer 双模认证。'
            : 'Built with React 19 + TS + Vite 6 + Tailwind v4 + @xyflow/react and embedded inside the single binary (pure cargo build needs no Node)—12 views, Ctrl+K palette, interactive Task DAG, visual Pull Steps & Automation builders, live schedule preview, and Basic/Bearer auth.' }}
        </p>
      </div>

      <div class="ui-preview-card rf-card">
        <div class="ui-browser-bar">
          <div class="browser-dots" aria-hidden="true">
            <span class="dot red" />
            <span class="dot yellow" />
            <span class="dot green" />
          </div>
          <div class="browser-url rf-mono">http://127.0.0.1:4200/</div>
          <div class="ui-switch-btns">
            <button
              type="button"
              class="rf-btn rf-btn-sm"
              :class="{ 'rf-btn-primary': activeScreenshot === 'dashboard' }"
              @click="activeScreenshot = 'dashboard'"
            >
              {{ isZh ? '总览仪表盘' : 'Overview Dashboard' }}
            </button>
            <button
              type="button"
              class="rf-btn rf-btn-sm"
              :class="{ 'rf-btn-primary': activeScreenshot === 'inspector' }"
              @click="activeScreenshot = 'inspector'"
            >
              {{ isZh ? '运行抽屉 & 交互式 DAG' : 'Run Inspector & Interactive DAG' }}
            </button>
          </div>
        </div>
        <div class="ui-screen-wrap">
          <img
            v-if="activeScreenshot === 'dashboard'"
            :src="withBase('/assets/webui-dashboard.png')"
            alt="rustflow embedded Web UI Overview dashboard"
            class="ui-screen-img"
          />
          <img
            v-else
            :src="withBase('/assets/webui-inspector.png')"
            alt="rustflow Slide-Over Run Inspector with Interactive Task DAG"
            class="ui-screen-img"
          />
        </div>
        <div class="ui-preview-foot">
          <span>
            {{ isZh
              ? '想直接动手体验 RulePipeline、并发衰减、Reactive/Proactive 自动化与 REST API？'
              : 'Want to try RulePipeline, token-bucket decay, automations, and REST APIs right in your browser?' }}
          </span>
          <a :href="withBase(`${prefix}/demo`)" class="rf-btn rf-btn-primary rf-btn-sm">
            {{ isZh ? '打开在线交互沙盒 →' : 'Open Interactive Sandbox →' }}
          </a>
        </div>
      </div>
    </section>

    <!-- Features Bento Grid -->
    <section class="rf-section">
      <div class="rf-section-head">
        <h2>{{ isZh ? '核心工程能力' : 'Core Capabilities' }}</h2>
        <p>
          {{ isZh
            ? '从本地开发到多活集群，覆盖动态工作流编排的核心链路与运维治理能力。'
            : 'Everything needed from zero-dependency local runs to horizontally scaled production orchestration.' }}
        </p>
      </div>

      <div class="bento-grid">
        <article v-for="feat in features" :key="feat.title" class="bento-card rf-card">
          <span class="rf-badge rf-badge-brand">{{ feat.badge }}</span>
          <h3>{{ feat.title }}</h3>
          <p>{{ feat.desc }}</p>
        </article>
      </div>
    </section>

    <!-- Architecture -->
    <section class="rf-section">
      <div class="rf-section-head">
        <h2>{{ isZh ? '交互式系统架构' : 'Interactive Architecture Explorer' }}</h2>
        <p>
          {{ isZh
            ? '点击任意层级组件，查看对应的 Rust crate、通信协议与关键设计职责。'
            : 'Inspect how clients, the single-port control plane, dual storage engines, and pluggable workers connect.' }}
        </p>
      </div>
      <ArchitectureDiagram />
    </section>

    <!-- Benchmarks -->
    <section class="rf-section">
      <div class="rf-section-head">
        <h2>{{ isZh ? '实测性能对比' : 'Measured Benchmarks' }}</h2>
        <p>
          {{ isZh
            ? '相同电商订单 ETL 业务代码与硬件环境下的端到端吞吐、冷启动、RSS 内存与微基准数据。'
            : 'Real-business ETL comparison against Prefect 3 and Dagster, SQLite vs PostgreSQL throughput, and Criterion micro-benchmarks.' }}
        </p>
      </div>
      <BenchmarkShowcase />
    </section>

    <!-- 3-Step Quickstart -->
    <section class="rf-section">
      <div class="rf-section-head">
        <h2>{{ isZh ? '三步启动你的工作流' : 'Up and Running in 3 Steps' }}</h2>
      </div>
      <div class="steps-grid">
        <div v-for="step in quickSteps" :key="step.num" class="step-card rf-card">
          <div class="step-num rf-mono">{{ step.num }}</div>
          <h3>{{ step.title }}</h3>
          <code class="step-cmd rf-mono">{{ step.cmd }}</code>
          <p>{{ step.desc }}</p>
        </div>
      </div>
    </section>

    <!-- Footer CTA -->
    <section class="rf-section">
      <div class="cta-banner rf-card">
        <div>
          <h3>{{ isZh ? '准备好深入探索 rustflow 了吗？' : 'Ready to explore rustflow?' }}</h3>
          <p>
            {{ isZh
              ? '浏览完整使用文档、REST/gRPC API 参考与更新日志，或直接在浏览器中运行交互式沙盒。'
              : 'Dive into the full guides, REST/gRPC API reference, and changelog—or experiment immediately in the browser sandbox.' }}
          </p>
        </div>
        <div class="cta-actions">
          <a :href="withBase(`${prefix}/demo`)" class="rf-btn rf-btn-primary">
            {{ isZh ? '在线交互 Demo' : 'Interactive Demo' }}
          </a>
          <a :href="withBase(`${prefix}/guide/getting-started`)" class="rf-btn">
            {{ isZh ? '阅读文档' : 'Read Docs' }}
          </a>
          <a :href="withBase(`${prefix}/api/reference`)" class="rf-btn">
            {{ isZh ? 'API 参考' : 'API Reference' }}
          </a>
          <a :href="withBase(`${prefix}/changelog`)" class="rf-btn">
            {{ isZh ? '更新日志' : 'Changelog' }}
          </a>
        </div>
      </div>
    </section>
  </div>
</template>

<style scoped>
.landing-root {
  padding-top: 36px;
}

.hero-grid {
  display: grid;
  grid-template-columns: minmax(0, 1.08fr) minmax(0, 1fr);
  gap: 32px;
  align-items: center;
  padding: 20px 0 12px;
}

@media (max-width: 980px) {
  .hero-grid {
    grid-template-columns: minmax(0, 1fr);
    gap: 24px;
  }
}

.hero-badges {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 18px;
}

.hero-title {
  margin: 0;
  font-size: clamp(32px, 4.4vw, 50px);
  font-weight: 800;
  line-height: 1.12;
  letter-spacing: -0.03em;
}

.hero-gradient {
  background: linear-gradient(120deg, #f97316, #fb923c 55%, #f59e0b);
  -webkit-background-clip: text;
  background-clip: text;
  color: transparent;
}

.hero-lead {
  margin: 18px 0 24px;
  font-size: 15.5px;
  line-height: 1.65;
  color: var(--rf-text-2);
  max-width: 600px;
}

.hero-actions {
  display: flex;
  flex-wrap: wrap;
  gap: 10px;
  margin-bottom: 26px;
}

.kpi-strip {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px;
}

@media (max-width: 640px) {
  .kpi-strip {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

.kpi-card {
  padding: 12px 13px;
  border-radius: 11px;
  border: 1px solid var(--rf-border);
  background: var(--rf-surface);
}

.kpi-value {
  font-size: 20px;
  font-weight: 800;
  letter-spacing: -0.02em;
  color: var(--rf-text);
  line-height: 1.2;
}

.kpi-unit {
  font-size: 11.5px;
  font-weight: 600;
  color: var(--vp-c-brand-1);
  margin-left: 3px;
}

.kpi-label {
  margin-top: 4px;
  font-size: 11px;
  color: var(--rf-text-muted);
  line-height: 1.35;
}

.hero-code-card {
  overflow: hidden;
  display: flex;
  flex-direction: column;
}

.code-card-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 10px 12px;
  background: var(--rf-surface-2);
  border-bottom: 1px solid var(--rf-border);
  flex-wrap: wrap;
}

.code-tabs {
  display: flex;
  gap: 4px;
  flex-wrap: wrap;
}

.code-tab {
  border: 1px solid transparent;
  background: transparent;
  color: var(--rf-text-2);
  padding: 5px 10px;
  border-radius: 7px;
  font-size: 12px;
  font-weight: 600;
  cursor: pointer;
}

.code-tab:hover {
  color: var(--rf-text);
  background: var(--rf-surface-hover);
}

.code-tab.active {
  color: var(--vp-c-brand-1);
  background: var(--vp-c-brand-soft);
  border-color: rgba(249, 115, 22, 0.3);
}

.hero-pre {
  margin: 0;
  padding: 18px 20px;
  background: var(--rf-console);
  color: #e2e8f0;
  font-size: 12.5px;
  line-height: 1.62;
  overflow-x: auto;
  min-height: 270px;
}

.code-card-foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
  padding: 9px 14px;
  background: var(--rf-surface-2);
  border-top: 1px solid var(--rf-border);
  font-size: 11.5px;
  color: var(--rf-text-muted);
}

.ui-preview-card {
  overflow: hidden;
}

.ui-browser-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 10px 14px;
  background: var(--rf-surface-2);
  border-bottom: 1px solid var(--rf-border);
  flex-wrap: wrap;
}

.browser-dots {
  display: flex;
  gap: 6px;
}

.dot {
  width: 10px;
  height: 10px;
  border-radius: 50%;
}

.dot.red { background: #f43f5e; }
.dot.yellow { background: #f59e0b; }
.dot.green { background: #10b981; }

.browser-url {
  font-size: 12px;
  padding: 3px 12px;
  border-radius: 6px;
  background: var(--rf-surface);
  border: 1px solid var(--rf-border);
  color: var(--rf-text-2);
}

.ui-switch-btns {
  display: flex;
  gap: 6px;
  flex-wrap: wrap;
}

.ui-screen-wrap {
  background: #080c14;
}

.ui-screen-img {
  width: 100%;
  display: block;
  border: none;
  border-radius: 0;
}

.ui-preview-foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
  padding: 12px 16px;
  border-top: 1px solid var(--rf-border);
  background: var(--rf-surface-2);
  font-size: 13px;
  color: var(--rf-text-2);
}

.bento-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 16px;
}

@media (max-width: 960px) {
  .bento-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

@media (max-width: 640px) {
  .bento-grid {
    grid-template-columns: minmax(0, 1fr);
  }
}

.bento-card {
  padding: 20px;
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: 10px;
  box-shadow: none;
}

.bento-card h3 {
  margin: 2px 0 0;
  font-size: 16px;
  font-weight: 700;
}

.bento-card p {
  margin: 0;
  font-size: 13.5px;
  color: var(--rf-text-2);
  line-height: 1.55;
}

.steps-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 16px;
}

@media (max-width: 860px) {
  .steps-grid {
    grid-template-columns: minmax(0, 1fr);
  }
}

.step-card {
  padding: 20px;
  box-shadow: none;
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.step-num {
  font-size: 12px;
  font-weight: 800;
  color: var(--vp-c-brand-1);
}

.step-card h3 {
  margin: 0;
  font-size: 16px;
  font-weight: 700;
}

.step-cmd {
  display: block;
  padding: 9px 11px;
  border-radius: 8px;
  background: var(--rf-console);
  color: #f8fafc;
  font-size: 11.5px;
  overflow-x: auto;
}

.step-card p {
  margin: 0;
  font-size: 13px;
  color: var(--rf-text-2);
  line-height: 1.55;
}

.cta-banner {
  padding: 28px 30px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 20px;
  flex-wrap: wrap;
  background: linear-gradient(135deg, rgba(249, 115, 22, 0.12), var(--rf-surface) 55%);
  border-color: rgba(249, 115, 22, 0.32);
}

.cta-banner h3 {
  margin: 0 0 6px;
  font-size: 21px;
  font-weight: 750;
}

.cta-banner p {
  margin: 0;
  font-size: 14px;
  color: var(--rf-text-2);
  max-width: 560px;
}

.cta-actions {
  display: flex;
  flex-wrap: wrap;
  gap: 9px;
}
</style>
