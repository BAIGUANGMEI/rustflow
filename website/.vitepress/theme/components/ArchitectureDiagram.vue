<script setup lang="ts">
import { computed, ref } from 'vue'
import { useData } from 'vitepress'
import enDiagram from '../../../../docs/assets/architecture-en.svg'
import zhDiagram from '../../../../docs/assets/architecture-zh.svg'

const { lang } = useData()
const isZh = computed(() => lang.value.startsWith('zh'))

interface ArchNode {
  id: string
  tier: 'clients' | 'server' | 'infra' | 'workers'
  label: string
  subtitle: string
  crates: string
  protocol: string
  summaryEn: string
  summaryZh: string
}

const nodes: ArchNode[] = [
  {
    id: 'python-sdk',
    tier: 'clients',
    label: 'Python SDK (PyO3)',
    subtitle: '@flow · @task · async',
    crates: 'rustflow-sdk-python, rustflow-sdk-core',
    protocol: 'gRPC (h2c) + GIL release',
    summaryEn: 'Native abi3-py311 PyO3 bindings with GIL-releasing RPCs, .submit(wait_for=) DAG lineage, Artifacts helpers, typed encrypted Blocks, ResultStore, and flow.serve().',
    summaryZh: '原生 abi3-py311 PyO3 绑定，RPC 自动释放 GIL，支持 .submit(wait_for=) DAG 谱系、Artifacts 产出物、强类型加密 Blocks、ResultStore 与 flow.serve()。',
  },
  {
    id: 'rust-sdk',
    tier: 'clients',
    label: 'Rust SDK & CLI',
    subtitle: 'FlowRunner · clap CLI',
    crates: 'rustflow-sdk-rust, rustflow-cli',
    protocol: 'gRPC (h2c) + HTTP/JSON',
    summaryEn: 'Async Rust SDK with LeaseGuard and LogBatcher; single binary CLI with profiles.json, --workspace, run logs --follow, artifact, block, automation, auth, and audit commands.',
    summaryZh: '异步 Rust SDK（内置 LeaseGuard 与 LogBatcher）；单二进制 CLI 支持 profiles.json、--workspace、run logs --follow 以及 artifact/block/automation/auth/audit 管理命令。',
  },
  {
    id: 'webhooks-ui',
    tier: 'clients',
    label: 'Webhooks & Web UI',
    subtitle: 'Zero-CDN Workbench',
    crates: 'rustflow-server/src/ui',
    protocol: 'HTTP/JSON + SSE',
    summaryEn: 'Embedded Workbench with Global Logs, Blocks, Access & Audit views, Gantt/DAG toggle, Artifacts renderer, /docs OpenAPI 3.1 explorer, and POST /webhooks/{slug}.',
    summaryZh: '内置零 CDN 工作台（含全局日志、Blocks、权限与审计视图、甘特图/DAG 拓扑切换、Artifacts 渲染、/docs 调试器）与 POST /webhooks/{slug}。',
  },
  {
    id: 'server-api',
    tier: 'server',
    label: 'Axum + Tonic Multiplexer',
    subtitle: 'Single TCP Port (:4200)',
    crates: 'rustflow-server, rustflow-proto',
    protocol: 'HTTP/1.1 + HTTP/2 (h2c)',
    summaryEn: 'Single-port gRPC, REST API, RBAC/Basic/Workspace auth with Audit middleware, broadcast LogHub (/api/v1/logs/stream), SSE, and Prometheus /metrics.',
    summaryZh: '单一端口承载 gRPC、REST API、RBAC/Basic/Workspace 鉴权与审计中间件、广播 LogHub (/api/v1/logs/stream)、SSE 与 Prometheus /metrics。',
  },
  {
    id: 'rule-pipeline',
    tier: 'server',
    label: 'RulePipeline',
    subtitle: 'In-memory rules',
    crates: 'rustflow-orchestration',
    protocol: 'In-memory (Zero I/O)',
    summaryEn: 'Evaluates TerminalStateGuard, CancellationPropagator, CacheLookup, ConcurrencyGate, and RetryPolicy deterministically—verified with proptest.',
    summaryZh: '无 I/O 纯内存顺序评估终态保护、取消传播、缓存短路、并发闸门与指数退避重试，经 proptest 属性测试验证。',
  },
  {
    id: 'scheduler-auto',
    tier: 'server',
    label: 'Scheduler & Automations',
    subtitle: 'DelayQueue · Reaper',
    crates: 'rustflow-schedule, rustflow-services, rustflow-events',
    protocol: 'CancellationToken drain',
    summaryEn: 'Cron/Interval/RRule scheduler, LeaseReaperService, sliding-window Reactive triggers, and DelayQueue Proactive SLA timers with crash recovery.',
    summaryZh: 'Cron/Interval/RRule 调度器、LeaseReaperService、滑窗 Reactive 阈值规则与支持重启恢复的 DelayQueue Proactive SLA 定时器。',
  },
  {
    id: 'dual-storage',
    tier: 'infra',
    label: 'Dual Storage Engine',
    subtitle: 'SQLite WAL / PG 17',
    crates: 'rustflow-storage',
    protocol: 'sqlx + sea-query',
    summaryEn: 'SQLite WAL separates the writer and concurrent readers. PostgreSQL uses SKIP LOCKED so multiple workers can claim runs concurrently.',
    summaryZh: 'SQLite WAL 分离写入和并发读取连接。PostgreSQL 使用 SKIP LOCKED 让多个 Worker 并发认领运行。',
  },
  {
    id: 'event-bus',
    tier: 'infra',
    label: 'Pluggable EventBus',
    subtitle: 'Memory · Redis · NATS',
    crates: 'rustflow-messaging',
    protocol: 'Persist-before-fanout',
    summaryEn: 'Transactional EventIngestor persists events before publishing to InMemory, Redis Streams consumer groups, or optional NATS JetStream durable pull consumers (--features nats).',
    summaryZh: 'EventIngestor 先落库后扇出至 InMemory、Redis Streams 消费组或可选 NATS JetStream 持久化拉取消费者（--features nats）。',
  },
  {
    id: 'worker-process',
    tier: 'workers',
    label: 'ProcessDriver',
    subtitle: 'Local subprocess',
    crates: 'rustflow-worker',
    protocol: 'Push + 250ms pull',
    summaryEn: 'Executes local OS subprocesses with MiniJinja template rendering, bounded stdout/stderr tail capture, and kill_on_drop safety.',
    summaryZh: '基于 MiniJinja 动态渲染执行本地子进程，支持有界 stdout/stderr 日志捕获与 kill_on_drop 安全回收。',
  },
  {
    id: 'worker-docker',
    tier: 'workers',
    label: 'DockerDriver',
    subtitle: 'Default feature',
    crates: 'rustflow-worker (bollard)',
    protocol: 'Container Engine API',
    summaryEn: 'Runs ephemeral containers via bollard with reliable log tailing, exit-code decoding, and forced container cleanup on finish or cancel.',
    summaryZh: '基于 bollard 拉起一次性容器，保证日志完整回收、非零退出码解析，以及完成或取消时的强制清理。',
  },
  {
    id: 'worker-k8s',
    tier: 'workers',
    label: 'KubernetesDriver',
    subtitle: '--features kubernetes',
    crates: 'rustflow-worker (kube)',
    protocol: 'Batch v1 Jobs API',
    summaryEn: 'Renders sanitized Job manifests with backoff_limit=0, namespace/service_account templates, pod log tailing, and background cleanup.',
    summaryZh: '生成规范化 Batch v1 Job 清单（backoff_limit=0），支持 namespace/service_account 模板渲染、Pod 日志追踪与后台清理。',
  },
]

const selectedId = ref<string>('rule-pipeline')
const activeNode = computed(() => nodes.find((n) => n.id === selectedId.value) ?? nodes[0])

const tiers = computed(() => [
  { key: 'clients', title: isZh.value ? '1. 客户端与事件源' : '1. Clients & Event Sources' },
  { key: 'server', title: isZh.value ? '2. rustflow-server 控制面（单端口 h2c）' : '2. rustflow-server Control Plane (Single-Port h2c)' },
  { key: 'infra', title: isZh.value ? '3. 存储与事件总线' : '3. Dual Storage & Event Bus' },
  { key: 'workers', title: isZh.value ? '4. Worker 执行层（Hybrid Push + Pull）' : '4. Workers (Hybrid Push + Pull)' },
] as const)

function nodesForTier(tier: ArchNode['tier']): ArchNode[] {
  return nodes.filter((n) => n.tier === tier)
}
</script>

<template>
  <a :href="isZh ? zhDiagram : enDiagram" target="_blank" rel="noopener">
    <img :src="isZh ? zhDiagram : enDiagram" width="1200" height="568"
      :alt="isZh ? '服务端在同一端口连接客户端与 Worker，分别管理持久化状态和实时事件。点击放大。' : 'Clients and workers share one port. The server stores state and distributes live events. Open the full-size diagram.'" />
  </a>
  <details>
    <summary>{{ isZh ? '按组件查看对应的 Rust 模块和协议' : 'Explore Rust crates and protocols by component' }}</summary>
    <div class="arch-root">
      <div class="arch-tiers">
        <div v-for="tier in tiers" :key="tier.key" class="arch-tier">
          <div class="arch-tier-label">{{ tier.title }}</div>
          <div class="arch-nodes" :class="`cols-${nodesForTier(tier.key).length}`">
            <button
              v-for="node in nodesForTier(tier.key)"
              :key="node.id"
              type="button"
              class="arch-node"
              :class="[`tier-${tier.key}`, { active: node.id === selectedId }]"
              :aria-pressed="node.id === selectedId"
              @click="selectedId = node.id"
            >
              <span class="arch-node-title">{{ node.label }}</span>
              <span class="arch-node-sub rf-mono">{{ node.subtitle }}</span>
            </button>
          </div>
        </div>
      </div>

      <div class="arch-inspector">
        <div class="arch-inspector-head">
          <div>
            <span class="rf-badge rf-badge-brand">{{ activeNode.protocol }}</span>
            <h3 class="arch-inspector-title">{{ activeNode.label }}</h3>
          </div>
          <code class="arch-crates rf-mono">{{ activeNode.crates }}</code>
        </div>
        <p class="arch-inspector-copy">
          {{ isZh ? activeNode.summaryZh : activeNode.summaryEn }}
        </p>
        <div class="arch-hint">
          {{ isZh ? '点击上方任意模块查看对应 crate、协议与设计职责。' : 'Click any node above to inspect its crates, protocols, and design role.' }}
        </div>
      </div>
    </div>
  </details>
</template>

<style scoped>
img { width: 100%; height: auto; }
summary { cursor: pointer; font-weight: 600; color: var(--vp-c-brand-1); }
.arch-root {
  padding-top: 16px;
  display: flex;
  flex-direction: column;
  gap: 18px;
}

.arch-tiers {
  display: flex;
  flex-direction: column;
  gap: 14px;
}

.arch-tier {
  border: 1px dashed var(--rf-border);
  border-radius: 12px;
  padding: 12px 14px 14px;
  background: var(--rf-surface-2);
}

.arch-tier-label {
  font-size: 11px;
  font-weight: 700;
  text-transform: uppercase;
  letter-spacing: 0.06em;
  color: var(--rf-text-muted);
  margin-bottom: 10px;
}

.arch-nodes {
  display: grid;
  gap: 10px;
}

.arch-nodes.cols-2 {
  grid-template-columns: repeat(2, minmax(0, 1fr));
}

.arch-nodes.cols-3 {
  grid-template-columns: repeat(3, minmax(0, 1fr));
}

@media (max-width: 768px) {
  .arch-nodes.cols-2,
  .arch-nodes.cols-3 {
    grid-template-columns: minmax(0, 1fr);
  }
}

.arch-node {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: 4px;
  padding: 12px 14px;
  border-radius: 10px;
  border: 1px solid var(--rf-border);
  background: var(--rf-surface);
  color: var(--rf-text);
  cursor: pointer;
  text-align: left;
  transition: border-color 0.14s ease, transform 0.14s ease, background 0.14s ease;
}

.arch-node:hover {
  border-color: var(--vp-c-brand-1);
  transform: translateY(-1px);
}

.arch-node.active {
  border-color: var(--vp-c-brand-1);
  background: var(--vp-c-brand-soft);
  box-shadow: 0 0 0 1px rgba(249, 115, 22, 0.3);
}

.arch-node-title {
  font-size: 13.5px;
  font-weight: 680;
}

.arch-node-sub {
  font-size: 11.5px;
  color: var(--rf-text-2);
}

.arch-inspector {
  border-radius: 12px;
  border: 1px solid var(--rf-border);
  background: var(--rf-bg);
  padding: 16px 18px;
}

.arch-inspector-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}

.arch-inspector-title {
  margin: 6px 0 0;
  font-size: 16px;
  font-weight: 700;
}

.arch-crates {
  font-size: 12px;
  padding: 4px 10px;
  border-radius: 7px;
  background: var(--rf-surface);
  border: 1px solid var(--rf-border);
  color: var(--rf-text-2);
}

.arch-inspector-copy {
  margin: 10px 0 8px;
  font-size: 13.5px;
  color: var(--rf-text-2);
  line-height: 1.55;
}

.arch-hint {
  font-size: 11.5px;
  color: var(--rf-text-muted);
}
</style>
