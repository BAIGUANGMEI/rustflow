<script setup lang="ts">
import { computed, ref } from 'vue'
import { useData, withBase } from 'vitepress'

const { lang } = useData()
const isZh = computed(() => lang.value.startsWith('zh'))

type BenchTab = 'orchestrators' | 'storage' | 'hotpath'
const activeTab = ref<BenchTab>('orchestrators')
const viewMode = ref<'interactive' | 'svg'>('interactive')

const tabs = computed(() => [
  { key: 'orchestrators' as const, label: isZh.value ? 'vs Prefect 3 & Dagster' : 'vs Prefect 3 & Dagster' },
  { key: 'storage' as const, label: isZh.value ? 'SQLite WAL vs PostgreSQL 17' : 'SQLite WAL vs PostgreSQL 17' },
  { key: 'hotpath' as const, label: isZh.value ? 'Criterion 纯内存热路径' : 'Criterion Hot Path' },
])

interface BarSeries {
  label: string
  valueLabel: string
  pct: number
  color: string
}

interface BarGroup {
  title: string
  subtitle: string
  bars: BarSeries[]
}

const orchestratorGroups = computed<BarGroup[]>(() => [
  {
    title: isZh.value ? '5 步订单 ETL 吞吐量（越高越快）' : '5-Step Order ETL Throughput (higher is better)',
    subtitle: isZh.value ? '20 个顺序流 · 500 条 JSON 订单/流' : '20 sequential flows · 500 JSON orders/flow',
    bars: [
      { label: 'rustflow 0.1.0', valueLabel: '174.61 tasks/s', pct: 100, color: '#f97316' },
      { label: 'Prefect 3.9.9', valueLabel: '8.02 tasks/s (21.8× lower)', pct: 4.6, color: '#38bdf8' },
      { label: 'Dagster 1.13.35†', valueLabel: '2.16 tasks/s (80.8× lower)', pct: 1.4, color: '#a78bfa' },
    ],
  },
  {
    title: isZh.value ? '4 并发 ETL 吞吐量（越高越快）' : '4-Worker Concurrent ETL Throughput (higher is better)',
    subtitle: isZh.value ? '24 个流分布于 4 线程并发执行' : '24 flows across 4 concurrent threads',
    bars: [
      { label: 'rustflow 0.1.0', valueLabel: '344.34 tasks/s', pct: 100, color: '#f97316' },
      { label: 'Prefect 3.9.9', valueLabel: '6.22 tasks/s (55.4× lower)', pct: 1.9, color: '#38bdf8' },
      { label: 'Dagster 1.13.35†', valueLabel: '3.61 tasks/s (95.4× lower)', pct: 1.1, color: '#a78bfa' },
    ],
  },
  {
    title: isZh.value ? '服务端冷启动与峰值 RSS（越低越优）' : 'Cold Server Startup & Peak RSS (lower is better)',
    subtitle: isZh.value ? '独立控制面进程实测' : 'Measured on dedicated control-plane processes',
    bars: [
      { label: 'rustflow Startup', valueLabel: '576.8 ms', pct: 6.8, color: '#10b981' },
      { label: 'Prefect Startup', valueLabel: '8,509.6 ms (14.8× slower)', pct: 100, color: '#38bdf8' },
      { label: 'rustflow Peak RSS', valueLabel: '21.8 MB', pct: 8.8, color: '#f97316' },
      { label: 'Prefect Peak RSS', valueLabel: '248.5 MB (11.4× higher)', pct: 100, color: '#f43f5e' },
    ],
  },
])

const storageGroups = computed<BarGroup[]>(() => [
  {
    title: 'event_ingest_and_fanout',
    subtitle: isZh.value ? '事件/秒（batch=10, conc=1）' : 'events/sec (batch=10, conc=1)',
    bars: [
      { label: 'SQLite WAL', valueLabel: '6,380.3 ops/s (p50 0.25 ms)', pct: 100, color: '#f97316' },
      { label: 'PostgreSQL 17', valueLabel: '1,316.7 ops/s (p50 7.68 ms)', pct: 20.6, color: '#10b981' },
    ],
  },
  {
    title: 'concurrency_lease_contention',
    subtitle: isZh.value ? '并发=8, max_slots=4' : 'concurrency=8, max_slots=4',
    bars: [
      { label: 'SQLite WAL', valueLabel: '3,773.8 ops/s (p50 1.06 ms)', pct: 59.1, color: '#f97316' },
      { label: 'PostgreSQL 17', valueLabel: '260.8 ops/s (p50 30.40 ms)', pct: 4.1, color: '#10b981' },
    ],
  },
  {
    title: 'work_claiming_contention',
    subtitle: isZh.value ? '并发=8, 零重复认领' : 'concurrency=8, zero duplicate claims',
    bars: [
      { label: 'SQLite WAL', valueLabel: '3,176.0 ops/s (p50 1.41 ms)', pct: 49.8, color: '#f97316' },
      { label: 'PostgreSQL 17', valueLabel: '1,138.8 ops/s (p50 6.01 ms)', pct: 17.9, color: '#10b981' },
    ],
  },
  {
    title: 'flow_run_lifecycle & grpc_end_to_end',
    subtitle: isZh.value ? '完整 CAS 状态链与 gRPC 端到端' : 'Full CAS state transitions & gRPC E2E',
    bars: [
      { label: 'Lifecycle (SQLite)', valueLabel: '685.9 ops/s', pct: 68.6, color: '#f97316' },
      { label: 'Lifecycle (PG 17)', valueLabel: '318.6 ops/s', pct: 31.9, color: '#10b981' },
      { label: 'gRPC E2E (SQLite)', valueLabel: '122.9 ops/s', pct: 12.3, color: '#fb923c' },
      { label: 'gRPC E2E (PG 17)', valueLabel: '72.7 ops/s', pct: 7.3, color: '#34d399' },
    ],
  },
])

const hotpathGroups = computed<BarGroup[]>(() => [
  {
    title: isZh.value ? 'RulePipeline 纯内存评估延迟（ns，越低越快）' : 'RulePipeline Latency (ns, lower is better)',
    subtitle: isZh.value ? 'Criterion --quick · 约 2.2M–6.7M evals/s/core' : 'Criterion --quick · ~2.2M–6.7M evals/s/core',
    bars: [
      { label: 'parent_cancelled_abort', valueLabel: '149.26 ns', pct: 32.9, color: '#38bdf8' },
      { label: 'accept_pending_to_running', valueLabel: '156.60 ns', pct: 34.5, color: '#10b981' },
      { label: 'concurrency_gate_exhausted', valueLabel: '175.23 ns', pct: 38.7, color: '#f59e0b' },
      { label: 'cache_hit_short_circuit', valueLabel: '309.01 ns', pct: 68.2, color: '#a78bfa' },
      { label: 'retry_policy_reject', valueLabel: '453.29 ns', pct: 100, color: '#f97316' },
    ],
  },
  {
    title: isZh.value ? 'Schedule 调度器计算耗时（越低越快）' : 'Schedule Evaluator Latency (lower is better)',
    subtitle: isZh.value ? 'Cron / 锚定 Interval / RFC 5545 RRule' : 'Cron / Anchored Interval / RFC 5545 RRule',
    bars: [
      { label: 'interval_anchored_20_runs', valueLabel: '466.66 ns', pct: 5.6, color: '#10b981' },
      { label: 'cron_asia_shanghai_7_runs', valueLabel: '4.19 µs', pct: 50.5, color: '#38bdf8' },
      { label: 'cron_utc_20_runs', valueLabel: '6.64 µs', pct: 80.0, color: '#a78bfa' },
      { label: 'rrule_20_runs', valueLabel: '8.31 µs', pct: 100, color: '#f97316' },
    ],
  },
])

const activeGroups = computed(() => {
  if (activeTab.value === 'orchestrators') return orchestratorGroups.value
  if (activeTab.value === 'storage') return storageGroups.value
  return hotpathGroups.value
})

const activeSvg = computed(() => {
  if (activeTab.value === 'orchestrators') {
    return {
      src: withBase('/assets/bench-orchestrators.svg'),
      alt: 'Real-business ETL comparison chart: rustflow vs Prefect 3 vs Dagster',
    }
  }
  if (activeTab.value === 'storage') {
    return {
      src: withBase('/assets/bench-throughput.svg'),
      alt: 'rustflow-bench SQLite WAL vs PostgreSQL 17 throughput chart',
    }
  }
  return {
    src: withBase('/assets/bench-hotpath.svg'),
    alt: 'RulePipeline and Schedule evaluator Criterion latency chart',
  }
})
</script>

<template>
  <div class="bench-root rf-card">
    <div class="bench-toolbar">
      <div class="bench-tabs" role="tablist">
        <button
          v-for="tab in tabs"
          :key="tab.key"
          type="button"
          role="tab"
          :aria-selected="activeTab === tab.key"
          class="bench-tab"
          :class="{ active: activeTab === tab.key }"
          @click="activeTab = tab.key"
        >
          {{ tab.label }}
        </button>
      </div>
      <div class="bench-mode-toggle">
        <button
          type="button"
          class="rf-btn rf-btn-sm"
          :class="{ 'rf-btn-primary': viewMode === 'interactive' }"
          @click="viewMode = 'interactive'"
        >
          {{ isZh ? '交互柱图' : 'Interactive Bars' }}
        </button>
        <button
          type="button"
          class="rf-btn rf-btn-sm"
          :class="{ 'rf-btn-primary': viewMode === 'svg' }"
          @click="viewMode = 'svg'"
        >
          {{ isZh ? '原始 SVG 报告' : 'Original SVG' }}
        </button>
      </div>
    </div>

    <div v-if="viewMode === 'interactive'" class="bench-groups">
      <div v-for="group in activeGroups" :key="group.title" class="bench-group">
        <div class="bench-group-head">
          <h4>{{ group.title }}</h4>
          <span>{{ group.subtitle }}</span>
        </div>
        <div class="bench-bars">
          <div v-for="bar in group.bars" :key="bar.label" class="bench-row">
            <span class="bench-row-label rf-mono">{{ bar.label }}</span>
            <div class="bench-track">
              <div
                class="bench-fill"
                :style="{ width: `${Math.max(1.2, bar.pct)}%`, background: bar.color }"
              />
            </div>
            <span class="bench-row-val rf-mono rf-tnum">{{ bar.valueLabel }}</span>
          </div>
        </div>
      </div>
    </div>

    <div v-else class="bench-svg-wrap">
      <img :src="activeSvg.src" :alt="activeSvg.alt" class="bench-svg-img" />
    </div>

    <p class="bench-footnote">
      <template v-if="isZh">
        所有数据均来自本机 <code>--release</code> 实测（Windows 10，14 逻辑核，<code>rustc 1.96.0</code>，Python <code>3.12.12</code>）。
        †Dagster <code>1.13.35</code> 使用 <code>execute_in_process()</code> 直写本地 SQLite（无网络跳）；PostgreSQL 17 运行于本地 Docker loopback TCP。
        完整口径与复现脚本见 <a :href="withBase('/zh/guide/benchmarks')">性能基准报告</a>。
      </template>
      <template v-else>
        All figures were measured in <code>--release</code> mode on the same host (Windows 10, 14 logical CPUs, <code>rustc 1.96.0</code>, Python <code>3.12.12</code>).
        †Dagster <code>1.13.35</code> ran <code>execute_in_process()</code> directly against SQLite (no network hop); PostgreSQL 17 ran in local Docker over loopback TCP.
        See <a :href="withBase('/guide/benchmarks')">Benchmarks</a> for full methodology and raw outputs.
      </template>
    </p>
  </div>
</template>

<style scoped>
.bench-root {
  padding: 20px;
  display: flex;
  flex-direction: column;
  gap: 18px;
}

.bench-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}

.bench-tabs {
  display: flex;
  gap: 6px;
  flex-wrap: wrap;
}

.bench-tab {
  border: 1px solid var(--rf-border);
  background: var(--rf-surface-2);
  color: var(--rf-text-2);
  border-radius: 8px;
  padding: 7px 13px;
  font-size: 12.5px;
  font-weight: 600;
  cursor: pointer;
  transition: all 0.14s ease;
}

.bench-tab:hover {
  color: var(--rf-text);
  border-color: var(--vp-c-brand-1);
}

.bench-tab.active {
  background: var(--vp-c-brand-soft);
  color: var(--vp-c-brand-1);
  border-color: rgba(249, 115, 22, 0.4);
}

.bench-mode-toggle {
  display: flex;
  gap: 6px;
}

.bench-groups {
  display: grid;
  gap: 14px;
}

.bench-group {
  border: 1px solid var(--rf-border-subtle);
  background: var(--rf-bg);
  border-radius: 11px;
  padding: 14px 16px;
}

.bench-group-head {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
  margin-bottom: 12px;
}

.bench-group-head h4 {
  margin: 0;
  font-size: 14px;
  font-weight: 680;
}

.bench-group-head span {
  font-size: 12px;
  color: var(--rf-text-muted);
}

.bench-bars {
  display: flex;
  flex-direction: column;
  gap: 9px;
}

.bench-row {
  display: grid;
  grid-template-columns: 195px minmax(0, 1fr) 195px;
  gap: 12px;
  align-items: center;
}

@media (max-width: 780px) {
  .bench-row {
    grid-template-columns: minmax(0, 1fr);
    gap: 4px;
  }
}

.bench-row-label {
  font-size: 12px;
  color: var(--rf-text-2);
}

.bench-track {
  height: 12px;
  border-radius: 999px;
  background: var(--rf-surface-2);
  border: 1px solid var(--rf-border-subtle);
  overflow: hidden;
}

.bench-fill {
  height: 100%;
  border-radius: 999px;
  transition: width 0.35s cubic-bezier(0.22, 1, 0.36, 1);
}

.bench-row-val {
  font-size: 12px;
  color: var(--rf-text);
  text-align: right;
  font-weight: 600;
}

@media (max-width: 780px) {
  .bench-row-val {
    text-align: left;
  }
}

.bench-svg-wrap {
  border-radius: 12px;
  overflow: hidden;
  border: 1px solid var(--rf-border);
  background: #0d1117;
}

.bench-svg-img {
  width: 100%;
  display: block;
  border: none;
  border-radius: 0;
}

.bench-footnote {
  margin: 0;
  font-size: 12px;
  color: var(--rf-text-muted);
  line-height: 1.55;
}

.bench-footnote a {
  color: var(--vp-c-brand-1);
  text-decoration: underline;
}
</style>
