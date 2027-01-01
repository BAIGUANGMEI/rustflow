<script setup lang="ts">
import { computed, ref } from 'vue'
import { useData } from 'vitepress'
import { clients, metrics, compare, format, type Clients, type Metric } from '../benchmarks'

defineProps<{ compact?: boolean }>()
const { lang } = useData()
const zh = computed(() => lang.value.startsWith('zh'))
const count = ref<Clients>(16)
const metric = ref<Metric>('throughput')
const rate = computed(() => metric.value === 'throughput')
const rows = computed(() => compare(count.value, metric.value))
const max = computed(() => Math.max(...rows.value.map(r => rate.value ? r.high : r[metric.value])))
const position = (n: number) => (n / max.value * 100) + '%'
const label = (key: Metric) => key === 'throughput' ? (zh.value ? '吞吐量' : 'Throughput') : key.toUpperCase()
const units = computed(() => rate.value ? (zh.value ? '工作流/秒' : 'flows/s') : 'ms')
const precision = computed(() => rate.value ? 2 : 1)
</script>

<template>
  <div class="bench" :aria-label="zh ? '五平台订单工作流实测' : 'Order workflows on five services'" role="group">
    <div class="selectors">
      <div class="picker" role="group" :aria-label="zh ? '并发客户端数' : 'Concurrent clients'">
        <span>{{ zh ? '并发数' : 'Clients' }}</span>
        <button v-for="n in clients" :key="n" type="button" :aria-pressed="count === n" @click="count = n">{{ n }}</button>
      </div>
      <div class="picker" role="group" :aria-label="zh ? '指标' : 'Metric'">
        <button v-for="key in metrics" :key="key" type="button"
          :aria-pressed="metric === key" @click="metric = key">{{ label(key) }}</button>
      </div>
    </div>
    <div class="scale">
      <span v-if="rate">{{ zh ? '吞吐量越高越好' : 'Higher throughput is better' }}</span>
      <span v-else>{{ zh ? '确认完成耗时越短越好' : 'Shorter completion times are better' }}</span>
      <span>{{ units }}</span>
    </div>
    <div aria-live="polite" aria-atomic="true">
      <div v-for="row in rows" :key="row.engine" class="reading" :class="{ own: row.engine === 'rustflow' }">
        <span class="name">{{ row.name }} <small>{{ row.version }}</small></span>
        <span class="track" aria-hidden="true">
          <span class="bar" :style="{ width: position(row[metric]) }"></span>
          <span v-if="rate" class="whisker" :style="{ left: position(row.low), width: position(row.high - row.low) }"></span>
        </span>
        <strong>{{ format(row[metric], precision) }}</strong>
      </div>
    </div>
    <div class="note">
      <span>{{ zh ? '每个平台计时 ' + rows[0].runs + ' 次。' : rows[0].runs + ' timed workflows per service.' }}</span>
      <span v-if="rate">{{ zh ? '条形为三轮中位数，误差线为最小值到最大值。' : 'Bars show the median of three trials. Whiskers span the full range.' }}</span>
      <span v-else>{{ zh ? '从提交到确认完成，含排队、执行和状态轮询。' : 'From submission to confirmation, including queuing, execution and polling.' }}</span>
    </div>
    <details v-if="!compact">
      <summary>{{ zh ? '查看当前并发数下的全部指标' : 'All metrics at this concurrency' }}</summary>
      <table>
        <thead>
          <tr>
            <th scope="col">{{ zh ? '平台' : 'Service' }}</th>
            <th scope="col">{{ zh ? '工作流/秒' : 'Flows/s' }}</th>
            <th scope="col">{{ zh ? '范围' : 'Range' }}</th>
            <th v-for="q in ['P50','P95','P99']" :key="q" scope="col">{{ q }} (ms)</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="r in rows" :key="r.engine">
            <th scope="row">{{ r.name }}</th>
            <td>{{ format(r.throughput, 2) }}</td>
            <td>{{ format(r.low, 2) }}–{{ format(r.high, 2) }}</td>
            <td>{{ format(r.p50, 1) }}</td>
            <td>{{ format(r.p95, 1) }}</td>
            <td>{{ format(r.p99, 1) }}</td>
          </tr>
        </tbody>
      </table>
    </details>
  </div>
</template>

<style scoped>
.bench { min-width: 0; margin: 24px 0; color: var(--rf-text); font-variant-numeric: tabular-nums; }
.selectors, .picker, .scale { display: flex; align-items: center; }
.selectors, .scale { justify-content: space-between; }
.selectors { gap: 12px; flex-wrap: wrap; }
.picker { gap: 2px; background: var(--rf-surface-2); padding: 3px; border-radius: 9px; }
.picker span, .picker button { font-size: 13px; font-weight: 600; padding: 0 11px; line-height: 34px; }
.picker span { color: var(--rf-text-2); }
.picker button { white-space: nowrap; min-width: 38px; border-radius: 6px; }
.picker button:hover { color: var(--vp-c-brand-1); }
.picker button[aria-pressed="true"] { background: #193958; color: white; }
.dark .picker button[aria-pressed="true"] { background: #cde4f6; color: #122c48; }
.picker button:focus-visible { outline: 2px solid var(--vp-c-brand-1); outline-offset: 2px; }
.scale, .note { color: var(--rf-text-2); font-size: 13px; line-height: 1.55; }
.scale { margin: 20px 0 6px; }
.reading { display: grid; align-items: center; grid-template-columns: 162px 1fr 70px; gap: 12px; min-height: 44px; border-top: 1px solid var(--rf-border); }
.name { font-weight: 580; font-size: 14px; }
.name small { color: var(--rf-text-2); font-size: 12px; font-weight: 400; }
.reading strong { font-size: 15px; font-weight: 640; text-align: right; }
.track { display: flex; position: relative; align-items: center; height: 12px; background-color: var(--rf-surface-2); border-radius: 2px; }
.bar { height: 100%; background: #6185ab; border-radius: 2px; }
.own .bar { background: #f3701d; }
.own .name, .own strong { color: var(--vp-c-brand-1); }
.whisker { position: absolute; height: 16px; border-inline: 1.5px solid currentColor; min-width: 1px; }
.whisker::before { content: ""; position: absolute; width: 100%; top: 7px; border-top: 2px solid currentColor; }
.note { display: flex; column-gap: .3em; flex-wrap: wrap; padding-top: 12px; border-top: 1px solid var(--rf-border); }
details { margin-top: 16px; }
summary { font-size: 14px; color: var(--vp-c-brand-1); font-weight: 600; cursor: pointer; }
.bench table { font-size: 13px; text-align: right; white-space: nowrap; }
.bench th, .bench td { padding: 5px 8px; }
.bench th:first-child { text-align: left; }
@media (max-width: 620px) {
  .selectors { flex-direction: column; flex-wrap: nowrap; align-items: stretch; gap: 8px; }
  .picker button { flex: 1 1 auto; padding: 0 6px; }
  .reading { grid-template-columns: 1fr auto; gap: 4px; padding: 8px 0 11px; }
  .track { grid-row: 2; grid-column: 1 / -1; }
}
</style>
