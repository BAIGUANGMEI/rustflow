<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { useData, withBase } from 'vitepress'
import enPoster from '../../../../docs/assets/orders-en.png'
import zhPoster from '../../../../docs/assets/orders-zh.png'

defineProps<{ wide?: boolean }>()
const { lang } = useData()
const zh = computed(() => lang.value.startsWith('zh'))
const player = ref<HTMLVideoElement>()
const time = ref(0)
const failed = ref(false)
const paused = ref(true)
const ready = ref(false)
const expanded = ref(false)
const duration = ref(0)
const format = (seconds: number) => '0:' + String(Math.floor(seconds)).padStart(2, '0')

function toggle() {
  const video = player.value
  if (!video) return
  if (video.paused) video.play().catch(() => { ready.value = false })
  else video.pause()
}

function fullscreenChanged() {
  expanded.value = document.fullscreenElement === player.value
}

function expand() {
  player.value?.requestFullscreen().catch(() => { ready.value = false })
}
const recording = computed(() => withBase(zh.value ? '/assets/orders-zh.mp4' : '/assets/orders-en.mp4'))
const chapters = computed(() => [
  {
    at: 0,
    title: zh.value ? '任务依赖' : 'Task graph',
    detail: zh.value ? '读取超时后重试，并行计算订单量和销售额。' : 'Two tasks count orders and sum sales in parallel after a retry.',
  },
  {
    at: 5,
    title: zh.value ? '甘特图' : 'Gantt chart',
    detail: zh.value ? '对比四个任务的用时，定位重试带来的等待。' : 'Compare task durations and spot the wait for a retry.',
  },
  {
    at: 8.2,
    title: zh.value ? '渠道日报' : 'Sales report',
    detail: zh.value ? '查看网页、应用和门店三个渠道的汇总表。' : 'See the totals for web, app and in-store orders.',
  },
])
const active = computed(() => {
  // The player can report a seek to 8.2 s as 8.199999 s. Compare whole milliseconds.
  const ms = Math.round(time.value * 1000)
  if (ms >= 12900) return 0 // The recording returns to the graph before looping.
  return ms >= chapters.value[2].at * 1000 ? 2 : ms >= chapters.value[1].at * 1000 ? 1 : 0
})

function inspect(at: number) {
  if (!player.value) return
  player.value.pause()
  player.value.currentTime = at
  time.value = at
}

// Start once, in view. Native controls retain the viewer's pause and seek choices.
let observer: IntersectionObserver | undefined
onMounted(() => {
  // Retain native controls without JS and on browsers with native-only fullscreen.
  ready.value = document.fullscreenEnabled && !!player.value?.requestFullscreen
  document.addEventListener('fullscreenchange', fullscreenChanged)
  duration.value = player.value?.duration || 0
  if (!player.value || matchMedia('(prefers-reduced-motion: reduce)').matches ||
      !('IntersectionObserver' in window)) return
  observer = new IntersectionObserver(([entry]) => {
    if (entry.intersectionRatio < 0.4 || !player.value) return
    observer?.disconnect()
    player.value.play().catch(() => { /* Autoplay may require a user gesture. */ })
  }, { threshold: 0.4 })
  observer.observe(player.value)
})
onUnmounted(() => {
  document.removeEventListener('fullscreenchange', fullscreenChanged)
  observer?.disconnect()
})
</script>

<template>
  <div class="recording" :class="{ wide }">
    <div v-if="wide" class="intro">
      <h2>{{ zh ? '从订单到日报' : 'From orders to a report' }}</h2>
      <p>{{ zh ? '跟踪 120 笔模拟订单的处理过程。点击时间点，暂停查看运行细节。' : 'Trace 120 sample orders through a Python flow. Select a timestamp to pause at that step.' }}</p>
    </div>
    <div class="media">
      <video v-if="!failed" ref="player" muted playsinline loop :controls="!ready || expanded" preload="metadata"
        @play="paused = false" @pause="paused = true" @durationchange="duration = player?.duration || 0"
        @click="ready && !expanded && toggle()"
        width="1088" height="640" :src="recording" :poster="zh ? zhPoster : enPoster"
        :aria-label="zh ? '订单工作流录屏，展示任务依赖、重试耗时和渠道日报' : 'Order workflow recording showing task dependencies, a retry and the sales report'"
        @timeupdate="time = player?.currentTime ?? 0" @error="failed = true" />
      <img v-else :src="zh ? zhPoster : enPoster" :alt="zh ? '订单日报任务依赖图' : 'Task graph of the daily orders workflow'" />
      <div v-if="!failed && ready" class="controls">
        <button type="button" :aria-label="paused ? (zh ? '播放录屏' : 'Play recording') : (zh ? '暂停录屏' : 'Pause recording')" @click="toggle">
          <svg width="18" height="18" viewBox="0 0 20 20" fill="currentColor" aria-hidden="true">
            <path v-if="paused" d="M4 2.5 17 10 4 17.5Z" /><path v-else d="M4 3h4v14H4zm8 0h4v14h-4z" />
          </svg>
        </button>
        <span>{{ format(time) }}</span>
        <input type="range" min="0" :max="duration" step="0.05" :value="time"
          :aria-label="zh ? '播放进度' : 'Recording position'" :aria-valuetext="format(time)"
          @input="inspect(($event.target as HTMLInputElement).valueAsNumber)" />
        <span>{{ format(Math.ceil(duration)) }}</span>
        <button type="button" :aria-label="zh ? '全屏播放' : 'Fullscreen'" @click="expand">
          <svg width="18" height="18" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M2 8V2h6m4 0h6v6m0 4v6h-6m-4 0H2v-6"/></svg>
        </button>
      </div>
    </div>
    <div v-if="!failed" class="chapters" role="group" :aria-label="zh ? '暂停并跳转到指定画面' : 'Pause and jump to a scene'">
      <button v-for="(chapter, i) in chapters" :key="chapter.at" type="button"
        :aria-current="i === active ? 'true' : undefined"
        :aria-label="(zh ? '暂停并查看' : 'Pause at ') + chapter.title" @click="inspect(chapter.at)">
        <span class="time">0:0{{ Math.floor(chapter.at) }}</span>
        <span>{{ chapter.title }}<small v-if="wide">{{ chapter.detail }}</small></span>
      </button>
    </div>
    <a class="source" href="https://github.com/BAIGUANGMEI/rustflow/blob/main/examples/orders.py">
      {{ zh ? '查看 Python 源码' : 'View the Python example' }}
      <svg aria-hidden="true" viewBox="0 0 16 16" width="16" height="16" fill="none" stroke="currentColor" stroke-width="1.6"><path d="M3 13 13 3M4 3h9v9"/></svg>
    </a>
  </div>
</template>

<style scoped>
.recording { display: grid; gap: 16px; margin: 24px 0; color: var(--rf-text); min-width: 0; }
.media {
  overflow: hidden;
  border-radius: 14px;
  border: 1px solid #c8daed;
  background: #edf3fa;
  box-shadow: 0 18px 42px -22px #22456840;
  align-self: center;
}
.media video, .media img { display: block; width: 100%; height: auto; aspect-ratio: 17/10; border: none; }
.controls {
  display: flex; align-items: center; gap: 8px; padding: 0 6px 5px; color: #284568;
  font-size: 12px; font-weight: 550; font-variant-numeric: tabular-nums;
}
.controls button { width: 38px; height: 36px; display: grid; place-items: center; }
.controls button:hover { color: #ab400c; }
.controls input { flex: 1; min-width: 36px; height: 18px; accent-color: #c8490d; cursor: pointer; }
video:not([controls]) { cursor: pointer; }
video:fullscreen { object-fit: contain; }
.intro h2 { margin: 0; font-size: clamp(26px, 2.45vw, 34px); line-height: 1.17; letter-spacing: -.032em; font-weight: 680; text-wrap: balance; }
.intro p, small { color: var(--rf-text-2); font-size: 15px; line-height: 1.55; }
.intro p { margin: 10px 0 0; }
.chapters { display: flex; }
.chapters button {
  display: flex; flex: 1; flex-direction: column; align-items: center; gap: 4px;
  border-top: 2px solid var(--rf-border); padding: 10px 0; font-size: 14px;
  line-height: 1.4; font-weight: 600; text-align: center;
}
.time { font-variant-numeric: tabular-nums; font-size: 12px; color: var(--rf-text-2); font-weight: 500; }
.chapters button[aria-current], .chapters button:hover { border-color: #f97316; color: var(--vp-c-brand-1); }
.chapters button[aria-current] .time { color: inherit; }
.source { display: inline-flex; align-items: center; gap: 7px; justify-self: start; color: var(--vp-c-brand-1); font-size: 15px; line-height: 1.5; font-weight: 600; text-decoration: none; }
.source:hover { text-decoration: underline; text-underline-offset: 4px; }
button:focus-visible, a:focus-visible { outline: 2px solid var(--vp-c-brand-1); outline-offset: 3px; }
small { display: block; margin-top: 4px; font-size: 14px; font-weight: 400; }
.wide { margin: 0; }
@media (min-width: 901px) {
  .wide { grid-template-columns: minmax(0, 1.87fr) minmax(296px, 1fr); column-gap: clamp(36px, 5vw, 76px); grid-template-rows: auto auto auto; }
  .wide .media { grid-column: 1; grid-row: 1 / 4; }
  .intro { align-self: end; }
  .wide .chapters { flex-direction: column; }
  .wide :where(.chapters) button {
    border: 0; border-left: 3px solid var(--rf-border); flex-direction: row; gap: 15px; align-items: baseline;
    text-align: left; padding: 10px 0 10px 17px; font-size: 16px;
  }
  .wide .source { align-self: start; }
}
@media (max-width: 900px) {
  small { display: none; }
  .intro h2 { font-size: 28px; }
  .source { justify-self: center; }
}
@media (max-width: 500px) {
  .chapters button { font-size: 12px; }
  .recording { gap: 12px; }
}
</style>
