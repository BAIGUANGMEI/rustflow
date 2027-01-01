<script setup lang="ts">
import { computed } from 'vue'
import { useData, withBase } from 'vitepress'
import WorkflowIllustration from './WorkflowIllustration.vue'
import RunRecording from './RunRecording.vue'
import BenchmarkShowcase from './BenchmarkShowcase.vue'

const { lang, theme } = useData()
const zh = computed(() => lang.value.startsWith('zh'))
const local = (path: string) => withBase((zh.value ? '/zh' : '') + path)
const guides = computed(() => [
  {
    title: zh.value ? '本地启动' : 'Start locally',
    description: zh.value ? '用内置的 SQLite 运行第一个工作流。' : 'Run your first workflow with built-in SQLite.',
    path: '/guide/quickstart',
    icon: 'M3 4h18v16H3zM7 9l3 3-3 3m6 0h4',
  },
  {
    title: zh.value ? '了解系统架构' : 'Explore the architecture',
    description: zh.value ? '了解调度器、消息代理和 Worker 如何协作。' : 'Trace a run through the scheduler, broker and workers.',
    path: '/guide/architecture',
    icon: 'M5 9v6m0-3h10q4 0 4-4M2 3h6v6H2zM2 15h6v6H2zM16 2h6v6h-6z',
  },
  {
    title: zh.value ? '部署到集群' : 'Deploy to a cluster',
    description: zh.value ? '连接 PostgreSQL，按需添加容器或 Kubernetes Worker。' : 'Connect PostgreSQL and add Docker or Kubernetes workers.',
    path: '/guide/deployment#cluster',
    icon: 'M3 4h18v6H3zM3 14h18v6H3zM6 7h1M6 17h1M15 7h2.5M15 17h2.5',
  },
])
</script>

<template>
  <main class="landing">
    <section class="hero">
      <div class="intro">
        <a class="release" :href="local('/changelog')">
          <span>v{{ theme.version }}</span>{{ zh ? '更新日志' : 'Release notes' }}
          <svg viewBox="0 0 16 16" width="14" height="14" aria-hidden="true"><path d="m6 4 4 4-4 4" /></svg>
        </a>
        <h1 v-if="zh">用 Python 或 Rust<br />编排工作流</h1>
        <h1 v-else>Orchestrate workflows<br />in Python and Rust</h1>
        <p>{{ zh
          ? '一个可执行文件就能启动调度器、API 和工作台。从本地 SQLite 开始，按需扩展到分布式 Worker。'
          : 'One binary runs the scheduler, API and dashboard. Start with SQLite and add workers for scheduled jobs.' }}</p>
        <div class="actions">
          <a class="primary" :href="local('/guide/quickstart')">
            {{ zh ? '快速开始' : 'Get started' }}
            <svg viewBox="0 0 18 18" width="18" height="18" aria-hidden="true"><path d="M3 9h12m-5-5 5 5-5 5" /></svg>
          </a>
          <a class="demo" :href="local('/demo')">
            <svg viewBox="0 0 20 20" width="17" height="17" aria-hidden="true">
              <path d="M5 3.7a.7.7 0 0 1 1.06-.6l11 6.3a.7.7 0 0 1 0 1.2l-11 6.3A.7.7 0 0 1 5 16.3Z" />
            </svg>
            {{ zh ? '在线体验' : 'Try the demo' }}
          </a>
        </div>
      </div>
      <WorkflowIllustration class="art" />
    </section>

    <section id="workbench" class="band" :aria-label="zh ? '工作台录屏' : 'Workbench recording'">
      <RunRecording wide />
    </section>

    <section class="band examples">
      <div>
        <h2>{{ zh ? '用代码定义工作流' : 'Write workflows in code' }}</h2>
        <div class="guides">
          <a v-for="guide in guides" :key="guide.path" :href="local(guide.path)">
            <svg width="24" height="24" viewBox="0 0 24 24" aria-hidden="true"><path :d="guide.icon" /></svg>
            <div>
              <h3>{{ guide.title }}</h3>
              <p>{{ guide.description }}</p>
            </div>
            <svg width="18" height="18" viewBox="0 0 18 18" aria-hidden="true"><path d="m7 4 5 5-5 5" /></svg>
          </a>
        </div>
      </div>
      <div class="code vp-doc" :aria-label="zh ? '代码示例' : 'Code examples'" role="group">
        <slot />
      </div>
    </section>

    <section class="band performance">
      <div>
        <h2>{{ zh ? '五个平台的订单处理实测' : 'Compare five services' }}</h2>
        <p>{{ zh
          ? '在同一台主机上，五个平台各执行 1,008 条工作流。每条工作流通过 5 个 Python 任务处理 1,000 笔模拟订单。'
          : 'Five services ran 1,008 workflows each on the same host. Each workflow processed 1,000 synthetic orders in five Python tasks.' }}</p>
        <p>{{ zh
          ? '切换并发数，比较吞吐量和从提交到确认完成的延迟。'
          : 'Change the client count to compare throughput and time to confirmed completion.' }}</p>
        <a class="report" :href="local('/guide/benchmarks')">
          {{ zh ? '查看测试方法与完整结果' : 'See methods and results' }}
          <svg viewBox="0 0 18 18" width="18" height="18" aria-hidden="true"><path d="M3 9h12m-5-5 5 5-5 5" /></svg>
        </a>
      </div>
      <BenchmarkShowcase compact />
    </section>
  </main>
</template>

<style scoped>
.landing {
  max-width: 1280px;
  margin: 0 auto;
  padding: 28px 32px 0;
  color: var(--rf-text);
}
.landing a:focus-visible { outline: 3px solid var(--vp-c-brand-1); outline-offset: 4px; }
.landing p { margin: 0; color: var(--rf-text-2); text-wrap: pretty; }
.landing a svg {
  flex-shrink: 0;
  fill: none;
  stroke: currentColor;
  stroke-width: 1.7;
  stroke-linecap: round;
  stroke-linejoin: round;
}

.hero {
  position: relative;
  display: grid;
  grid-template-columns: 52% 48%;
  align-items: center;
  overflow: hidden;
  background: linear-gradient(105deg, #f7fbff, #edf4fe 68%, #e5eefb);
  border: 1px solid #dfebf8;
  border-radius: 22px;
  color: #112d48;
}
.intro { padding: clamp(36px, 4vw, 56px) 0 clamp(43px, 4.3vw, 60px) clamp(32px, 4vw, 58px); z-index: 1; }
.art { width: 110%; margin-left: -4%; }
.release, .actions, .actions a, .report { display: inline-flex; align-items: center; gap: 9px; font-weight: 600; }
.release { color: #375776; font-size: 14px; gap: 6px; }
.release span { padding: 2px 9px; margin-right: 4px; background: #ffeadb; color: #a83e08; font-size: 13px; border-radius: 6px; }
.release:hover { color: #b13d08; }
h1 {
  margin: 20px 0 18px;
  font-size: clamp(36px, 3.76vw, 51px);
  font-weight: 710;
  line-height: 1.09;
  letter-spacing: -.034em;
}
h1:lang(zh) { font-size: clamp(42px, 4.6vw, 62px); letter-spacing: -.03em; line-height: 1.14; }
.intro p { max-width: 29em; color: #415e78; font-size: clamp(16px, 1.35vw, 18px); line-height: 1.65; text-wrap: balance; }
.intro p:lang(zh) { max-width: 25em; text-wrap: pretty; }
.actions { gap: 12px; margin-top: 28px; }
.actions a { white-space: nowrap; font-size: 15px; padding: 0 21px; height: 46px; border-radius: 9px; transition: background .15s; }
.primary { background: #c64509; color: white; box-shadow: 0 4px 10px #b93e0b1a; }
.primary:hover { background: #ad3706; }
.demo { border: 1px solid #c6d7ea; background: white; }
.demo:hover { background: #ebf2f9; border-color: #91abc7; }

.band { margin-inline: clamp(8px, 2.8vw, 40px); padding-block: clamp(48px, 5vw, 76px); }
.band + .band { border-top: 1px solid var(--rf-border); }
.examples, .performance {
  display: grid;
  grid-template-columns: minmax(0, .85fr) minmax(0, 1.2fr);
  align-items: center;
  gap: clamp(40px, 6vw, 100px);
}
h2 { font-size: clamp(26px, 2.45vw, 34px); line-height: 1.2; font-weight: 680; letter-spacing: -.032em; text-wrap: balance; }
.guides { margin-top: 12px; }
.guides a { display: grid; grid-template-columns: auto 1fr auto; gap: 16px; padding: 19px 0; }
.guides a + a { border-top: 1px solid var(--rf-border); }
.guides a:hover h3, .guides svg:first-child { color: var(--vp-c-brand-1); }
.guides svg:last-child { align-self: center; }
.guides h3 { font-size: 18px; font-weight: 620; line-height: 1.35; margin: 0 0 5px; }
.guides p { font-size: 15px; line-height: 1.5; }

.code {
  --vp-code-block-bg: var(--rf-bg);
  --vp-code-tab-bg: transparent;
  --vp-code-tab-divider: var(--rf-border);
  --vp-code-font-size: 14px;
  --vp-code-line-height: 1.6;
  min-width: 0;
  border: 1px solid var(--rf-border);
  background: var(--rf-bg);
  border-radius: 14px;
  overflow: hidden;
}
.code :deep(.vp-code-group), .code :deep(.tabs), .code :deep(div[class*='language-']) { margin: 0; }
.code :deep(.tabs) { padding-right: 50px; }
.code :deep(input:focus-visible + label) { outline: 2px solid var(--vp-c-brand-1); outline-offset: -4px; }
.code :deep(div[class*='language-']) { overflow: visible; }
.code :deep(pre) { height: calc(14 * var(--vp-code-font-size) * var(--vp-code-line-height) + 40px); }
.code :deep(.lang) { display: none; }
.code :deep(button.copy) { opacity: 1; top: -44px; right: 8px; background-color: var(--rf-bg); border-color: transparent; background-size: 17px; }
.performance p { margin-top: 16px; line-height: 1.65; }
.performance .bench { margin: 0; }
.report { margin-top: 20px; color: var(--vp-c-brand-1); }
.report:hover { text-decoration: underline; text-underline-offset: 4px; }

@media (max-width: 1020px) {
  .landing { padding: 20px 24px 0; }
  .band { margin: 0; }
  .intro { padding-left: 28px; }
  .examples, .performance { gap: 32px; }
  .code { --vp-code-font-size: 13px; }
}
@media (max-width: 900px) {
  .landing { max-width: 760px; padding: 18px 20px 0; }
  .hero, .examples, .performance { grid-template-columns: minmax(0, 1fr); }
  .hero { text-align: center; }
  .intro { padding: 30px 15px 0; }
  h1 { font-size: clamp(26px, 7.65vw, 47px); }
  h1:lang(zh) { font-size: clamp(31px, 9vw, 52px); }
  .intro p { margin: 0 auto; font-size: 16px; }
  .actions { margin-top: 20px; gap: 10px; }
  .actions a { padding: 0 14px; height: 43px; font-size: 14px; gap: 7px; }
  .art { margin: 12px auto 6px; width: min(100%, 440px); }
  .band { padding-block: 40px; }
  h2 { font-size: 28px; }
  .performance p { margin-top: 10px; }
  .code :deep(pre) { height: auto; }
}
@media (max-width: 520px) {
  .landing { padding: 12px 14px 0; }
  .hero { border-radius: 16px; }
  .intro { padding-inline: 12px; }
  .intro p { font-size: 15px; }
  .code :deep(.tabs) { padding-left: 5px; }
  .code :deep(.tabs label) { padding: 0 clamp(5px, 2vw, 10px); font-size: 13px; }
  .code :deep(pre code) { padding-inline: 14px; }
}
@media (max-width: 359px) {
  .actions a { padding-inline: 10px; font-size: 13px; }
  .actions .primary svg { display: none; }
  h1 { font-size: 25px; }
  h1:lang(zh) { font-size: 29px; }
}
</style>
