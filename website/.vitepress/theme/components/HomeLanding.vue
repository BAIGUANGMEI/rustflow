<script setup lang="ts">
import { computed } from 'vue'
import { useData, withBase } from 'vitepress'
import WorkflowIllustration from './WorkflowIllustration.vue'

const { lang, theme } = useData()
const zh = computed(() => lang.value.startsWith('zh'))
const local = (path: string) => withBase((zh.value ? '/zh' : '') + path)

const guides = computed(() => [
  {
    title: zh.value ? '本地启动' : 'Run locally',
    description: zh.value
      ? '内置 SQLite，无需单独安装数据库。'
      : 'Start the server with built-in SQLite. No database setup required.',
    path: '/guide/quickstart',
    icon: 'M4 4.5h16a2 2 0 0 1 2 2v11a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2v-11a2 2 0 0 1 2-2ZM6 9l3 3-3 3m6 0h5',
  },
  {
    title: zh.value ? '查看运行详情' : 'Inspect each run',
    description: zh.value
      ? '在内置控制台查看任务依赖、重试记录和实时日志。'
      : 'Follow task dependencies, retries and live logs in the built-in dashboard.',
    path: '/guide/getting-started#workbench',
    icon: 'M6 7v10m0-5h7a5 5 0 0 0 5-5M6 7a2.5 2.5 0 1 0 0-5 2.5 2.5 0 1 0 0 5ZM6 22a2.5 2.5 0 1 0 0-5 2.5 2.5 0 1 0 0 5ZM18 7a2.5 2.5 0 1 0 0-5 2.5 2.5 0 1 0 0 5Z',
  },
  {
    title: zh.value ? '部署到集群' : 'Deploy to a cluster',
    description: zh.value
      ? '使用 PostgreSQL 存储数据，按需添加 Docker 或 Kubernetes Worker。'
      : 'Switch to PostgreSQL and add Docker or Kubernetes workers as needed.',
    path: '/guide/deployment#cluster',
    icon: 'M3 4h18v6H3zM3 14h18v6H3zM6.5 7h.1M6.5 17h.1M15 7h2.5M15 17h2.5',
  },
])
</script>

<template>
  <main class="landing">
    <section class="hero">
      <div class="intro">
        <a class="release" :href="local('/changelog')">
          <span>v{{ theme.version }}</span>
          {{ zh ? '查看更新' : 'Release notes' }}
          <svg viewBox="0 0 16 16" width="14" height="14" aria-hidden="true">
            <path d="m6 4 4 4-4 4" />
          </svg>
        </a>
        <h1 v-if="zh">用 Python 或 Rust<br />编排工作流</h1>
        <h1 v-else>Workflows in<br />Python and Rust</h1>
        <p>
          {{ zh
            ? '一个可执行文件就能启动调度器和控制台。定时运行工作流，自动重试失败的任务。'
            : 'Schedule jobs, retry failed tasks and track every run with a single open-source binary.' }}
        </p>
        <div class="actions">
          <a class="primary" :href="local('/guide/quickstart')">
            {{ zh ? '快速开始' : 'Get started' }}
          </a>
          <a class="demo" :href="local('/demo')">
            <svg viewBox="0 0 20 20" width="18" height="18" aria-hidden="true">
              <path d="M5 3.7a.7.7 0 0 1 1.06-.6l11 6.3a.7.7 0 0 1 0 1.2l-11 6.3A.7.7 0 0 1 5 16.3Z" />
            </svg>
            {{ zh ? '在线演示' : 'Try the demo' }}
          </a>
        </div>
      </div>
      <WorkflowIllustration class="illustration" />
    </section>

    <section class="overview" :aria-label="zh ? '示例与指南' : 'Examples and guides'">
      <div class="examples vp-doc" :aria-label="zh ? '代码示例' : 'Code examples'" role="group">
        <slot />
      </div>
      <div class="guides">
        <a v-for="guide in guides" :key="guide.path" :href="local(guide.path)">
          <svg width="24" height="24" viewBox="0 0 24 24" aria-hidden="true">
            <path :d="guide.icon" />
          </svg>
          <div>
            <h2>{{ guide.title }}</h2>
            <p>{{ guide.description }}</p>
          </div>
          <svg width="18" height="18" viewBox="0 0 18 18" aria-hidden="true">
            <path d="m7 4 5 5-5 5" />
          </svg>
        </a>
      </div>
    </section>
  </main>
</template>

<style scoped>
.landing {
  --accent: #be440b;
  --rule: #e1e5ec;
  --quiet: #536074;
  --panel: #f7f9fc;
  --text: #131c2e;
  color: var(--text);
  max-width: 1200px;
  margin: 0 auto;
  padding: 0 32px;
}

.dark .landing {
  --accent: #ff914d;
  --rule: #27303f;
  --quiet: #acb7ca;
  --panel: #101722;
  --text: #f5f7fc;
}

.landing a:focus-visible {
  outline: 3px solid var(--accent);
  outline-offset: 5px;
}

.landing p {
  margin: 0;
  color: var(--quiet);
  text-wrap: pretty;
}

.landing a svg {
  fill: none;
  stroke: currentColor;
  stroke-width: 1.7;
  stroke-linecap: round;
  stroke-linejoin: round;
}

.hero, .overview {
  display: grid;
  align-items: center;
  grid-template-columns: 1fr 1fr;
}

.hero {
  padding: 40px 0;
}

.intro {
  padding-block: 36px;
  position: relative;
  z-index: 1;
}

.release {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  color: var(--quiet);
  font-size: 13px;
  font-weight: 500;
}

.release span {
  background-color: var(--vp-c-brand-soft);
  padding: 0 8px;
  margin-right: 3px;
  color: var(--accent);
  font-size: 13px;
  font-weight: 620;
  border-radius: 6px;
}

.release:hover, .guides a:hover h2, .guides a:hover svg:last-child {
  color: var(--accent);
}

h1 {
  margin: 23px 0;
  font-size: clamp(44px, 5.65vw, 72px);
  line-height: 1.04;
  font-weight: 660;
  letter-spacing: -0.035em;
}

h1:lang(zh) {
  font-size: clamp(40px, 5.15vw, 66px);
  letter-spacing: -0.018em;
  line-height: 1.17;
}

.intro p {
  font-size: clamp(17px, 1.5vw, 19px);
  line-height: 1.6;
  max-width: 26em;
  text-wrap: balance;
}

.actions, .actions a {
  display: flex;
  align-items: center;
  gap: 14px;
}

.actions {
  margin-top: 30px;
}

.actions a {
  gap: 9px;
  font-size: 15px;
  font-weight: 600;
  padding: 0 23px;
  height: 46px;
  border-radius: 9px;
}

.primary {
  background: #ff8638;
  color: #281407;
}

.primary:hover {
  background: #ff9d5c;
}

.demo {
  border: 1px solid var(--rf-border);
}

.demo:hover {
  background-color: var(--panel);
  border-color: var(--quiet);
}

.illustration {
  width: min(113%, calc(106% + 32px));
  max-width: none;
  margin-left: -6%;
  pointer-events: none;
}

.overview {
  border-top: 1px solid var(--rule);
  gap: clamp(44px, 7vw, 106px);
  padding: 52px 0 64px;
  grid-template-columns: minmax(0, 1.22fr) minmax(0, 1fr);
}

.guides a {
  display: grid;
  grid-template-columns: auto 1fr auto;
  align-items: start;
  gap: 17px;
  padding: 21px 0;
}

.guides a + a {
  border-top: 1px solid var(--rule);
}

.guides svg:first-child {
  margin-top: 1px;
  color: var(--accent);
}

.guides svg:last-child {
  align-self: center;
  color: var(--quiet);
}

.guides h2 {
  font-size: 19px;
  font-weight: 620;
  letter-spacing: -0.02em;
  margin: 0 0 6px;
  line-height: 1.35;
}

.guides p {
  font-size: 15px;
  line-height: 1.55;
}

.examples {
  --vp-code-block-bg: var(--panel);
  --vp-code-tab-bg: transparent;
  --vp-code-tab-divider: var(--rule);
  --vp-code-font-size: 14px;
  --vp-code-line-height: 1.65;
  min-width: 0;
  border: 1px solid var(--rule);
  background: var(--panel);
  border-radius: 14px;
  overflow: hidden;
}

.examples :deep(.vp-code-group),
.examples :deep(.tabs),
.examples :deep(div[class*='language-']) {
  margin: 0;
}

.examples :deep(.tabs) {
  padding-right: 50px;
}

.examples :deep(input:focus-visible + label) {
  outline: 2px solid var(--accent);
  outline-offset: -4px;
}

.examples :deep(div[class*='language-']) {
  overflow: visible;
}

.examples :deep(pre) {
  height: calc(11 * var(--vp-code-font-size) * var(--vp-code-line-height) + 40px);
}

.examples :deep(.lang) {
  display: none;
}

.examples :deep(button.copy) {
  opacity: 1;
  top: -44px;
  right: 8px;
  background-color: var(--panel);
  border-color: transparent;
  background-size: 17px;
}

@media (max-width: 959px) {
  .hero {
    padding: 22px 0;
  }

  .intro p {
    font-size: 16px;
  }

  .overview {
    gap: 32px;
    padding-block: 36px;
  }

  .guides a {
    gap: 12px;
    padding-block: 15px;
  }

  .examples {
    --vp-code-font-size: 13px;
  }
}

@media (max-width: 760px) {
  .landing {
    padding: 0 22px;
  }

  .hero, .overview {
    grid-template-columns: minmax(0, 1fr);
  }

  .hero {
    text-align: center;
    padding: 50px 0 6px;
  }

  .intro {
    padding: 0;
  }

  h1 {
    font-size: clamp(32px, 11vw, 58px);
    margin: 18px 0;
  }

  h1:lang(zh) {
    font-size: clamp(32px, 10.4vw, 56px);
  }

  .intro p {
    margin: 0 auto;
  }

  .actions {
    justify-content: center;
    margin-top: 24px;
    gap: 10px;
  }

  .actions a {
    padding-inline: clamp(12px, 4vw, 22px);
    font-size: 14px;
    height: 44px;
  }

  .illustration {
    width: 100%;
    max-width: 460px;
    margin: 14px auto 0;
  }

  .overview {
    padding: 30px 0;
    gap: 14px;
  }

  .examples :deep(.tabs) {
    padding-left: 3px;
  }

  .examples :deep(.tabs label) {
    padding: 0 clamp(5px, 2vw, 10px);
    font-size: 13px;
  }

  .examples :deep(pre) {
    height: auto;
  }

  .examples :deep(pre code) {
    padding-inline: 14px;
  }
}
</style>
