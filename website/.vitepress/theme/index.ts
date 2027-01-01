import type { Theme } from 'vitepress'
import DefaultTheme from 'vitepress/theme'
import { defineAsyncComponent } from 'vue'
import './custom.css'

export default {
  extends: DefaultTheme,
  enhanceApp({ app }) {
    app.component('RunRecording', defineAsyncComponent(() => import('./components/RunRecording.vue')))
    app.component('HomeLanding', defineAsyncComponent(() => import('./components/HomeLanding.vue')))
    app.component('InteractiveDemo', defineAsyncComponent(() => import('./components/InteractiveDemo.vue')))
    app.component('ArchitectureDiagram', defineAsyncComponent(() => import('./components/ArchitectureDiagram.vue')))
    app.component('BenchmarkFigure', defineAsyncComponent(() => import('./components/BenchmarkFigure.vue')))
    app.component('BenchmarkShowcase', defineAsyncComponent(() => import('./components/BenchmarkShowcase.vue')))
  },
} satisfies Theme
