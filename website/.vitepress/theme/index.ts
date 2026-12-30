import type { Theme } from 'vitepress'
import DefaultTheme from 'vitepress/theme'
import './custom.css'

import HomeLanding from './components/HomeLanding.vue'
import InteractiveDemo from './components/InteractiveDemo.vue'
import ArchitectureDiagram from './components/ArchitectureDiagram.vue'
import BenchmarkShowcase from './components/BenchmarkShowcase.vue'

export default {
  extends: DefaultTheme,
  enhanceApp({ app }) {
    app.component('HomeLanding', HomeLanding)
    app.component('InteractiveDemo', InteractiveDemo)
    app.component('ArchitectureDiagram', ArchitectureDiagram)
    app.component('BenchmarkShowcase', BenchmarkShowcase)
  },
} satisfies Theme
