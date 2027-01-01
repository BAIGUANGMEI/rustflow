import { defineConfigWithTheme, type DefaultTheme } from 'vitepress'
import { version } from '../../web/package.json'

const rawBase = process.env.VITEPRESS_BASE || '/rustflow/'
const base = rawBase.endsWith('/') ? rawBase : `${rawBase}/`

export default defineConfigWithTheme<DefaultTheme.Config & { version?: string }>({
  base,
  appearance: true,
  cleanUrls: true,
  lastUpdated: false,
  title: 'rustflow',
  description: 'Open-source workflow orchestration for Python and Rust.',
  head: [
    ['link', { rel: 'icon', type: 'image/svg+xml', href: `${base}favicon.svg` }],
    ['meta', { name: 'theme-color', content: '#f97316' }],
    ['meta', { property: 'og:type', content: 'website' }],
  ],
  transformHead({ pageData }) {
    const zh = pageData.relativePath.startsWith('zh/')
    const image = zh ? 'orders-zh.png' : 'orders-en.png'
    return [
      ['meta', { property: 'og:title', content: pageData.title + ' · rustflow' }],
      ['meta', { property: 'og:description', content: pageData.description || (zh
        ? '使用 Python 或 Rust 编写工作流，在同一进程中启动调度器、API 和 Web 工作台。'
        : 'Write workflows in Python or Rust. Run the scheduler, API and dashboard in one binary.') }],
      ['meta', { property: 'og:image', content: 'https://raw.githubusercontent.com/BAIGUANGMEI/rustflow/main/docs/assets/' + image }],
    ]
  },
  themeConfig: {
    version,
    logo: '/logo.svg',
    siteTitle: 'rustflow',
    search: {
      provider: 'local',
      options: {
        locales: {
          zh: {
            translations: {
              button: {
                buttonText: '搜索文档',
                buttonAriaLabel: '搜索文档',
              },
              modal: {
                noResultsText: '未找到相关结果',
                resetButtonTitle: '清除查询条件',
                footer: {
                  selectText: '选择',
                  navigateText: '切换',
                  closeText: '关闭',
                },
              },
            },
          },
        },
      },
    },
    socialLinks: [
      { icon: 'github', link: 'https://github.com/BAIGUANGMEI/rustflow' },
    ],
  },
  locales: {
    root: {
      label: 'English',
      lang: 'en-US',
      title: 'rustflow',
      description: 'Open-source workflow orchestration for Python and Rust.',
      themeConfig: {
        nav: [
          { text: 'Guide', link: '/guide/getting-started', activeMatch: '^/guide/(?!benchmarks)' },
          { text: 'API', link: '/api/reference', activeMatch: '^/api/' },
          { text: 'Benchmarks', link: '/guide/benchmarks' },
          { text: 'Demo', link: '/demo' },
          { text: 'Changelog', link: '/changelog' },
        ],
        sidebar: {
          '/guide/': [
            {
              text: 'Introduction',
              items: [
                { text: 'Getting Started', link: '/guide/getting-started' },
                { text: 'Quickstart', link: '/guide/quickstart' },
                { text: 'Architecture', link: '/guide/architecture' },
              ],
            },
            {
              text: 'SDKs & Tooling',
              items: [
                { text: 'Python SDK (PyO3)', link: '/guide/sdk-python' },
                { text: 'Rust SDK & CLI', link: '/guide/sdk-rust-cli' },
              ],
            },
            {
              text: 'Operations',
              items: [
                { text: 'Deployment & Config', link: '/guide/deployment' },
                { text: 'Benchmarks', link: '/guide/benchmarks' },
              ],
            },
          ],
          '/api/': [
            {
              text: 'API Reference',
              items: [
                { text: 'REST, SSE, Webhooks & gRPC', link: '/api/reference' },
                { text: 'Interactive Sandbox', link: '/demo' },
              ],
            },
          ],
        },
        editLink: {
          pattern: 'https://github.com/BAIGUANGMEI/rustflow/edit/main/website/:path',
          text: 'Edit this page on GitHub',
        },
        footer: {
          message: 'Open source under Apache-2.0 or MIT.',
          copyright: 'Copyright © 2026 rustflow contributors',
        },
      },
    },
    zh: {
      label: '简体中文',
      lang: 'zh-CN',
      link: '/zh/',
      title: 'rustflow',
      description: '面向 Python 和 Rust 的开源工作流编排引擎。',
      themeConfig: {
        nav: [
          { text: '指南', link: '/zh/guide/getting-started', activeMatch: '^/zh/guide/(?!benchmarks)' },
          { text: 'API', link: '/zh/api/reference', activeMatch: '^/zh/api/' },
          { text: '性能基准', link: '/zh/guide/benchmarks' },
          { text: '演示', link: '/zh/demo' },
          { text: '更新日志', link: '/zh/changelog' },
        ],
        sidebar: {
          '/zh/guide/': [
            {
              text: '入门介绍',
              items: [
                { text: '项目概览', link: '/zh/guide/getting-started' },
                { text: '快速开始', link: '/zh/guide/quickstart' },
                { text: '系统架构', link: '/zh/guide/architecture' },
              ],
            },
            {
              text: 'SDK 与命令行',
              items: [
                { text: 'Python SDK (PyO3)', link: '/zh/guide/sdk-python' },
                { text: 'Rust SDK 与 CLI', link: '/zh/guide/sdk-rust-cli' },
              ],
            },
            {
              text: '部署与性能',
              items: [
                { text: '部署与运维配置', link: '/zh/guide/deployment' },
                { text: '性能基准报告', link: '/zh/guide/benchmarks' },
              ],
            },
          ],
          '/zh/api/': [
            {
              text: 'API 参考',
              items: [
                { text: 'REST、SSE、Webhook 与 gRPC', link: '/zh/api/reference' },
                { text: '在线交互沙盒', link: '/zh/demo' },
              ],
            },
          ],
        },
        outlineTitle: '本页目录',
        lastUpdatedText: '最后更新',
        docFooter: {
          prev: '上一页',
          next: '下一页',
        },
        returnToTopLabel: '返回顶部',
        darkModeSwitchLabel: '外观',
        lightModeSwitchTitle: '切换到浅色模式',
        darkModeSwitchTitle: '切换到深色模式',
        sidebarMenuLabel: '菜单',
        langMenuLabel: '切换语言',
        editLink: {
          pattern: 'https://github.com/BAIGUANGMEI/rustflow/edit/main/website/:path',
          text: '在 GitHub 上编辑此页',
        },
        footer: {
          message: '采用 Apache-2.0 或 MIT 许可。',
          copyright: 'Copyright © 2026 rustflow contributors',
        },
      },
    },
  },
})
