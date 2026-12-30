(() => {
  'use strict';

  /* ── Declarative Registries ─────────────────────────────────────────── */

  const SSE_URL = document.documentElement.dataset.sseUrl || '/api/v1/events/stream';

  const STATE_META = {
    scheduled: { color: '#38bdf8', badge: 'badge-info', label: 'Scheduled' },
    pending: { color: '#818cf8', badge: 'badge-violet', label: 'Pending' },
    running: { color: '#f97316', badge: 'badge-accent', label: 'Running' },
    paused: { color: '#94a3b8', badge: 'badge-neutral', label: 'Paused' },
    awaiting_retry: { color: '#f59e0b', badge: 'badge-warn', label: 'AwaitingRetry' },
    awaiting_concurrency_slot: { color: '#eab308', badge: 'badge-warn', label: 'AwaitingSlot' },
    cancelling: { color: '#fb7185', badge: 'badge-bad', label: 'Cancelling' },
    completed: { color: '#10b981', badge: 'badge-ok', label: 'Completed' },
    failed: { color: '#f43f5e', badge: 'badge-bad', label: 'Failed' },
    crashed: { color: '#e11d48', badge: 'badge-bad', label: 'Crashed' },
    cancelled: { color: '#64748b', badge: 'badge-neutral', label: 'Cancelled' },
  };

  const TERMINAL_STATES = new Set(['completed', 'failed', 'crashed', 'cancelled']);

  const RUN_FILTER_STATES = [
    '',
    'running',
    'scheduled',
    'pending',
    'completed',
    'failed',
    'crashed',
    'cancelled',
  ];

  const POOL_TEMPLATE_PRESETS = {
    process: {
      command: ['python', '{{ flow_run.parameters.script }}'],
      env: { RUSTFLOW_ENV: 'prod' },
    },
    docker: {
      image: 'python:3.12-slim',
      command: ['python', '-m', 'pipeline'],
      env: { PYTHONUNBUFFERED: '1' },
    },
    kubernetes: {
      namespace: 'rustflow-workers',
      service_account: 'rustflow-worker',
      image: 'ghcr.io/example/rustflow-worker:latest',
      command: ['python', '-m', 'pipeline'],
    },
  };

  const AUTOMATION_PRESETS = {
    reactive_webhook: {
      name: 'webhook-trigger-deployment',
      enabled: true,
      trigger: {
        kind: 'reactive',
        event_name_prefix: 'rustflow.webhook.deploy-trigger',
        threshold: 2,
        within_ms: 60000,
      },
      actions: [
        {
          kind: 'log_alert',
          level: 'info',
          message: 'Webhook threshold reached',
        },
      ],
    },
    proactive_sla: {
      name: 'flow-sla-watchdog',
      enabled: true,
      trigger: {
        kind: 'proactive',
        after_event_prefix: 'rustflow.flow-run.running',
        expect_event_prefix: 'rustflow.flow-run.completed',
        resource_kind: 'flow_run',
        within_ms: 300000,
      },
      actions: [
        {
          kind: 'log_alert',
          level: 'warn',
          message: 'SLA exceeded 5m',
        },
      ],
    },
    reactive_failure: {
      name: 'alert-on-flow-failure',
      enabled: true,
      trigger: {
        kind: 'reactive',
        event_name_prefix: 'rustflow.flow-run.failed',
        resource_kind: 'flow_run',
        threshold: 1,
        within_ms: 60000,
      },
      actions: [
        {
          kind: 'log_alert',
          level: 'error',
          message: 'Flow run entered Failed state',
        },
      ],
    },
  };

  const ICONS = {
    overview: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><rect x="1.8" y="1.8" width="5" height="5" rx="1"/><rect x="9.2" y="1.8" width="5" height="5" rx="1"/><rect x="1.8" y="9.2" width="5" height="5" rx="1"/><rect x="9.2" y="9.2" width="5" height="5" rx="1"/></svg>',
    runs: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><circle cx="8" cy="8" r="6"/><path d="M6.6 5.6 10.6 8l-4 2.4V5.6Z"/></svg>',
    deployments: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M8 1.8 14 5l-6 3.2L2 5l6-3.2Z"/><path d="m2 8 6 3.2L14 8"/><path d="m2 11 6 3.2L14 11"/></svg>',
    pools: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="2.2" width="12" height="4.4" rx="1"/><rect x="2" y="9.4" width="12" height="4.4" rx="1"/><path d="M4.8 4.4h.01M4.8 11.6h.01"/></svg>',
    concurrency: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M2 5h8M12 5h2M2 11h3M7 11h7"/><circle cx="11" cy="5" r="1.4"/><circle cx="6" cy="11" r="1.4"/></svg>',
    automations: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M9 1.6 3.4 9h4.1L7 14.4 12.6 7H8.5L9 1.6Z"/></svg>',
    variables: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="7" width="12" height="7" rx="1.4"/><path d="M5 7V5a3 3 0 0 1 6 0v2"/></svg>',
    events: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M1.8 8h2.6l1.7-4.5 2.4 9 1.8-4.5h3.9"/></svg>',
    logs: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="2.2" width="12" height="11.6" rx="1.4"/><path d="M4.8 6h6.4M4.8 8.6h6.4M4.8 11.2h4"/></svg>',
    blocks: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><rect x="1.8" y="1.8" width="5.2" height="5.2" rx="1"/><rect x="9" y="1.8" width="5.2" height="5.2" rx="1"/><rect x="5.4" y="9" width="5.2" height="5.2" rx="1"/></svg>',
    access: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M8 1.8 13 3.8v4c0 3-2.1 5.4-5 6.4-2.9-1-5-3.4-5-6.4v-4l5-2Z"/><path d="m5.8 8 1.5 1.5 3-3"/></svg>',
    tasks: '<svg viewBox="0 0 14 14" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M2 3.5h10M2 7h7M2 10.5h8.5"/></svg>',
    webhook: '<svg viewBox="0 0 14 14" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M5.5 8.5 8.5 5.5"/><path d="M6.8 3.2 8.2 1.8a2.8 2.8 0 0 1 4 4L10.8 7.2"/><path d="M7.2 10.8 5.8 12.2a2.8 2.8 0 0 1-4-4L3.2 6.8"/></svg>',
    sun: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"><circle cx="8" cy="8" r="3"/><path d="M8 1.5v1.6M8 12.9v1.6M1.5 8h1.6M12.9 8h1.6M3.4 3.4l1.1 1.1M11.5 11.5l1.1 1.1M12.6 3.4l-1.1 1.1M4.5 11.5l-1.1 1.1"/></svg>',
    moon: '<svg viewBox="0 0 16 16" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M13.2 9.8A5.6 5.6 0 0 1 6.2 2.8a5.6 5.6 0 1 0 7 7Z"/></svg>',
    copy: '<svg viewBox="0 0 14 14" width="12" height="12" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><rect x="4.6" y="4.6" width="7.2" height="7.2" rx="1.2"/><path d="M9.4 4.6V2.8A1.2 1.2 0 0 0 8.2 1.6H2.8a1.2 1.2 0 0 0-1.2 1.2v5.4a1.2 1.2 0 0 0 1.2 1.2h1.8"/></svg>',
    close: '<svg viewBox="0 0 16 16" width="16" height="16" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round"><path d="m4 4 8 8M12 4l-8 8"/></svg>',
    plus: '<svg viewBox="0 0 14 14" width="13" height="13" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><path d="M7 2.2v9.6M2.2 7h9.6"/></svg>',
    play: '<svg viewBox="0 0 14 14" width="12" height="12" fill="currentColor"><path d="M3.5 2.4 11 7l-7.5 4.6V2.4Z"/></svg>',
  };

  const NAV_ITEMS = [
    { id: 'overview', section: 'monitor', icon: 'overview', labelKey: 'nav.overview' },
    { id: 'runs', section: 'monitor', icon: 'runs', labelKey: 'nav.runs', countKey: 'runs' },
    { id: 'events', section: 'monitor', icon: 'events', labelKey: 'nav.events', countKey: 'events' },
    { id: 'logs', section: 'monitor', icon: 'logs', labelKey: 'nav.logs' },
    { id: 'deployments', section: 'operate', icon: 'deployments', labelKey: 'nav.deployments', countKey: 'deployments' },
    { id: 'pools', section: 'operate', icon: 'pools', labelKey: 'nav.pools', countKey: 'pools' },
    { id: 'concurrency', section: 'operate', icon: 'concurrency', labelKey: 'nav.concurrency', countKey: 'limits' },
    { id: 'automations', section: 'operate', icon: 'automations', labelKey: 'nav.automations', countKey: 'automations' },
    { id: 'blocks', section: 'operate', icon: 'blocks', labelKey: 'nav.blocks', countKey: 'blocks' },
    { id: 'variables', section: 'operate', icon: 'variables', labelKey: 'nav.variables', countKey: 'variables' },
    { id: 'access', section: 'operate', icon: 'access', labelKey: 'nav.access' },
  ];

  const I18N = {
    en: {
      'brand.subtitle': 'Orchestration Workbench',
      'section.monitor': 'Monitor',
      'section.operate': 'Operate',
      'nav.overview': 'Overview',
      'nav.runs': 'Flow Runs',
      'nav.deployments': 'Flows & Deployments',
      'nav.pools': 'Work Pools',
      'nav.concurrency': 'Concurrency',
      'nav.automations': 'Automations',
      'nav.variables': 'Variables & Secrets',
      'nav.events': 'Event Stream',
      'nav.logs': 'Global Logs',
      'nav.blocks': 'Blocks',
      'nav.access': 'Access & Audit',
      'sidebar.runtime': 'Runtime',
      'sidebar.storage': 'Storage',
      'sidebar.broker': 'Broker',
      'sidebar.metrics': 'Prometheus /metrics',
      'sidebar.apiDocs': 'API Docs (/docs)',
      'topbar.search': 'Search runs, flows...',
      'sse.live': 'Live',
      'sse.connecting': 'SSE…',
      'sse.reconnecting': 'Retry',
      'sse.paused': 'Paused',
      'title.overview': 'Overview',
      'sub.overview': 'Real-time execution health, throughput, and event activity',
      'title.runs': 'Flow Runs',
      'sub.runs': 'Filter, inspect task timelines, audit transitions, and read logs',
      'title.deployments': 'Flows & Deployments',
      'sub.deployments': 'Manage schedules, default parameters, and manual triggers',
      'title.pools': 'Work Pools & Workers',
      'sub.pools': 'Execution pools, job templates, and live worker heartbeats',
      'title.concurrency': 'Concurrency Limits',
      'sub.concurrency': 'Global slot budgets and TTL lease utilization',
      'title.automations': 'Automations & Webhooks',
      'sub.automations': 'Reactive sliding-window rules, proactive SLA timers, and webhook ingress',
      'title.variables': 'Variables & Secrets',
      'sub.variables': 'Global configuration values and AES-256-GCM encrypted secrets',
      'title.events': 'Event Stream',
      'sub.events': 'Real-time SSE feed and historical domain event explorer',
      'title.logs': 'Global Logs',
      'sub.logs': 'Cross-run log search and real-time SSE tailing',
      'title.blocks': 'Typed Blocks & Connectors',
      'sub.blocks': 'Schema-validated connectors with AES-256-GCM secret field encryption',
      'title.access': 'Access & Audit',
      'sub.access': 'RBAC identity, workspaces, API keys, and audit logs',
      'kpi.flowRuns': 'Flow Runs',
      'kpi.taskRuns': 'Task Runs',
      'kpi.events': 'Events Ingested',
      'kpi.automations': 'Automations Fired',
      'kpi.successRate': 'success',
      'kpi.active': 'active',
      'kpi.failed': 'failed',
      'kpi.crashed': 'crashed',
      'kpi.completed': 'completed',
      'kpi.webhooks': 'webhooks',
      'kpi.enabledRules': 'enabled rules',
      'kpi.workPools': 'work pools',
      'kpi.onlineWorkers': 'workers online',
      'kpi.limits': 'limits',
      'ov.durationTitle': 'Recent Run Duration Timeline',
      'ov.durationSub': 'Click any bar to open the run inspector',
      'ov.distTitle': 'State Distribution',
      'ov.distSub': 'Breakdown across loaded flow runs',
      'ov.recentRuns': 'Recent Flow Runs',
      'ov.viewAll': 'View all →',
      'ov.liveFeed': 'Live Event Stream',
      'ov.testWebhook': 'Test Webhook',
      'ov.fullStream': 'Full stream →',
      'ov.total': 'total',
      'col.run': 'Run',
      'col.flow': 'Flow',
      'col.deployment': 'Deployment',
      'col.state': 'State',
      'col.duration': 'Duration',
      'col.when': 'Started / Created',
      'col.version': 'Ver',
      'col.actions': 'Actions',
      'col.name': 'Name',
      'col.pool': 'Work Pool',
      'col.schedule': 'Schedule',
      'col.active': 'Active',
      'col.tag': 'Tag',
      'col.utilization': 'Utilization',
      'col.decay': 'Decay / s',
      'col.updated': 'Updated',
      'col.labels': 'Labels',
      'col.id': 'ID',
      'col.task': 'Task',
      'col.attempt': 'Attempt',
      'col.cache': 'Cache / Data Ref',
      'btn.inspect': 'Inspect',
      'btn.cancel': 'Cancel',
      'btn.edit': 'Edit',
      'btn.run': 'Run',
      'btn.rerun': 'Re-run',
      'btn.refresh': 'Refresh',
      'btn.close': 'Close',
      'btn.save': 'Save',
      'btn.send': 'Send',
      'btn.copy': 'Copy',
      'btn.download': 'Download .log',
      'btn.newDeployment': 'New Deployment',
      'btn.newPool': 'New Work Pool',
      'btn.newLimit': 'New / Update Limit',
      'btn.newAutomation': 'New Automation',
      'btn.newVariable': 'New Variable',
      'btn.newBlock': 'New Block',
      'btn.newKey': 'New API Key',
      'btn.newWorkspace': 'New Workspace',
      'btn.backfill': 'Backfill',
      'btn.reveal': 'Reveal',
      'btn.delete': 'Delete',
      'btn.webhookTester': 'Webhook Tester',
      'btn.pause': 'Pause',
      'btn.resume': 'Resume',
      'btn.clear': 'Clear',
      'btn.queryHistory': 'Query History',
      'btn.prev': 'Prev',
      'btn.next': 'Next',
      'btn.inspectRun': 'Inspect Flow Run →',
      'all': 'All',
      'allFlows': 'All Flows',
      'manual': 'manual',
      'noRuns': 'No flow runs match the current filter.',
      'noEvents': 'No events captured yet.',
      'noTasks': 'No task runs recorded for this flow run.',
      'noTransitions': 'No state transitions recorded.',
      'noLogs': 'No log entries match the current filter.',
      'drawer.tasks': 'Tasks & Timeline',
      'drawer.artifacts': 'Artifacts',
      'drawer.transitions': 'State Transitions',
      'drawer.logs': 'Logs',
      'drawer.json': 'Parameters & JSON',
      'drawer.parameters': 'Parameters',
      'drawer.rawPayload': 'Raw Flow Run JSON',
      'noArtifacts': 'No artifacts recorded for this flow run.',
      'noBlocks': 'No blocks configured yet.',
      'modal.metrics': 'Prometheus Metrics Snapshot',
      'modal.triggerTitle': 'Trigger Deployment Run',
      'modal.depTitle': 'Create / Update Deployment',
      'modal.poolTitle': 'Create / Update Work Pool',
      'modal.limitTitle': 'Create / Update Concurrency Limit',
      'modal.autoTitle': 'Create / Update Automation',
      'modal.webhookTitle': 'Inbound Webhook Tester',
      'modal.cancelTitle': 'Cancel Flow Run',
      'copied': 'Copied to clipboard',
      'copyFailed': 'Copy failed',
      'invalidJson': 'Invalid JSON payload',
      'saved': 'Saved successfully',
      'triggered': 'Run scheduled',
      'cancelled': 'Cancellation requested',
      'liveMode': 'Live SSE',
      'historyMode': 'History',
      'selectEvent': 'Select an event to inspect its payload and metadata.',
      'online': 'online',
      'offline': 'offline',
      'paused': 'paused',
      'registeredFlows': 'Registered Flows',
      'workers': 'Workers',
      'noWorkers': 'No workers registered in this pool yet.',
      'jobTemplate': 'Base Job Template',
      'noDeployments': 'No deployments registered yet.',
      'noPools': 'No work pools configured yet.',
      'noLimits': 'No concurrency limits configured yet.',
      'noAutomations': 'No automations configured yet.',
      'noVariables': 'No variables configured yet.',
      'subflows': 'Subflows',
    },
    zh: {
      'brand.subtitle': '编排控制台',
      'section.monitor': '监控',
      'section.operate': '运维',
      'nav.overview': '总览',
      'nav.runs': '运行记录',
      'nav.deployments': '流程与部署',
      'nav.pools': '资源池',
      'nav.concurrency': '并发限额',
      'nav.automations': '自动化规则',
      'nav.variables': '变量与密钥',
      'nav.events': '事件流',
      'nav.logs': '全局日志',
      'nav.blocks': '凭证与 Blocks',
      'nav.access': '权限与审计',
      'sidebar.runtime': '运行时',
      'sidebar.storage': '存储',
      'sidebar.broker': '事件总线',
      'sidebar.metrics': 'Prometheus /metrics',
      'sidebar.apiDocs': 'API 文档 (/docs)',
      'topbar.search': '搜索运行或流程...',
      'sse.live': '实时',
      'sse.connecting': '连接中',
      'sse.reconnecting': '重连中',
      'sse.paused': '已暂停',
      'title.overview': '总览仪表盘',
      'sub.overview': '实时执行健康度、耗时趋势与事件动态',
      'title.runs': '运行记录',
      'sub.runs': '多维筛选、查看任务甘特图、状态审计链与日志',
      'title.deployments': '流程与部署',
      'sub.deployments': '管理调度策略、默认参数与手动触发',
      'title.pools': '资源池与 Worker',
      'sub.pools': '执行池配置、作业模板与在线心跳状态',
      'title.concurrency': '并发限额',
      'sub.concurrency': '全局槽位配额与租约占用监控',
      'title.automations': '自动化与 Webhook',
      'sub.automations': 'Reactive 滑窗触发、Proactive SLA 超时规则与 Webhook 测试',
      'title.variables': '变量与密钥',
      'sub.variables': '全局配置项与可选 AES-256-GCM 静态加密密钥',
      'title.events': '事件流',
      'sub.events': '实时 SSE 订阅与历史领域事件检索',
      'title.logs': '全局日志',
      'sub.logs': '跨运行日志检索与实时 SSE 日志尾随',
      'title.blocks': 'Blocks 凭证与连接器',
      'sub.blocks': 'Schema 强校验连接器与 AES-256-GCM 密钥字段加密',
      'title.access': '权限与审计',
      'sub.access': 'RBAC 身份信息、Workspace、API Keys 与审计日志',
      'kpi.flowRuns': 'Flow Runs',
      'kpi.taskRuns': 'Task Runs',
      'kpi.events': '摄取事件数',
      'kpi.automations': '自动化触发',
      'kpi.successRate': '成功率',
      'kpi.active': '运行中',
      'kpi.failed': '失败',
      'kpi.crashed': '崩溃',
      'kpi.completed': '已完成',
      'kpi.webhooks': 'Webhooks',
      'kpi.enabledRules': '启用规则',
      'kpi.workPools': '资源池',
      'kpi.onlineWorkers': '在线 Worker',
      'kpi.limits': '限额项',
      'ov.durationTitle': '近期运行耗时分布',
      'ov.durationSub': '点击柱体打开运行详情抽屉',
      'ov.distTitle': '状态分布',
      'ov.distSub': '基于当前加载的 Flow Runs 统计',
      'ov.recentRuns': '近期 Flow Runs',
      'ov.viewAll': '查看全部 →',
      'ov.liveFeed': '实时事件流',
      'ov.testWebhook': '测试 Webhook',
      'ov.fullStream': '完整事件流 →',
      'ov.total': '总计',
      'col.run': '运行实例',
      'col.flow': '所属流程',
      'col.deployment': '部署',
      'col.state': '状态',
      'col.duration': '耗时',
      'col.when': '开始 / 创建时间',
      'col.version': '版本',
      'col.actions': '操作',
      'col.name': '名称',
      'col.pool': '资源池',
      'col.schedule': '调度',
      'col.active': '启用',
      'col.tag': '标签',
      'col.utilization': '槽位占用',
      'col.decay': '衰减速率/s',
      'col.updated': '更新时间',
      'col.labels': '标签元数据',
      'col.id': 'ID',
      'col.task': '任务',
      'col.attempt': '尝试',
      'col.cache': '缓存 / 数据引用',
      'btn.inspect': '详情',
      'btn.cancel': '取消',
      'btn.edit': '编辑',
      'btn.run': '运行',
      'btn.rerun': '重跑',
      'btn.refresh': '刷新',
      'btn.close': '关闭',
      'btn.save': '保存',
      'btn.send': '发送',
      'btn.copy': '复制',
      'btn.download': '下载 .log',
      'btn.newDeployment': '新建部署',
      'btn.newPool': '新建资源池',
      'btn.newLimit': '新建 / 更新限额',
      'btn.newAutomation': '新建规则',
      'btn.newVariable': '新建变量',
      'btn.newBlock': '新建 Block',
      'btn.newKey': '新建 API Key',
      'btn.newWorkspace': '新建 Workspace',
      'btn.backfill': '补数',
      'btn.reveal': '显示',
      'btn.delete': '删除',
      'btn.webhookTester': 'Webhook 测试',
      'btn.pause': '暂停',
      'btn.resume': '恢复',
      'btn.clear': '清空',
      'btn.queryHistory': '查询历史',
      'btn.prev': '上一页',
      'btn.next': '下一页',
      'btn.inspectRun': '查看运行详情 →',
      'all': '全部',
      'allFlows': '全部流程',
      'manual': '手动',
      'noRuns': '没有符合筛选条件的运行记录。',
      'noEvents': '暂无事件记录。',
      'noTasks': '该运行暂无 Task Run 记录。',
      'noTransitions': '暂无状态迁移记录。',
      'noLogs': '没有符合过滤条件的日志。',
      'drawer.tasks': '任务与拓扑',
      'drawer.artifacts': '产出物',
      'drawer.transitions': '状态迁移链',
      'drawer.logs': '日志控制台',
      'drawer.json': '参数与 JSON',
      'drawer.parameters': '输入参数',
      'drawer.rawPayload': '原始 Flow Run JSON',
      'noArtifacts': '该运行暂无 Artifact 产出物。',
      'noBlocks': '暂无已配置的 Block。',
      'modal.metrics': 'Prometheus 指标快照',
      'modal.triggerTitle': '触发部署运行',
      'modal.depTitle': '创建 / 更新部署',
      'modal.poolTitle': '创建 / 更新资源池',
      'modal.limitTitle': '创建 / 更新并发限额',
      'modal.autoTitle': '创建 / 更新自动化规则',
      'modal.webhookTitle': '入站 Webhook 测试器',
      'modal.cancelTitle': '取消运行',
      'copied': '已复制到剪贴板',
      'copyFailed': '复制失败',
      'invalidJson': 'JSON 格式不正确',
      'saved': '保存成功',
      'triggered': '已创建调度运行',
      'cancelled': '已发送取消请求',
      'liveMode': '实时 SSE',
      'historyMode': '历史查询',
      'selectEvent': '点击左侧事件查看完整 Payload 与元数据。',
      'online': '在线',
      'offline': '离线',
      'paused': '已暂停',
      'registeredFlows': '已注册 Flows',
      'workers': 'Workers',
      'noWorkers': '该资源池暂无注册 Worker。',
      'jobTemplate': 'Base Job Template',
      'noDeployments': '暂无部署记录。',
      'noPools': '暂无资源池。',
      'noLimits': '暂无并发限额。',
      'noAutomations': '暂无自动化规则。',
      'noVariables': '暂无变量记录。',
      'subflows': '子流程',
    },
  };

  /* ── Mutable Application State ──────────────────────────────────────── */

  const state = {
    lang: localStorage.getItem('rf_lang') === 'zh' ? 'zh' : 'en',
    theme: localStorage.getItem('rf_theme') === 'light' ? 'light' : 'dark',
    apiKey: localStorage.getItem('rf_api_key') || '',
    workspace: localStorage.getItem('rf_workspace') || '',
    authPrompted: false,
    view: 'overview',
    refreshMs: 5000,
    globalSearch: '',
    stats: null,
    flows: [],
    runs: [],
    overviewRuns: [],
    deployments: [],
    pools: [],
    workersByPool: {},
    queuesByPool: {},
    limits: [],
    automations: [],
    variables: [],
    revealedVars: {},
    blockTypes: [],
    blocks: [],
    revealedBlocks: {},
    globalLogs: [],
    globalLogsMode: 'history',
    globalLogsFilter: { q: '', level: '', flow_run_id: '' },
    globalLogEventSource: null,
    whoami: null,
    apiKeys: [],
    workspaces: [],
    auditLogs: [],
    accessError: '',
    liveEvents: [],
    historyEvents: [],
    eventsMode: 'live',
    eventsPaused: false,
    eventsFilter: { name_prefix: '', resource_kind: '' },
    selectedEventId: null,
    sseStatus: 'connecting',
    runsFilter: {
      state_type: '',
      flow_id: '',
      limit: 50,
      offset: 0,
    },
    drawer: {
      open: false,
      runId: null,
      tab: 'tasks',
      loading: false,
      flowRun: null,
      taskRuns: [],
      artifacts: [],
      tasksView: 'gantt',
      subflows: [],
      transitions: [],
      logs: [],
      logLevel: 'ALL',
      logSearch: '',
      logTaskId: '',
      logStreamActive: false,
      logEventSource: null,
    },
    refreshTimer: null,
    sseSource: null,
  };

  const $ = (sel) => document.querySelector(sel);

  function t(key) {
    return (I18N[state.lang] && I18N[state.lang][key]) || I18N.en[key] || key;
  }

  /* ── Utilities ──────────────────────────────────────────────────────── */

  function escHtml(v) {
    return String(v ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function stateMeta(st) {
    return STATE_META[st] || { color: '#94a3b8', badge: 'badge-neutral', label: String(st || 'unknown') };
  }

  function badgeHtml(st) {
    const m = stateMeta(st);
    return `<span class="badge ${m.badge}"><span class="badge-dot"></span>${escHtml(m.label)}</span>`;
  }

  function shortId(id) {
    if (!id) return '—';
    const s = String(id);
    return s.length > 10 ? `${s.slice(0, 8)}…` : s;
  }

  function idChip(id) {
    if (!id) return '—';
    return `<button type="button" class="id-chip" data-action="copy" data-copy="${escHtml(id)}" title="${escHtml(id)}">${escHtml(shortId(id))}${ICONS.copy}</button>`;
  }

  function flowLabel(flowId) {
    const f = state.flows.find((x) => x.id === flowId);
    return f ? `${f.namespace}/${f.name}` : shortId(flowId);
  }

  function poolLabel(poolId) {
    if (!poolId) return '—';
    const p = state.pools.find((x) => x.id === poolId);
    return p ? p.name : shortId(poolId);
  }

  function depLabel(depId) {
    if (!depId) return '';
    const d = state.deployments.find((x) => x.id === depId);
    return d ? d.name : shortId(depId);
  }

  function formatDurationMs(ms) {
    if (ms == null || Number.isNaN(ms) || ms < 0) return '—';
    if (ms < 1000) return `${Math.round(ms)}ms`;
    if (ms < 60000) return `${(ms / 1000).toFixed(ms < 10000 ? 2 : 1)}s`;
    const mins = Math.floor(ms / 60000);
    const secs = Math.floor((ms % 60000) / 1000);
    if (mins < 60) return `${mins}m ${secs}s`;
    const hrs = Math.floor(mins / 60);
    return `${hrs}h ${mins % 60}m`;
  }

  function runDurationMs(r) {
    if (!r) return null;
    const start = r.start_time ? Date.parse(r.start_time) : null;
    if (start == null) return null;
    const end = r.end_time ? Date.parse(r.end_time) : (TERMINAL_STATES.has(r.state_type) ? null : Date.now());
    if (end == null) return null;
    return Math.max(0, end - start);
  }

  function fmtRelTime(iso) {
    if (!iso) return '—';
    const ts = Date.parse(iso);
    if (Number.isNaN(ts)) return String(iso);
    const diff = Math.round((Date.now() - ts) / 1000);
    if (diff < -1) {
      const ahead = Math.abs(diff);
      return ahead < 60 ? `in ${ahead}s` : ahead < 3600 ? `in ${Math.floor(ahead / 60)}m` : `in ${Math.floor(ahead / 3600)}h`;
    }
    if (diff < 5) return state.lang === 'zh' ? '刚刚' : 'just now';
    if (diff < 60) return `${diff}s`;
    if (diff < 3600) return `${Math.floor(diff / 60)}m`;
    if (diff < 86400) return `${Math.floor(diff / 3600)}h`;
    return `${Math.floor(diff / 86400)}d`;
  }

  function fmtClock(iso) {
    if (!iso) return '—';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    return d.toISOString().slice(11, 23);
  }

  function fmtIsoShort(iso) {
    if (!iso) return '—';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    return d.toISOString().replace('T', ' ').slice(0, 19);
  }

  function formatSchedule(sched) {
    if (!sched) return `<span class="pill-tag">${escHtml(t('manual'))}</span>`;
    if (sched.kind === 'cron') {
      return `<span class="pill-tag mono">cron: ${escHtml(sched.expression)} (${escHtml(sched.timezone || 'UTC')})</span>`;
    }
    if (sched.kind === 'interval') {
      return `<span class="pill-tag mono">every ${escHtml(sched.seconds)}s</span>`;
    }
    if (sched.kind === 'rrule') {
      return `<span class="pill-tag mono">rrule: ${escHtml(sched.rrule)}</span>`;
    }
    return `<span class="pill-tag mono">${escHtml(JSON.stringify(sched))}</span>`;
  }

  function summarizeTrigger(spec) {
    if (!spec) return '—';
    if (spec.kind === 'reactive') {
      const parts = [
        `<strong>${escHtml(spec.event_name_prefix)}</strong>`,
        `≥ ${escHtml(spec.threshold ?? 1)}`,
        `in ${escHtml(formatDurationMs(spec.within_ms))}`,
      ];
      if (spec.resource_kind) parts.push(`kind=${escHtml(spec.resource_kind)}`);
      if (spec.group_by_resource) parts.push('group_by=resource');
      return parts.join(' · ');
    }
    if (spec.kind === 'proactive') {
      const parts = [
        `after <strong>${escHtml(spec.after_event_prefix)}</strong>`,
        `expect <strong>${escHtml(spec.expect_event_prefix)}</strong>`,
        `within ${escHtml(formatDurationMs(spec.within_ms))}`,
      ];
      if (spec.resource_kind) parts.push(`kind=${escHtml(spec.resource_kind)}`);
      return parts.join(' · ');
    }
    return escHtml(JSON.stringify(spec));
  }

  function summarizeAction(act) {
    if (!act) return '';
    if (act.kind === 'trigger_deployment') {
      return `trigger_deployment (${escHtml(depLabel(act.deployment_id))})`;
    }
    if (act.kind === 'cancel_flow_run') {
      return `cancel_flow_run${act.reason ? `: ${escHtml(act.reason)}` : ''}`;
    }
    if (act.kind === 'webhook') {
      return `webhook → ${escHtml(act.url)}`;
    }
    if (act.kind === 'log_alert') {
      return `log_alert [${escHtml(act.level || 'info')}]: ${escHtml(act.message || '')}`;
    }
    return escHtml(act.kind || 'action');
  }

  async function apiFetch(path, options = {}) {
    const headers = Object.assign({}, options.headers || {});
    if (options.body !== undefined && !headers['Content-Type']) {
      headers['Content-Type'] = 'application/json';
    }
    if (state.apiKey) {
      headers['Authorization'] = `Bearer ${state.apiKey}`;
    }
    if (state.workspace) {
      headers['X-Rustflow-Workspace'] = state.workspace;
    }
    const resp = await fetch(path, Object.assign({}, options, { headers }));
    const text = await resp.text();
    let data = null;
    try {
      data = text ? JSON.parse(text) : null;
    } catch {
      data = text;
    }
    if (resp.status === 401 && !state.authPrompted) {
      state.authPrompted = true;
      openAuthModal();
    }
    if (!resp.ok) {
      const msg = data && typeof data === 'object' && data.error ? data.error : `${resp.status} ${resp.statusText}`;
      throw new Error(msg);
    }
    return data;
  }

  function toast(message, kind = 'ok') {
    const stack = $('#toastStack');
    if (!stack) return;
    const el = document.createElement('div');
    el.className = `toast ${kind}`;
    el.textContent = message;
    stack.appendChild(el);
    setTimeout(() => {
      el.style.opacity = '0';
      el.style.transition = 'opacity 0.2s ease';
      setTimeout(() => el.remove(), 220);
    }, 3200);
  }

  async function copyText(text) {
    try {
      await navigator.clipboard.writeText(String(text));
      toast(t('copied'), 'ok');
    } catch {
      const ta = document.createElement('textarea');
      ta.value = String(text);
      document.body.appendChild(ta);
      ta.select();
      const ok = document.execCommand('copy');
      ta.remove();
      toast(ok ? t('copied') : t('copyFailed'), ok ? 'ok' : 'bad');
    }
  }

  /* ── Theme, Lang, Navigation ────────────────────────────────────────── */

  function applyThemeAndLang() {
    document.documentElement.setAttribute('data-theme', state.theme);
    document.documentElement.setAttribute('lang', state.lang === 'zh' ? 'zh-CN' : 'en');
    const themeIcon = $('#themeIcon');
    if (themeIcon) themeIcon.innerHTML = state.theme === 'dark' ? ICONS.sun : ICONS.moon;
    const langToggle = $('#langToggle');
    if (langToggle) langToggle.textContent = state.lang === 'en' ? '中文' : 'EN';
    const gs = $('#globalSearch');
    if (gs) gs.placeholder = t('topbar.search');
    document.querySelectorAll('[data-i18n]').forEach((el) => {
      el.textContent = t(el.dataset.i18n);
    });
    updateSsePill();
    renderSidebar();
    updateTopbarHeading();
  }

  function updateSsePill() {
    const pill = $('#sseStatusPill');
    const text = $('#sseStatusText');
    if (!pill || !text) return;
    const effective = state.eventsPaused ? 'paused' : state.sseStatus;
    pill.setAttribute('data-status', effective);
    text.textContent = t(`sse.${effective}`);
  }

  function updateTopbarHeading() {
    const titleEl = $('#pageTitle');
    const subEl = $('#pageSubtitle');
    if (titleEl) titleEl.textContent = t(`title.${state.view}`);
    if (subEl) subEl.textContent = t(`sub.${state.view}`);
  }

  function renderSidebar() {
    const nav = $('#sidebarNav');
    if (!nav) return;
    const counts = {
      runs: state.overviewRuns.length || (state.stats?.metrics?.flow_runs_created ?? 0),
      deployments: state.deployments.length,
      pools: state.pools.length,
      limits: state.limits.length,
      automations: state.automations.length,
      blocks: state.blocks.length,
      variables: state.variables.length,
      events: state.liveEvents.length || (state.stats?.metrics?.events_ingested ?? 0),
    };

    let html = '';
    let lastSection = '';
    for (const item of NAV_ITEMS) {
      if (item.section !== lastSection) {
        lastSection = item.section;
        html += `<div class="nav-section-label">${escHtml(t(`section.${item.section}`))}</div>`;
      }
      const active = state.view === item.id ? 'active' : '';
      const count = item.countKey ? `<span class="nav-count">${escHtml(counts[item.countKey])}</span>` : '';
      html += `
        <button type="button" class="nav-item ${active}" data-nav="${escHtml(item.id)}">
          ${ICONS[item.icon]}
          <span class="nav-label">${escHtml(t(item.labelKey))}</span>
          ${count}
        </button>`;
    }
    nav.innerHTML = html;

    const stEl = $('#statStorage');
    const brEl = $('#statBroker');
    if (stEl) stEl.textContent = state.stats?.storage_backend || '—';
    if (brEl) brEl.textContent = state.stats?.messaging_broker || '—';
  }

  function parseHash() {
    const raw = (location.hash || '').replace(/^#/, '').trim();
    if (!raw) return { view: 'overview', runId: null };
    if (raw.startsWith('runs/')) {
      const id = raw.slice(5).trim();
      return { view: 'runs', runId: id || null };
    }
    const valid = NAV_ITEMS.some((i) => i.id === raw);
    return { view: valid ? raw : 'overview', runId: null };
  }

  function navigateTo(view, runId = null) {
    if (state.view === 'logs' && view !== 'logs') {
      closeGlobalLogSSE();
    }
    state.view = view;
    const nextHash = runId ? `#runs/${runId}` : `#${view}`;
    if (location.hash !== nextHash) {
      history.replaceState(null, '', nextHash);
    }
    $('#sidebar')?.classList.remove('open');
    renderSidebar();
    updateTopbarHeading();
    renderMain();
    if (view === 'logs' && state.globalLogsMode === 'history' && state.globalLogs.length === 0) {
      queryGlobalLogs();
    } else if (view === 'access') {
      loadAccessData();
    }
    if (runId) {
      openRunDrawer(runId);
    }
  }

  /* ── Data Loading ───────────────────────────────────────────────────── */

  async function refreshAll(silent = false) {
    const btn = $('#refreshBtn');
    if (!silent && btn) btn.classList.add('is-spinning');
    try {
      const qs = new URLSearchParams({
        limit: String(state.runsFilter.limit),
        offset: String(state.runsFilter.offset),
      });
      if (state.runsFilter.flow_id) qs.set('flow_id', state.runsFilter.flow_id);
      if (state.runsFilter.state_type) qs.set('state_type', state.runsFilter.state_type);

      const [stats, flowsRes, overviewRunsRes, runsRes, depsRes, poolsRes, limitsRes, autosRes, varsRes, blockTypesRes, blocksRes, eventsRes] =
        await Promise.all([
          apiFetch('/api/v1/stats'),
          apiFetch('/api/v1/flows?limit=200'),
          apiFetch('/api/v1/flow-runs?limit=100&offset=0'),
          apiFetch(`/api/v1/flow-runs?${qs.toString()}`),
          apiFetch('/api/v1/deployments?limit=200'),
          apiFetch('/api/v1/work-pools?limit=100'),
          apiFetch('/api/v1/concurrency-limits?limit=100'),
          apiFetch('/api/v1/automations?limit=100'),
          apiFetch('/api/v1/variables?limit=100'),
          apiFetch('/api/v1/block-types').catch(() => ({ block_types: [] })),
          apiFetch('/api/v1/blocks?limit=200').catch(() => ({ blocks: [] })),
          state.liveEvents.length === 0 ? apiFetch('/api/v1/events?limit=100') : Promise.resolve(null),
        ]);

      state.stats = stats;
      state.flows = flowsRes.flows || [];
      state.overviewRuns = overviewRunsRes.flow_runs || [];
      state.runs = runsRes.flow_runs || [];
      state.deployments = depsRes.deployments || [];
      state.pools = poolsRes.work_pools || [];
      state.limits = limitsRes.limits || [];
      state.automations = autosRes.automations || [];
      state.variables = varsRes.variables || [];
      state.blockTypes = blockTypesRes.block_types || [];
      state.blocks = blocksRes.blocks || [];

      if (eventsRes && Array.isArray(eventsRes.events) && state.liveEvents.length === 0) {
        state.liveEvents = eventsRes.events.slice(0, 250);
      }

      const [workerEntries, queueEntries] = await Promise.all([
        Promise.all(
          state.pools.map(async (p) => {
            try {
              const w = await apiFetch(`/api/v1/work-pools/${encodeURIComponent(p.id)}/workers`);
              return [p.id, w.workers || []];
            } catch {
              return [p.id, []];
            }
          })
        ),
        Promise.all(
          state.pools.map(async (p) => {
            try {
              const q = await apiFetch(`/api/v1/work-pools/${encodeURIComponent(p.id)}/queues`);
              return [p.id, q.work_queues || []];
            } catch {
              return [p.id, []];
            }
          })
        ),
      ]);
      state.workersByPool = Object.fromEntries(workerEntries);
      state.queuesByPool = Object.fromEntries(queueEntries);

      renderSidebar();
      renderMain();

      if (state.view === 'access' && !silent) {
        await loadAccessData();
      }
      if (state.view === 'logs' && state.globalLogsMode === 'history' && !silent) {
        await queryGlobalLogs();
      }
      if (state.drawer.open && state.drawer.runId && !silent) {
        await loadDrawerData(state.drawer.runId, true);
      }
    } catch (err) {
      if (!silent) toast(`Refresh failed: ${err.message}`, 'bad');
    } finally {
      if (btn) btn.classList.remove('is-spinning');
    }
  }

  async function queryHistoryEvents() {
    try {
      const qs = new URLSearchParams({ limit: '120' });
      if (state.eventsFilter.name_prefix) qs.set('name_prefix', state.eventsFilter.name_prefix);
      if (state.eventsFilter.resource_kind) qs.set('resource_kind', state.eventsFilter.resource_kind);
      const res = await apiFetch(`/api/v1/events?${qs.toString()}`);
      state.historyEvents = res.events || [];
      state.eventsMode = 'history';
      if (state.historyEvents.length && !state.selectedEventId) {
        state.selectedEventId = state.historyEvents[0].id;
      }
      renderMain();
    } catch (err) {
      toast(`Query events failed: ${err.message}`, 'bad');
    }
  }

  function setupAutoRefresh() {
    if (state.refreshTimer) {
      clearInterval(state.refreshTimer);
      state.refreshTimer = null;
    }
    if (state.refreshMs > 0) {
      state.refreshTimer = setInterval(() => {
        if (!document.hidden && !$('#modalBackdrop').hidden) return;
        refreshAll(true);
      }, state.refreshMs);
    }
  }

  function connectSSE() {
    if (state.sseSource) {
      state.sseSource.close();
      state.sseSource = null;
    }
    state.sseStatus = 'connecting';
    updateSsePill();
    try {
      const sseEndpoint = state.apiKey
        ? `${SSE_URL}${SSE_URL.includes('?') ? '&' : '?'}api_key=${encodeURIComponent(state.apiKey)}`
        : SSE_URL;
      const es = new EventSource(sseEndpoint);
      es.onopen = () => {
        state.sseStatus = 'live';
        updateSsePill();
      };
      es.onerror = () => {
        state.sseStatus = 'reconnecting';
        updateSsePill();
      };
      es.onmessage = (msg) => {
        if (state.eventsPaused) return;
        try {
          const ev = JSON.parse(msg.data);
          if (!state.liveEvents.some((x) => x.id === ev.id)) {
            state.liveEvents.unshift(ev);
            if (state.liveEvents.length > 250) state.liveEvents.pop();
            if (state.view === 'overview' || state.view === 'events') {
              renderSidebar();
              renderMain();
            }
          }
        } catch {
          // ignore keep-alive or non-JSON comments
        }
      };
      state.sseSource = es;
    } catch {
      state.sseStatus = 'reconnecting';
      updateSsePill();
    }
  }

  /* ── SVG Visualizations ─────────────────────────────────────────────── */

  function renderDurationChartSvg(runs) {
    const items = runs.slice(0, 16).reverse();
    if (items.length === 0) {
      return `<div class="empty-state">${escHtml(t('noRuns'))}</div>`;
    }
    const W = 680;
    const H = 220;
    const padL = 48;
    const padR = 14;
    const padT = 18;
    const padB = 34;
    const innerW = W - padL - padR;
    const innerH = H - padT - padB;

    const durations = items.map((r) => runDurationMs(r) ?? 0);
    const maxRaw = Math.max(100, ...durations);
    const maxVal = maxRaw * 1.15;

    const yTicks = 4;
    let grid = '';
    for (let i = 0; i <= yTicks; i++) {
      const frac = i / yTicks;
      const y = padT + innerH * (1 - frac);
      const val = maxVal * frac;
      grid += `
        <line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="var(--grid-line)" stroke-dasharray="${i === 0 ? '' : '3 3'}" />
        <text x="${padL - 8}" y="${(y + 3.5).toFixed(1)}" text-anchor="end" fill="var(--text-muted)" font-size="10">${escHtml(i === 0 ? '0' : formatDurationMs(val))}</text>`;
    }

    const slotW = innerW / items.length;
    const barW = Math.min(34, Math.max(10, slotW * 0.62));
    let bars = '';
    items.forEach((r, idx) => {
      const dMs = durations[idx];
      const barH = dMs > 0 ? Math.max(6, (dMs / maxVal) * innerH) : 4;
      const x = padL + idx * slotW + (slotW - barW) / 2;
      const y = padT + innerH - barH;
      const color = stateMeta(r.state_type).color;
      const label = r.name.length > 10 ? `${r.name.slice(0, 9)}…` : r.name;
      const tip = `${r.name}\n${flowLabel(r.flow_id)}\n${stateMeta(r.state_type).label} · ${formatDurationMs(runDurationMs(r))}`;
      bars += `
        <g class="chart-bar" data-action="inspect-run" data-id="${escHtml(r.id)}" data-tip="${escHtml(tip)}">
          <rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${barW.toFixed(1)}" height="${barH.toFixed(1)}" rx="4" fill="${color}" opacity="${dMs > 0 ? '0.9' : '0.45'}" />
          <text x="${(x + barW / 2).toFixed(1)}" y="${(padT + innerH + 16).toFixed(1)}" text-anchor="middle" fill="var(--text-muted)" font-size="9.5">${escHtml(label)}</text>
        </g>`;
    });

    return `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Recent run durations">${grid}${bars}</svg>`;
  }

  function renderDonutChartSvg(runs) {
    const counts = {};
    for (const r of runs) {
      counts[r.state_type] = (counts[r.state_type] || 0) + 1;
    }
    const entries = Object.entries(counts).sort((a, b) => b[1] - a[1]);
    const total = runs.length;
    const completed = counts.completed || 0;
    const pct = total > 0 ? Math.round((completed / total) * 100) : 0;

    const size = 152;
    const cx = size / 2;
    const cy = size / 2;
    const radius = 56;
    const stroke = 17;
    const circ = 2 * Math.PI * radius;

    let arcs = '';
    if (total === 0) {
      arcs = `<circle cx="${cx}" cy="${cy}" r="${radius}" fill="none" stroke="var(--surface-2)" stroke-width="${stroke}" />`;
    } else {
      let offset = 0;
      for (const [st, count] of entries) {
        const seg = (count / total) * circ;
        const dash = `${Math.max(2, seg - 1.5).toFixed(2)} ${circ.toFixed(2)}`;
        arcs += `<circle cx="${cx}" cy="${cy}" r="${radius}" fill="none" stroke="${stateMeta(st).color}" stroke-width="${stroke}" stroke-dasharray="${dash}" stroke-dashoffset="${(-offset).toFixed(2)}" transform="rotate(-90 ${cx} ${cy})" />`;
        offset += seg;
      }
    }

    const svg = `
      <svg viewBox="0 0 ${size} ${size}" width="152" height="152" role="img" aria-label="State distribution">
        ${arcs}
        <text x="${cx}" y="${cy - 4}" text-anchor="middle" fill="var(--text)" font-size="22" font-weight="700">${total > 0 ? `${pct}%` : '—'}</text>
        <text x="${cx}" y="${cy + 14}" text-anchor="middle" fill="var(--text-muted)" font-size="10">${completed}/${total} ${escHtml(t('ov.total'))}</text>
      </svg>`;

    const legend = entries.length === 0
      ? `<div class="muted">${escHtml(t('noRuns'))}</div>`
      : entries
          .map(([st, count]) => {
            const p = Math.round((count / total) * 100);
            const m = stateMeta(st);
            return `
              <div class="legend-item">
                <span class="legend-dot" style="background:${m.color}"></span>
                <span class="legend-name">${escHtml(m.label)}</span>
                <span class="legend-val">${count}</span>
                <span class="legend-pct">${p}%</span>
              </div>`;
          })
          .join('');

    return { svg, legend };
  }

  function renderTaskGanttSvg(flowRun, taskRuns) {
    if (!taskRuns.length) return '';
    const times = [];
    if (flowRun?.start_time) times.push(Date.parse(flowRun.start_time));
    if (flowRun?.end_time) times.push(Date.parse(flowRun.end_time));
    for (const tr of taskRuns) {
      if (tr.start_time) times.push(Date.parse(tr.start_time));
      if (tr.end_time) times.push(Date.parse(tr.end_time));
      if (tr.created_at) times.push(Date.parse(tr.created_at));
    }
    const minT = Math.min(...times);
    const maxT = Math.max(minT + 50, ...times);
    const span = Math.max(50, maxT - minT);

    const rowH = 34;
    const padT = 26;
    const padB = 12;
    const labelW = 190;
    const W = 740;
    const plotW = W - labelW - 24;
    const H = padT + taskRuns.length * rowH + padB;

    let grid = '';
    for (let i = 0; i <= 4; i++) {
      const x = labelW + (plotW * i) / 4;
      const elapsed = (span * i) / 4;
      grid += `
        <line x1="${x.toFixed(1)}" y1="${padT - 6}" x2="${x.toFixed(1)}" y2="${H - padB}" stroke="var(--grid-line)" stroke-dasharray="${i === 0 ? '' : '3 3'}" />
        <text x="${x.toFixed(1)}" y="14" text-anchor="${i === 0 ? 'start' : i === 4 ? 'end' : 'middle'}" fill="var(--text-muted)" font-size="10">${escHtml(i === 0 ? '0ms' : `+${formatDurationMs(elapsed)}`)}</text>`;
    }

    let rows = '';
    taskRuns.forEach((tr, idx) => {
      const y = padT + idx * rowH;
      const s = tr.start_time ? Date.parse(tr.start_time) : Date.parse(tr.created_at);
      const e = tr.end_time ? Date.parse(tr.end_time) : Math.min(maxT, s + Math.max(10, span * 0.08));
      const x = labelW + ((Math.max(minT, s) - minT) / span) * plotW;
      const w = Math.max(6, ((Math.max(e, s + 2) - Math.max(minT, s)) / span) * plotW);
      const color = stateMeta(tr.state_type).color;
      const title = tr.name.length > 24 ? `${tr.name.slice(0, 23)}…` : tr.name;
      const rawDur = runDurationMs(tr);
      const durText = rawDur != null ? formatDurationMs(rawDur) : (tr.cache_key && tr.state_type === 'completed' ? 'cached' : '—');
      const tip = `${tr.name} (${tr.task_key})\n${stateMeta(tr.state_type).label} · attempt ${tr.attempt}\n${durText}`;
      const textX = Math.min(W - 8, x + w + 6);
      const textInside = x + w + 52 > W;
      rows += `
        <g data-tip="${escHtml(tip)}">
          <text x="6" y="${y + 20}" fill="var(--text)" font-size="11.5" font-weight="550">${escHtml(title)}</text>
          <rect x="${labelW}" y="${y + 7}" width="${plotW}" height="18" rx="4" fill="var(--surface-2)" opacity="0.55" />
          <rect x="${x.toFixed(1)}" y="${y + 7}" width="${Math.min(w, labelW + plotW - x).toFixed(1)}" height="18" rx="4" fill="${color}" opacity="0.92" />
          <text x="${textInside ? (x + 6).toFixed(1) : textX.toFixed(1)}" y="${y + 20}" fill="${textInside ? '#fff' : 'var(--text-secondary)'}" font-size="10">${escHtml(durText)}${tr.attempt > 1 ? ` · ×${tr.attempt}` : ''}</text>
        </g>`;
    });

    return `<div class="chart-wrap"><svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Task execution Gantt timeline">${grid}${rows}</svg></div>`;
  }

  function renderTaskDagSvg(taskRuns) {
    if (!taskRuns.length) return '';
    const byId = new Map(taskRuns.map((tr) => [tr.id, tr]));
    const depthCache = new Map();
    const visiting = new Set();

    function depthOf(id) {
      if (depthCache.has(id)) return depthCache.get(id);
      if (visiting.has(id)) return 0;
      visiting.add(id);
      const tr = byId.get(id);
      let d = 0;
      const ups = Array.isArray(tr?.upstream_task_run_ids) ? tr.upstream_task_run_ids : [];
      for (const up of ups) {
        if (byId.has(up)) {
          d = Math.max(d, depthOf(up) + 1);
        }
      }
      visiting.delete(id);
      depthCache.set(id, d);
      return d;
    }

    const layers = new Map();
    for (const tr of taskRuns) {
      const d = depthOf(tr.id);
      if (!layers.has(d)) layers.set(d, []);
      layers.get(d).push(tr);
    }
    const maxLayer = Math.max(0, ...layers.keys());
    const maxRows = Math.max(1, ...Array.from(layers.values()).map((a) => a.length));

    const nodeW = 166;
    const nodeH = 54;
    const colGap = 54;
    const rowGap = 20;
    const padX = 20;
    const padY = 20;

    const W = padX * 2 + (maxLayer + 1) * nodeW + maxLayer * colGap;
    const H = padY * 2 + maxRows * nodeH + (maxRows - 1) * rowGap;

    const pos = new Map();
    for (let d = 0; d <= maxLayer; d++) {
      const items = layers.get(d) || [];
      const colH = items.length * nodeH + (items.length - 1) * rowGap;
      const startY = padY + (H - padY * 2 - colH) / 2;
      items.forEach((tr, idx) => {
        pos.set(tr.id, {
          x: padX + d * (nodeW + colGap),
          y: startY + idx * (nodeH + rowGap),
        });
      });
    }

    let edges = '';
    for (const tr of taskRuns) {
      const to = pos.get(tr.id);
      const ups = Array.isArray(tr.upstream_task_run_ids) ? tr.upstream_task_run_ids : [];
      for (const upId of ups) {
        const from = pos.get(upId);
        if (!from || !to) continue;
        const x1 = from.x + nodeW;
        const y1 = from.y + nodeH / 2;
        const x2 = to.x;
        const y2 = to.y + nodeH / 2;
        const cx = (x1 + x2) / 2;
        edges += `<path d="M ${x1.toFixed(1)} ${y1.toFixed(1)} C ${cx.toFixed(1)} ${y1.toFixed(1)}, ${cx.toFixed(1)} ${y2.toFixed(1)}, ${x2.toFixed(1)} ${y2.toFixed(1)}" fill="none" stroke="var(--border-strong)" stroke-width="1.6" marker-end="url(#dagArrow)" />`;
      }
    }

    let nodes = '';
    for (const tr of taskRuns) {
      const p = pos.get(tr.id);
      const color = stateMeta(tr.state_type).color;
      const name = tr.name.length > 20 ? `${tr.name.slice(0, 19)}…` : tr.name;
      const dur = runDurationMs(tr);
      const durTxt = dur != null ? formatDurationMs(dur) : (tr.cache_key && tr.state_type === 'completed' ? 'cached' : '—');
      const tip = `${tr.name}\n${stateMeta(tr.state_type).label} · ${durTxt}\nClick to view task logs`;
      nodes += `
        <g class="dag-node" data-action="inspect-task-logs" data-task-id="${escHtml(tr.id)}" data-tip="${escHtml(tip)}">
          <rect x="${p.x.toFixed(1)}" y="${p.y.toFixed(1)}" width="${nodeW}" height="${nodeH}" rx="8" fill="var(--surface-2)" stroke="var(--border-strong)" stroke-width="1.2" />
          <circle cx="${(p.x + 14).toFixed(1)}" cy="${(p.y + 20).toFixed(1)}" r="4.5" fill="${color}" />
          <text x="${(p.x + 25).toFixed(1)}" y="${(p.y + 24).toFixed(1)}" fill="var(--text)" font-size="11.5" font-weight="600">${escHtml(name)}</text>
          <text x="${(p.x + 14).toFixed(1)}" y="${(p.y + 41).toFixed(1)}" fill="var(--text-muted)" font-size="10">${escHtml(stateMeta(tr.state_type).label)} · ${escHtml(durTxt)}</text>
        </g>`;
    }

    const hasEdges = edges.length > 0;
    return `
      <div class="dag-wrap">
        <svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" role="img" aria-label="Task dependency DAG">
          <defs>
            <marker id="dagArrow" viewBox="0 0 10 10" refX="8.5" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
              <path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="var(--border-strong)" />
            </marker>
          </defs>
          ${edges}
          ${nodes}
        </svg>
        ${hasEdges ? '' : '<div class="muted" style="font-size:11.5px;margin-top:6px">No upstream task edges recorded for this run (submit tasks with TaskFuture args or wait_for=[] to build DAG edges).</div>'}
      </div>`;
  }

  function formatInlineMd(escaped) {
    return escaped
      .replace(/`([^`]+)`/g, '<code>$1</code>')
      .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>');
  }

  function renderMarkdownLite(raw) {
    const lines = String(raw ?? '').split(/\r?\n/);
    const out = [];
    let inList = false;
    for (const line of lines) {
      const trimmed = line.trim();
      if (!trimmed) {
        if (inList) { out.push('</ul>'); inList = false; }
        continue;
      }
      if (trimmed.startsWith('### ')) {
        if (inList) { out.push('</ul>'); inList = false; }
        out.push(`<h3>${formatInlineMd(escHtml(trimmed.slice(4)))}</h3>`);
      } else if (trimmed.startsWith('## ')) {
        if (inList) { out.push('</ul>'); inList = false; }
        out.push(`<h2>${formatInlineMd(escHtml(trimmed.slice(3)))}</h2>`);
      } else if (trimmed.startsWith('# ')) {
        if (inList) { out.push('</ul>'); inList = false; }
        out.push(`<h1>${formatInlineMd(escHtml(trimmed.slice(2)))}</h1>`);
      } else if (trimmed.startsWith('- ') || trimmed.startsWith('* ')) {
        if (!inList) { out.push('<ul>'); inList = true; }
        out.push(`<li>${formatInlineMd(escHtml(trimmed.slice(2)))}</li>`);
      } else {
        if (inList) { out.push('</ul>'); inList = false; }
        out.push(`<p>${formatInlineMd(escHtml(trimmed))}</p>`);
      }
    }
    if (inList) out.push('</ul>');
    return `<div class="artifact-md">${out.join('')}</div>`;
  }

  function renderArtifactBody(art) {
    const d = art.data;
    if (art.kind === 'markdown') {
      const md = typeof d === 'string' ? d : (d?.markdown ?? JSON.stringify(d, null, 2));
      return renderMarkdownLite(md);
    }
    if (art.kind === 'table') {
      let cols = [];
      let rows = [];
      if (Array.isArray(d)) {
        if (d.length && typeof d[0] === 'object' && d[0] !== null) {
          cols = Object.keys(d[0]);
          rows = d;
        }
      } else if (d && typeof d === 'object') {
        if (Array.isArray(d.rows)) {
          rows = d.rows;
          cols = Array.isArray(d.columns) ? d.columns : (rows[0] && typeof rows[0] === 'object' && !Array.isArray(rows[0]) ? Object.keys(rows[0]) : []);
        }
      }
      if (!rows.length) {
        return `<pre class="code-box">${escHtml(JSON.stringify(d, null, 2))}</pre>`;
      }
      return `
        <div class="table-wrap">
          <table class="data-table compact">
            ${cols.length ? `<thead><tr>${cols.map((c) => `<th>${escHtml(c)}</th>`).join('')}</tr></thead>` : ''}
            <tbody>
              ${rows.map((row) => {
                if (Array.isArray(row)) {
                  return `<tr>${row.map((cell) => `<td class="mono">${escHtml(typeof cell === 'object' ? JSON.stringify(cell) : cell)}</td>`).join('')}</tr>`;
                }
                const keys = cols.length ? cols : Object.keys(row || {});
                return `<tr>${keys.map((k) => `<td class="mono">${escHtml(typeof row?.[k] === 'object' ? JSON.stringify(row[k]) : row?.[k])}</td>`).join('')}</tr>`;
              }).join('')}
            </tbody>
          </table>
        </div>`;
    }
    if (art.kind === 'link') {
      const hrefRaw = String((d && typeof d === 'object' ? (d.link || d.url) : d) || '');
      const safeHref = /^https?:\/\//i.test(hrefRaw) ? hrefRaw : '';
      const label = (d && typeof d === 'object' && (d.link_text || d.label)) ? (d.link_text || d.label) : hrefRaw;
      return safeHref
        ? `<a class="artifact-link" href="${escHtml(safeHref)}" target="_blank" rel="noopener noreferrer">${escHtml(label)} ↗</a>`
        : `<div class="mono muted">${escHtml(hrefRaw)}</div>`;
    }
    if (art.kind === 'progress') {
      const rawPct = Number(typeof d === 'number' ? d : (d?.progress ?? 0));
      const pct = Math.max(0, Math.min(100, Number.isFinite(rawPct) ? rawPct : 0));
      const desc = d && typeof d === 'object' ? (d.description || '') : '';
      return `
        <div style="display:flex;flex-direction:column;gap:6px">
          <div style="display:flex;justify-content:space-between;font-size:12px">
            <span class="text-secondary">${escHtml(desc || art.description || 'Progress')}</span>
            <span class="mono tnum" style="font-weight:600">${escHtml(pct.toFixed(1))}%</span>
          </div>
          <div class="artifact-progress-track"><div class="artifact-progress-fill" style="width:${pct}%"></div></div>
        </div>`;
    }
    return `<pre class="code-box">${escHtml(JSON.stringify(d, null, 2))}</pre>`;
  }

  async function queryGlobalLogs() {
    try {
      const qs = new URLSearchParams({ limit: '250' });
      if (state.globalLogsFilter.q.trim()) qs.set('q', state.globalLogsFilter.q.trim());
      if (state.globalLogsFilter.level) qs.set('level', state.globalLogsFilter.level);
      if (state.globalLogsFilter.flow_run_id.trim()) qs.set('flow_run_id', state.globalLogsFilter.flow_run_id.trim());
      const res = await apiFetch(`/api/v1/logs?${qs.toString()}`);
      state.globalLogs = res.logs || [];
      if (state.view === 'logs') renderMain();
    } catch (err) {
      toast(`Query logs failed: ${err.message}`, 'bad');
    }
  }

  function closeGlobalLogSSE() {
    if (state.globalLogEventSource) {
      state.globalLogEventSource.close();
      state.globalLogEventSource = null;
    }
  }

  function connectGlobalLogSSE() {
    closeGlobalLogSSE();
    const qs = new URLSearchParams();
    if (state.globalLogsFilter.q.trim()) qs.set('q', state.globalLogsFilter.q.trim());
    if (state.globalLogsFilter.level) qs.set('level', state.globalLogsFilter.level);
    if (state.globalLogsFilter.flow_run_id.trim()) qs.set('flow_run_id', state.globalLogsFilter.flow_run_id.trim());
    if (state.apiKey) qs.set('api_key', state.apiKey);
    const url = `/api/v1/logs/stream${qs.toString() ? `?${qs.toString()}` : ''}`;
    const es = new EventSource(url);
    es.onmessage = (msg) => {
      try {
        const entry = JSON.parse(msg.data);
        if (!state.globalLogs.some((x) => x.id === entry.id)) {
          state.globalLogs.unshift(entry);
          if (state.globalLogs.length > 500) state.globalLogs.pop();
          if (state.view === 'logs') renderMain();
        }
      } catch {
        // ignore keep-alives
      }
    };
    state.globalLogEventSource = es;
  }

  function closeDrawerLogSSE() {
    if (state.drawer.logEventSource) {
      state.drawer.logEventSource.close();
      state.drawer.logEventSource = null;
    }
    state.drawer.logStreamActive = false;
  }

  function connectDrawerLogSSE() {
    closeDrawerLogSSE();
    if (!state.drawer.runId) return;
    const qs = new URLSearchParams({ flow_run_id: state.drawer.runId });
    if (state.drawer.logTaskId) qs.set('task_run_id', state.drawer.logTaskId);
    if (state.apiKey) qs.set('api_key', state.apiKey);
    const es = new EventSource(`/api/v1/logs/stream?${qs.toString()}`);
    es.onmessage = (msg) => {
      try {
        const entry = JSON.parse(msg.data);
        if (!state.drawer.logs.some((x) => x.id === entry.id)) {
          state.drawer.logs.push(entry);
          if (state.drawer.logs.length > 500) state.drawer.logs.shift();
          if (state.drawer.open && state.drawer.tab === 'logs') renderDrawer();
        }
      } catch {
        // ignore keep-alives
      }
    };
    state.drawer.logEventSource = es;
    state.drawer.logStreamActive = true;
  }

  async function loadAccessData() {
    state.accessError = '';
    try {
      const [whoRes, wsRes] = await Promise.all([
        apiFetch('/api/v1/auth/whoami'),
        apiFetch('/api/v1/workspaces').catch(() => ({ workspaces: [] })),
      ]);
      state.whoami = whoRes.principal || null;
      state.workspaces = wsRes.workspaces || [];
      const [keysRes, auditRes] = await Promise.all([
        apiFetch('/api/v1/auth/keys').catch((e) => { state.accessError = e.message; return { api_keys: [] }; }),
        apiFetch('/api/v1/audit-logs?limit=80').catch(() => ({ audit_logs: [] })),
      ]);
      state.apiKeys = keysRes.api_keys || [];
      state.auditLogs = auditRes.audit_logs || [];
      if (state.view === 'access') renderMain();
    } catch (err) {
      state.accessError = err.message;
      if (state.view === 'access') renderMain();
    }
  }

  /* ── View Renderers ─────────────────────────────────────────────────── */

  function withPreservedFocus(fn) {
    const active = document.activeElement;
    const id = active && active.id ? active.id : null;
    const start = active && typeof active.selectionStart === 'number' ? active.selectionStart : null;
    const end = active && typeof active.selectionEnd === 'number' ? active.selectionEnd : null;
    fn();
    if (id) {
      const next = document.getElementById(id);
      if (next && next !== document.activeElement) {
        next.focus();
        if (start != null && end != null && typeof next.setSelectionRange === 'function') {
          try {
            next.setSelectionRange(start, end);
          } catch {
            // ignore inputs that disallow selection range
          }
        }
      }
    }
  }

  function renderMain() {
    const el = $('#mainContent');
    if (!el) return;
    withPreservedFocus(() => {
      if (state.view === 'overview') el.innerHTML = renderOverviewView();
      else if (state.view === 'runs') el.innerHTML = renderRunsView();
      else if (state.view === 'deployments') el.innerHTML = renderDeploymentsView();
      else if (state.view === 'pools') el.innerHTML = renderPoolsView();
      else if (state.view === 'concurrency') el.innerHTML = renderConcurrencyView();
      else if (state.view === 'automations') el.innerHTML = renderAutomationsView();
      else if (state.view === 'blocks') el.innerHTML = renderBlocksView();
      else if (state.view === 'variables') el.innerHTML = renderVariablesView();
      else if (state.view === 'events') el.innerHTML = renderEventsView();
      else if (state.view === 'logs') el.innerHTML = renderLogsView();
      else if (state.view === 'access') el.innerHTML = renderAccessView();
    });
  }

  function renderOverviewView() {
    const m = state.stats?.metrics || {};
    const runs = state.overviewRuns;
    const totalCreated = Math.max(m.flow_runs_created || 0, runs.length);
    const completed = runs.filter((r) => r.state_type === 'completed').length || m.flow_runs_completed || 0;
    const failed = runs.filter((r) => r.state_type === 'failed').length || m.flow_runs_failed || 0;
    const crashed = runs.filter((r) => r.state_type === 'crashed').length || m.flow_runs_crashed || 0;
    const active = runs.filter((r) => r.state_type === 'running' || r.state_type === 'cancelling').length;
    const termTotal = completed + failed + crashed + (runs.filter((r) => r.state_type === 'cancelled').length || m.flow_runs_cancelled || 0);
    const rate = termTotal > 0 ? Math.round((completed / termTotal) * 100) : null;

    const allWorkers = Object.values(state.workersByPool).flat();
    const onlineWorkers = allWorkers.filter((w) => w.status === 'online').length;
    const enabledAutos = state.automations.filter((a) => a.enabled).length;

    const donut = renderDonutChartSvg(runs);

    const search = state.globalSearch.trim().toLowerCase();
    const filteredRecent = search
      ? runs.filter((r) => r.name.toLowerCase().includes(search) || r.id.toLowerCase().includes(search) || flowLabel(r.flow_id).toLowerCase().includes(search))
      : runs;
    const recentRows = filteredRecent.slice(0, 7);

    const recentTable = recentRows.length
      ? `
        <table class="data-table compact">
          <thead>
            <tr>
              <th>${escHtml(t('col.run'))}</th>
              <th>${escHtml(t('col.state'))}</th>
              <th>${escHtml(t('col.duration'))}</th>
              <th>${escHtml(t('col.when'))}</th>
              <th></th>
            </tr>
          </thead>
          <tbody>
            ${recentRows
              .map((r) => {
                const canCancel = !TERMINAL_STATES.has(r.state_type);
                return `
                  <tr class="clickable" data-action="inspect-run" data-id="${escHtml(r.id)}">
                    <td>
                      <div class="cell-primary truncate" style="max-width:190px">${escHtml(r.name)}</div>
                      <div class="cell-secondary mono truncate" style="max-width:190px">${escHtml(flowLabel(r.flow_id))}</div>
                    </td>
                    <td>${badgeHtml(r.state_type)}</td>
                    <td class="tnum">${escHtml(formatDurationMs(runDurationMs(r)))}</td>
                    <td class="tnum muted" title="${escHtml(fmtIsoShort(r.start_time || r.created_at))}">${escHtml(fmtRelTime(r.start_time || r.created_at))}</td>
                    <td style="text-align:right">
                      <div class="row-actions">
                        ${canCancel ? `<button type="button" class="btn btn-danger btn-xs" data-action="cancel-run" data-id="${escHtml(r.id)}">${escHtml(t('btn.cancel'))}</button>` : ''}
                        <button type="button" class="btn btn-ghost btn-xs" data-action="inspect-run" data-id="${escHtml(r.id)}">${escHtml(t('btn.inspect'))}</button>
                      </div>
                    </td>
                  </tr>`;
              })
              .join('')}
          </tbody>
        </table>`
      : `<div class="empty-state">${escHtml(t('noRuns'))}</div>`;

    const feedItems = state.liveEvents.slice(0, 7);
    const feedHtml = feedItems.length
      ? `<div class="event-feed-list">
          ${feedItems
            .map(
              (ev) => `
              <div class="event-feed-item" data-action="open-event" data-id="${escHtml(ev.id)}">
                <div class="event-feed-main">
                  <div class="event-name mono">${escHtml(ev.name)}</div>
                  <div class="event-meta">
                    <span class="pill-tag">${escHtml(ev.resource_kind || 'event')}</span>
                    <span class="mono truncate">${escHtml(shortId(ev.resource_id))}</span>
                  </div>
                </div>
                <span class="event-time">${escHtml(fmtClock(ev.occurred_at))}</span>
              </div>`
            )
            .join('')}
         </div>`
      : `<div class="empty-state">${escHtml(t('noEvents'))}</div>`;

    return `
      <section class="kpi-grid">
        <div class="kpi-card" style="--kpi-accent:#f97316;--kpi-soft:rgba(249,115,22,0.14)">
          <div class="kpi-head">
            <span class="kpi-label">${escHtml(t('kpi.flowRuns'))}</span>
            <span class="kpi-icon">${ICONS.runs}</span>
          </div>
          <div class="kpi-value-row">
            <span class="kpi-value">${escHtml(totalCreated)}</span>
            ${rate !== null ? `<span class="kpi-delta ${rate >= 80 ? 'ok' : 'bad'}">${rate}% ${escHtml(t('kpi.successRate'))}</span>` : ''}
          </div>
          <div class="kpi-foot tnum">
            <span>${active} ${escHtml(t('kpi.active'))}</span>
            <span>·</span>
            <span style="color:${failed > 0 ? 'var(--bad)' : 'inherit'}">${failed} ${escHtml(t('kpi.failed'))}</span>
            ${crashed > 0 ? `<span>·</span><span style="color:var(--bad)">${crashed} ${escHtml(t('kpi.crashed'))}</span>` : ''}
          </div>
        </div>

        <div class="kpi-card" style="--kpi-accent:#10b981;--kpi-soft:rgba(16,185,129,0.14)">
          <div class="kpi-head">
            <span class="kpi-label">${escHtml(t('kpi.taskRuns'))}</span>
            <span class="kpi-icon">${ICONS.tasks}</span>
          </div>
          <div class="kpi-value-row">
            <span class="kpi-value">${escHtml(m.task_runs_created || 0)}</span>
            <span class="kpi-delta ok">${escHtml(m.task_runs_completed || 0)} ${escHtml(t('kpi.completed'))}</span>
          </div>
          <div class="kpi-foot tnum">
            <span style="color:${(m.task_runs_failed || 0) > 0 ? 'var(--bad)' : 'inherit'}">${escHtml(m.task_runs_failed || 0)} ${escHtml(t('kpi.failed'))}</span>
            <span>·</span>
            <span>${state.flows.length} flows</span>
          </div>
        </div>

        <div class="kpi-card" style="--kpi-accent:#38bdf8;--kpi-soft:rgba(56,189,248,0.14)">
          <div class="kpi-head">
            <span class="kpi-label">${escHtml(t('kpi.events'))}</span>
            <span class="kpi-icon">${ICONS.events}</span>
          </div>
          <div class="kpi-value-row">
            <span class="kpi-value">${escHtml(m.events_ingested || state.liveEvents.length)}</span>
            <span class="kpi-delta info">${escHtml(m.webhook_requests || 0)} ${escHtml(t('kpi.webhooks'))}</span>
          </div>
          <div class="kpi-foot tnum">
            <span>${escHtml(state.stats?.messaging_broker || 'in_memory')}</span>
            <span>·</span>
            <span>${state.liveEvents.length} buffered</span>
          </div>
        </div>

        <div class="kpi-card" style="--kpi-accent:#a78bfa;--kpi-soft:rgba(167,139,250,0.14)">
          <div class="kpi-head">
            <span class="kpi-label">${escHtml(t('kpi.automations'))}</span>
            <span class="kpi-icon">${ICONS.automations}</span>
          </div>
          <div class="kpi-value-row">
            <span class="kpi-value">${escHtml(m.automations_triggered || 0)}</span>
            <span class="kpi-delta info">${enabledAutos}/${state.automations.length} ${escHtml(t('kpi.enabledRules'))}</span>
          </div>
          <div class="kpi-foot tnum">
            <span>${state.deployments.length} deployments</span>
            <span>·</span>
            <span>${state.limits.length} ${escHtml(t('kpi.limits'))}</span>
          </div>
        </div>
      </section>

      <section class="analytics-grid">
        <div class="panel">
          <div class="panel-header">
            <div class="panel-title-wrap">
              <h2 class="panel-title">${escHtml(t('ov.durationTitle'))}</h2>
              <span class="panel-subtitle">${escHtml(t('ov.durationSub'))}</span>
            </div>
            <button type="button" class="btn-link" data-nav="runs">${escHtml(t('ov.viewAll'))}</button>
          </div>
          <div class="panel-body">
            <div class="chart-wrap">${renderDurationChartSvg(runs)}</div>
          </div>
        </div>

        <div class="panel">
          <div class="panel-header">
            <div class="panel-title-wrap">
              <h2 class="panel-title">${escHtml(t('ov.distTitle'))}</h2>
              <span class="panel-subtitle">${escHtml(t('ov.distSub'))}</span>
            </div>
          </div>
          <div class="panel-body">
            <div class="donut-layout">
              <div>${donut.svg}</div>
              <div class="donut-legend">${donut.legend}</div>
            </div>
            <div class="infra-strip">
              <div class="infra-mini">
                <span class="infra-mini-label">${escHtml(t('kpi.workPools'))}</span>
                <span class="infra-mini-val">${state.pools.length}</span>
              </div>
              <div class="infra-mini">
                <span class="infra-mini-label">${escHtml(t('kpi.onlineWorkers'))}</span>
                <span class="infra-mini-val" style="color:${onlineWorkers > 0 ? 'var(--ok)' : 'var(--text)'}">${onlineWorkers}/${allWorkers.length}</span>
              </div>
              <div class="infra-mini">
                <span class="infra-mini-label">${escHtml(t('kpi.limits'))}</span>
                <span class="infra-mini-val">${state.limits.length}</span>
              </div>
            </div>
          </div>
        </div>
      </section>

      <section class="bottom-ops-grid">
        <div class="panel">
          <div class="panel-header">
            <div class="panel-title-wrap">
              <h2 class="panel-title">${escHtml(t('ov.recentRuns'))}</h2>
            </div>
            <button type="button" class="btn-link" data-nav="runs">${escHtml(t('ov.viewAll'))}</button>
          </div>
          <div class="table-wrap">${recentTable}</div>
        </div>

        <div class="panel">
          <div class="panel-header">
            <div class="panel-title-wrap">
              <h2 class="panel-title">${escHtml(t('ov.liveFeed'))}</h2>
            </div>
            <div class="panel-actions">
              <button type="button" class="btn btn-sm btn-ghost" data-action="open-webhook-modal">${ICONS.webhook}<span>${escHtml(t('ov.testWebhook'))}</span></button>
              <button type="button" class="btn-link" data-nav="events">${escHtml(t('ov.fullStream'))}</button>
            </div>
          </div>
          ${feedHtml}
        </div>
      </section>`;
  }

  function renderRunsView() {
    const search = state.globalSearch.trim().toLowerCase();
    const visible = search
      ? state.runs.filter(
          (r) =>
            r.name.toLowerCase().includes(search) ||
            r.id.toLowerCase().includes(search) ||
            flowLabel(r.flow_id).toLowerCase().includes(search)
        )
      : state.runs;

    const chips = RUN_FILTER_STATES.map((st) => {
      const active = state.runsFilter.state_type === st ? 'active' : '';
      const label = st ? stateMeta(st).label : t('all');
      return `<button type="button" class="filter-chip ${active}" data-action="filter-state" data-state="${escHtml(st)}">${escHtml(label)}</button>`;
    }).join('');

    const flowOpts = [
      `<option value="">${escHtml(t('allFlows'))}</option>`,
      ...state.flows.map(
        (f) => `<option value="${escHtml(f.id)}" ${state.runsFilter.flow_id === f.id ? 'selected' : ''}>${escHtml(f.namespace)}/${escHtml(f.name)}</option>`
      ),
    ].join('');

    const rowsHtml = visible.length
      ? `<table class="data-table">
          <thead>
            <tr>
              <th>${escHtml(t('col.run'))}</th>
              <th>${escHtml(t('col.flow'))}</th>
              <th>${escHtml(t('col.deployment'))}</th>
              <th>${escHtml(t('col.state'))}</th>
              <th>${escHtml(t('col.duration'))}</th>
              <th>${escHtml(t('col.when'))}</th>
              <th>${escHtml(t('col.version'))}</th>
              <th>${escHtml(t('col.actions'))}</th>
            </tr>
          </thead>
          <tbody>
            ${visible
              .map((r) => {
                const canCancel = !TERMINAL_STATES.has(r.state_type);
                return `
                  <tr class="clickable" data-action="inspect-run" data-id="${escHtml(r.id)}">
                    <td>
                      <div class="cell-primary">${escHtml(r.name)}</div>
                      <div class="cell-secondary">${idChip(r.id)}</div>
                    </td>
                    <td class="mono">${escHtml(flowLabel(r.flow_id))}</td>
                    <td>${r.deployment_id ? `<span class="pill-tag">${escHtml(depLabel(r.deployment_id))}</span>` : '<span class="muted">—</span>'}</td>
                    <td>${badgeHtml(r.state_type)}</td>
                    <td class="tnum">${escHtml(formatDurationMs(runDurationMs(r)))}</td>
                    <td class="tnum">
                      <div>${escHtml(fmtRelTime(r.start_time || r.created_at))}</div>
                      <div class="cell-secondary mono">${escHtml(fmtIsoShort(r.start_time || r.created_at))}</div>
                    </td>
                    <td class="mono muted">v${escHtml(r.version)}</td>
                    <td>
                      <div class="row-actions">
                        <button type="button" class="btn btn-sm btn-ghost" data-action="inspect-run" data-id="${escHtml(r.id)}">${escHtml(t('btn.inspect'))}</button>
                        ${canCancel ? `<button type="button" class="btn btn-sm btn-danger" data-action="cancel-run" data-id="${escHtml(r.id)}">${escHtml(t('btn.cancel'))}</button>` : ''}
                      </div>
                    </td>
                  </tr>`;
              })
              .join('')}
          </tbody>
        </table>`
      : `<div class="empty-state">${escHtml(t('noRuns'))}</div>`;

    const hasPrev = state.runsFilter.offset > 0;
    const hasNext = state.runs.length >= state.runsFilter.limit;

    return `
      <div class="panel">
        <div class="panel-header">
          <div class="toolbar" style="width:100%">
            <div class="chip-group">${chips}</div>
            <div class="panel-actions">
              <select class="select-control" id="runFlowFilter" aria-label="Filter by flow">${flowOpts}</select>
              <select class="select-control" id="runLimitSelect" aria-label="Page size">
                ${[25, 50, 100].map((n) => `<option value="${n}" ${state.runsFilter.limit === n ? 'selected' : ''}>${n} / page</option>`).join('')}
              </select>
            </div>
          </div>
        </div>
        <div class="table-wrap">${rowsHtml}</div>
        <div class="pagination-bar tnum">
          <span>${visible.length} rows · offset ${state.runsFilter.offset}</span>
          <div class="row-actions">
            <button type="button" class="btn btn-sm btn-ghost" data-action="runs-prev" ${hasPrev ? '' : 'disabled'}>${escHtml(t('btn.prev'))}</button>
            <button type="button" class="btn btn-sm btn-ghost" data-action="runs-next" ${hasNext ? '' : 'disabled'}>${escHtml(t('btn.next'))}</button>
          </div>
        </div>
      </div>`;
  }

  function findQueueById(queueId) {
    if (!queueId) return null;
    for (const queues of Object.values(state.queuesByPool)) {
      const hit = queues.find((q) => q.id === queueId);
      if (hit) return hit;
    }
    return null;
  }

  function effectiveSchedules(dep) {
    if (Array.isArray(dep?.schedules) && dep.schedules.length > 0) return dep.schedules;
    if (dep?.schedule) return [dep.schedule];
    return [];
  }

  function renderDeploymentsView() {
    const depRows = state.deployments.length
      ? `<table class="data-table">
          <thead>
            <tr>
              <th>${escHtml(t('col.name'))}</th>
              <th>${escHtml(t('col.flow'))}</th>
              <th>${escHtml(t('col.pool'))}</th>
              <th>${escHtml(t('col.schedule'))}</th>
              <th>${escHtml(t('col.active'))}</th>
              <th>${escHtml(t('col.version'))}</th>
              <th>${escHtml(t('col.actions'))}</th>
            </tr>
          </thead>
          <tbody>
            ${state.deployments
              .map((d) => {
                const q = findQueueById(d.work_queue_id);
                const scheds = effectiveSchedules(d);
                const capBadge = d.concurrency_limit
                  ? `<div class="cell-secondary"><span class="badge badge-warn mono">cap=${escHtml(d.concurrency_limit)} · ${escHtml(d.collision_strategy || 'enqueue')}</span></div>`
                  : '';
                const schedHtml = scheds.length > 1
                  ? `${formatSchedule(scheds[0])}<div class="cell-secondary"><span class="badge badge-info">+${scheds.length - 1} more (${scheds.length} total)</span></div>`
                  : formatSchedule(scheds[0] || null);
                const epBadge = d.entrypoint
                  ? `<div class="cell-secondary mono truncate" style="max-width:260px" title="${escHtml(d.entrypoint)}">${escHtml(d.entrypoint)}</div>`
                  : '';
                const pullSteps = Array.isArray(d.pull_steps) ? d.pull_steps : [];
                const pullBadge = pullSteps.length > 0
                  ? `<div class="cell-secondary"><span class="badge badge-info mono">pull: ${pullSteps.length === 1 ? escHtml(pullSteps[0].kind) : `${pullSteps.length} steps`}</span></div>`
                  : '';
                return `
                <tr>
                  <td>
                    <div class="cell-primary">${escHtml(d.name)}</div>
                    <div class="cell-secondary">${idChip(d.id)}</div>
                    ${epBadge}
                    ${pullBadge}
                    ${capBadge}
                  </td>
                  <td class="mono">${escHtml(flowLabel(d.flow_id))}</td>
                  <td>
                    <span class="pill-tag">${escHtml(poolLabel(d.work_pool_id))}</span>
                    ${q ? `<div class="cell-secondary"><span class="badge badge-neutral mono">Q: ${escHtml(q.name)} (P${escHtml(q.priority)})</span></div>` : ''}
                  </td>
                  <td>${schedHtml}</td>
                  <td>
                    <button type="button" class="switch ${!d.paused ? 'on' : ''}" data-action="toggle-deployment" data-id="${escHtml(d.id)}" aria-label="Toggle active"></button>
                  </td>
                  <td class="mono muted">v${escHtml(d.version)}</td>
                  <td>
                    <div class="row-actions">
                      <button type="button" class="btn btn-sm btn-primary" data-action="open-trigger-modal" data-id="${escHtml(d.id)}">${ICONS.play}<span>${escHtml(t('btn.run'))}</span></button>
                      ${scheds.length > 0 ? `<button type="button" class="btn btn-sm btn-ghost" data-action="open-backfill-modal" data-id="${escHtml(d.id)}">${escHtml(t('btn.backfill'))}</button>` : ''}
                      <button type="button" class="btn btn-sm btn-ghost" data-action="open-dep-modal" data-id="${escHtml(d.id)}">${escHtml(t('btn.edit'))}</button>
                      <button type="button" class="btn btn-sm btn-danger" data-action="delete-dep" data-id="${escHtml(d.id)}">Delete</button>
                    </div>
                  </td>
                </tr>`;
              })
              .join('')}
          </tbody>
        </table>`
      : `<div class="empty-state">${escHtml(t('noDeployments'))}</div>`;

    const flowRows = state.flows.length
      ? `<table class="data-table">
          <thead>
            <tr>
              <th>${escHtml(t('col.flow'))}</th>
              <th>${escHtml(t('col.id'))}</th>
              <th>${escHtml(t('col.labels'))}</th>
              <th>${escHtml(t('col.updated'))}</th>
              <th>${escHtml(t('col.actions'))}</th>
            </tr>
          </thead>
          <tbody>
            ${state.flows
              .map((f) => {
                const labels = f.labels && typeof f.labels === 'object' ? Object.entries(f.labels) : [];
                return `
                  <tr>
                    <td class="mono" style="font-weight:600">${escHtml(f.namespace)}/${escHtml(f.name)}</td>
                    <td>${idChip(f.id)}</td>
                    <td>${labels.length ? labels.map(([k, v]) => `<span class="pill-tag mono">${escHtml(k)}=${escHtml(String(v))}</span>`).join(' ') : '<span class="muted">—</span>'}</td>
                    <td class="tnum muted">${escHtml(fmtIsoShort(f.updated_at))}</td>
                    <td><button type="button" class="btn btn-sm btn-ghost" data-action="jump-flow-runs" data-id="${escHtml(f.id)}">${escHtml(t('nav.runs'))} →</button></td>
                  </tr>`;
              })
              .join('')}
          </tbody>
        </table>`
      : `<div class="empty-state">No flows registered yet.</div>`;

    return `
      <div class="panel">
        <div class="panel-header">
          <div class="panel-title-wrap">
            <h2 class="panel-title">Deployments (${state.deployments.length})</h2>
          </div>
          <button type="button" class="btn btn-primary btn-sm" data-action="open-dep-modal">${ICONS.plus}<span>${escHtml(t('btn.newDeployment'))}</span></button>
        </div>
        <div class="table-wrap">${depRows}</div>
      </div>

      <div class="panel">
        <div class="panel-header">
          <div class="panel-title-wrap">
            <h2 class="panel-title">${escHtml(t('registeredFlows'))} (${state.flows.length})</h2>
          </div>
        </div>
        <div class="table-wrap">${flowRows}</div>
      </div>`;
  }

  function renderPoolsView() {
    const cards = state.pools.length
      ? `<div class="cards-grid">
          ${state.pools
            .map((p) => {
              const workers = state.workersByPool[p.id] || [];
              const queues = state.queuesByPool[p.id] || [];
              const online = workers.filter((w) => w.status === 'online').length;
              const queuesHtml = queues.length
                ? `<div class="pool-workers-box">
                    ${queues
                      .map(
                        (q) => `
                        <div class="pool-worker-row" style="gap:8px">
                          <div style="display:flex;align-items:center;gap:6px;min-width:0;flex-wrap:wrap">
                            <span class="badge badge-info mono">P${escHtml(q.priority)}</span>
                            <span class="mono truncate" style="font-weight:600">${escHtml(q.name)}</span>
                            ${q.concurrency_limit !== null && q.concurrency_limit !== undefined ? `<span class="badge badge-neutral mono">cap=${escHtml(q.concurrency_limit)}</span>` : ''}
                            ${q.paused ? `<span class="badge badge-warn">${escHtml(t('paused'))}</span>` : ''}
                          </div>
                          <div class="row-actions" style="flex-shrink:0">
                            <button type="button" class="btn btn-sm btn-ghost" data-action="toggle-queue" data-id="${escHtml(q.id)}">${q.paused ? 'Resume' : 'Pause'}</button>
                            <button type="button" class="btn btn-sm btn-danger" data-action="delete-queue" data-id="${escHtml(q.id)}">Delete</button>
                          </div>
                        </div>`
                      )
                      .join('')}
                   </div>`
                : `<div class="muted" style="font-size:12px">No work queues yet (runs use default priority P1000).</div>`;
              const workerHtml = workers.length
                ? `<div class="pool-workers-box">
                    ${workers
                      .map(
                        (w) => `
                        <div class="pool-worker-row">
                          <div style="display:flex;align-items:center;gap:7px;min-width:0">
                            <span class="status-dot ${w.status === 'online' ? 'online' : 'offline'}"></span>
                            <span class="mono truncate" style="font-weight:600">${escHtml(w.name)}</span>
                          </div>
                          <span class="muted tnum" title="${escHtml(fmtIsoShort(w.last_heartbeat_at))}">${escHtml(w.status)} · ${escHtml(fmtRelTime(w.last_heartbeat_at))}</span>
                        </div>`
                      )
                      .join('')}
                   </div>`
                : `<div class="muted" style="font-size:12px">${escHtml(t('noWorkers'))}</div>`;

              return `
                <article class="entity-card">
                  <div class="entity-card-head">
                    <div>
                      <div class="entity-card-title">
                        <span>${escHtml(p.name)}</span>
                        <span class="badge badge-info mono">${escHtml(p.pool_type)}</span>
                        ${p.paused ? `<span class="badge badge-warn">${escHtml(t('paused'))}</span>` : ''}
                      </div>
                      <div class="cell-secondary" style="margin-top:5px">${idChip(p.id)}</div>
                    </div>
                    <div class="entity-card-controls">
                      <button type="button" class="switch ${!p.paused ? 'on' : ''}" data-action="toggle-pool" data-id="${escHtml(p.id)}" aria-label="Toggle pool active"></button>
                      <button type="button" class="btn btn-sm btn-ghost" data-action="open-pool-modal" data-id="${escHtml(p.id)}">${escHtml(t('btn.edit'))}</button>
                    </div>
                  </div>
                  <div style="display:flex;align-items:center;justify-content:space-between;font-size:12px;margin-top:2px">
                    <span class="text-secondary">Work Queues (${queues.length})</span>
                    <button type="button" class="btn btn-sm btn-ghost" data-action="open-queue-modal" data-pool-id="${escHtml(p.id)}">+ Queue</button>
                  </div>
                  ${queuesHtml}
                  <div style="display:flex;align-items:center;justify-content:space-between;font-size:12px;margin-top:4px">
                    <span class="text-secondary">${escHtml(t('workers'))}</span>
                    <span class="badge ${online > 0 ? 'badge-ok' : 'badge-neutral'} tnum">${online}/${workers.length} ${escHtml(t('online'))}</span>
                  </div>
                  ${workerHtml}
                  <details class="template-disclosure">
                    <summary>${escHtml(t('jobTemplate'))}</summary>
                    <pre class="code-box">${escHtml(JSON.stringify(p.base_job_template || {}, null, 2))}</pre>
                  </details>
                </article>`;
            })
            .join('')}
        </div>`
      : `<div class="panel"><div class="empty-state">${escHtml(t('noPools'))}</div></div>`;

    return `
      <div class="toolbar">
        <div class="text-secondary">${state.pools.length} ${escHtml(t('kpi.workPools'))}</div>
        <button type="button" class="btn btn-primary btn-sm" data-action="open-pool-modal">${ICONS.plus}<span>${escHtml(t('btn.newPool'))}</span></button>
      </div>
      ${cards}`;
  }

  function renderConcurrencyView() {
    const rows = state.limits.length
      ? `<table class="data-table">
          <thead>
            <tr>
              <th>${escHtml(t('col.tag'))}</th>
              <th>${escHtml(t('col.utilization'))}</th>
              <th>${escHtml(t('col.decay'))}</th>
              <th>${escHtml(t('col.active'))}</th>
              <th>${escHtml(t('col.updated'))}</th>
              <th>${escHtml(t('col.actions'))}</th>
            </tr>
          </thead>
          <tbody>
            ${state.limits
              .map((lim) => {
                const max = Math.max(0, Number(lim.max_slots || 0));
                const active = Math.max(0, Number(lim.active_slots || 0));
                const pct = max > 0 ? Math.min(100, Math.round((active / max) * 100)) : 0;
                const fillCls = pct >= 90 ? 'crit' : pct >= 70 ? 'warn' : '';
                return `
                  <tr>
                    <td>
                      <div class="cell-primary mono">${escHtml(lim.tag)}</div>
                      <div class="cell-secondary">${idChip(lim.id)}</div>
                    </td>
                    <td>
                      <div class="util-bar-wrap">
                        <div class="util-bar-labels">
                          <span>${active} / ${max} slots</span>
                          <span class="muted">${pct}%</span>
                        </div>
                        <div class="util-track"><div class="util-fill ${fillCls}" style="width:${pct}%"></div></div>
                      </div>
                    </td>
                    <td class="mono tnum">${escHtml(lim.slot_decay_per_second ?? 0)}</td>
                    <td>
                      <button type="button" class="switch ${lim.active ? 'on' : ''}" data-action="toggle-limit" data-tag="${escHtml(lim.tag)}" aria-label="Toggle limit active"></button>
                    </td>
                    <td class="tnum muted">${escHtml(fmtIsoShort(lim.updated_at))}</td>
                    <td>
                      <button type="button" class="btn btn-sm btn-ghost" data-action="open-limit-modal" data-tag="${escHtml(lim.tag)}">${escHtml(t('btn.edit'))}</button>
                    </td>
                  </tr>`;
              })
              .join('')}
          </tbody>
        </table>`
      : `<div class="empty-state">${escHtml(t('noLimits'))}</div>`;

    return `
      <div class="panel">
        <div class="panel-header">
          <div class="panel-title-wrap">
            <h2 class="panel-title">${escHtml(t('title.concurrency'))} (${state.limits.length})</h2>
          </div>
          <button type="button" class="btn btn-primary btn-sm" data-action="open-limit-modal">${ICONS.plus}<span>${escHtml(t('btn.newLimit'))}</span></button>
        </div>
        <div class="table-wrap">${rows}</div>
      </div>`;
  }

  function renderAutomationsView() {
    const cards = state.automations.length
      ? `<div class="automation-list">
          ${state.automations
            .map((a) => {
              const kind = a.trigger_spec?.kind || 'reactive';
              const actions = Array.isArray(a.actions_spec) ? a.actions_spec : [];
              return `
                <article class="entity-card">
                  <div class="entity-card-head">
                    <div>
                      <div class="entity-card-title">
                        <span>${escHtml(a.name)}</span>
                        <span class="badge ${kind === 'proactive' ? 'badge-violet' : 'badge-info'} mono">${escHtml(kind)}</span>
                      </div>
                      <div class="cell-secondary" style="margin-top:4px">${idChip(a.id)} · ${escHtml(fmtIsoShort(a.updated_at))}</div>
                    </div>
                    <div class="entity-card-controls">
                      <button type="button" class="switch ${a.enabled ? 'on' : ''}" data-action="toggle-automation" data-id="${escHtml(a.id)}" aria-label="Toggle automation enabled"></button>
                      <button type="button" class="btn btn-sm btn-ghost" data-action="open-auto-modal" data-id="${escHtml(a.id)}">${escHtml(t('btn.edit'))}</button>
                      <button type="button" class="btn btn-sm btn-danger" data-action="delete-automation" data-id="${escHtml(a.id)}">${escHtml(t('btn.delete'))}</button>
                    </div>
                  </div>
                  <div class="automation-summary mono">${summarizeTrigger(a.trigger_spec)}</div>
                  <div class="automation-actions-row">
                    ${actions.map((act) => `<span class="pill-tag mono">${summarizeAction(act)}</span>`).join('')}
                  </div>
                </article>`;
            })
            .join('')}
        </div>`
      : `<div class="panel"><div class="empty-state">${escHtml(t('noAutomations'))}</div></div>`;

    return `
      <div class="toolbar">
        <div class="text-secondary">${state.automations.filter((a) => a.enabled).length} / ${state.automations.length} ${escHtml(t('kpi.enabledRules'))}</div>
        <div class="panel-actions">
          <button type="button" class="btn btn-ghost btn-sm" data-action="open-webhook-modal">${ICONS.webhook}<span>${escHtml(t('btn.webhookTester'))}</span></button>
          <button type="button" class="btn btn-primary btn-sm" data-action="open-auto-modal">${ICONS.plus}<span>${escHtml(t('btn.newAutomation'))}</span></button>
        </div>
      </div>
      ${cards}`;
  }

  function renderVariablesView() {
    const rows = state.variables.length
      ? `<table class="data-table">
          <thead>
            <tr>
              <th>Key</th>
              <th>Value</th>
              <th>Type</th>
              <th>Description</th>
              <th>${escHtml(t('col.updated'))}</th>
              <th>${escHtml(t('col.actions'))}</th>
            </tr>
          </thead>
          <tbody>
            ${state.variables
              .map((v) => {
                const revealed = state.revealedVars[v.key];
                const displayVal = v.is_secret
                  ? revealed !== undefined
                    ? typeof revealed === 'string'
                      ? revealed
                      : JSON.stringify(revealed)
                    : '••••••••'
                  : typeof v.value === 'string'
                    ? v.value
                    : JSON.stringify(v.value);
                return `
                  <tr>
                    <td class="mono" style="font-weight:600">${escHtml(v.key)}</td>
                    <td class="mono truncate" style="max-width:300px" title="${escHtml(displayVal)}">${escHtml(displayVal)}</td>
                    <td>${v.is_secret ? '<span class="badge badge-warn">secret</span>' : '<span class="badge badge-neutral">plain</span>'}</td>
                    <td class="text-secondary">${escHtml(v.description || '—')}</td>
                    <td class="tnum muted">${escHtml(fmtIsoShort(v.updated_at))}</td>
                    <td>
                      <div class="row-actions">
                        ${v.is_secret ? `<button type="button" class="btn btn-sm btn-ghost" data-action="reveal-var" data-key="${escHtml(v.key)}">${escHtml(revealed !== undefined ? 'Hide' : t('btn.reveal'))}</button>` : ''}
                        <button type="button" class="btn btn-sm btn-ghost" data-action="open-var-modal" data-key="${escHtml(v.key)}">${escHtml(t('btn.edit'))}</button>
                        <button type="button" class="btn btn-sm btn-danger" data-action="delete-var" data-key="${escHtml(v.key)}">${escHtml(t('btn.delete'))}</button>
                      </div>
                    </td>
                  </tr>`;
              })
              .join('')}
          </tbody>
        </table>`
      : `<div class="empty-state">${escHtml(t('noVariables'))}</div>`;

    return `
      <div class="panel">
        <div class="panel-header">
          <div class="panel-title-wrap">
            <h2 class="panel-title">${escHtml(t('title.variables'))} (${state.variables.length})</h2>
          </div>
          <button type="button" class="btn btn-primary btn-sm" data-action="open-var-modal">${ICONS.plus}<span>${escHtml(t('btn.newVariable'))}</span></button>
        </div>
        <div class="table-wrap">${rows}</div>
      </div>`;
  }

  function renderEventsView() {
    const sourceList = state.eventsMode === 'history' ? state.historyEvents : state.liveEvents;
    const prefix = state.eventsFilter.name_prefix.trim();
    const kind = state.eventsFilter.resource_kind.trim();
    const filtered = sourceList.filter((ev) => {
      if (prefix && !String(ev.name || '').startsWith(prefix)) return false;
      if (kind && String(ev.resource_kind || '') !== kind) return false;
      return true;
    });

    const selected = filtered.find((ev) => ev.id === state.selectedEventId) || filtered[0] || null;
    if (selected && state.selectedEventId !== selected.id) {
      state.selectedEventId = selected.id;
    }

    const listHtml = filtered.length
      ? `<div class="event-feed-list events-list-scroll">
          ${filtered
            .map(
              (ev) => `
              <div class="event-feed-item ${selected && selected.id === ev.id ? 'selected' : ''}" data-action="select-event" data-id="${escHtml(ev.id)}">
                <div class="event-feed-main">
                  <div class="event-name mono">${escHtml(ev.name)}</div>
                  <div class="event-meta">
                    <span class="pill-tag">${escHtml(ev.resource_kind || 'event')}</span>
                    <span class="mono truncate">${escHtml(ev.resource_id || '—')}</span>
                  </div>
                </div>
                <span class="event-time">${escHtml(fmtClock(ev.occurred_at))}</span>
              </div>`
            )
            .join('')}
        </div>`
      : `<div class="empty-state">${escHtml(t('noEvents'))}</div>`;

    const inspectorHtml = selected
      ? `
        <div class="panel-header">
          <div class="panel-title-wrap">
            <h2 class="panel-title mono truncate">${escHtml(selected.name)}</h2>
            <span class="panel-subtitle">${escHtml(fmtIsoShort(selected.occurred_at))} UTC</span>
          </div>
          <div class="panel-actions">
            ${selected.resource_kind === 'flow_run' && selected.resource_id
              ? `<button type="button" class="btn btn-sm btn-primary" data-action="inspect-run" data-id="${escHtml(selected.resource_id)}">${escHtml(t('btn.inspectRun'))}</button>`
              : ''}
            <button type="button" class="btn btn-sm btn-ghost" data-action="copy" data-copy="${escHtml(JSON.stringify(selected, null, 2))}">${escHtml(t('btn.copy'))}</button>
          </div>
        </div>
        <div class="panel-body" style="display:flex;flex-direction:column;gap:12px">
          <div class="drawer-meta-grid">
            <span><strong>ID:</strong> ${idChip(selected.id)}</span>
            <span><strong>kind:</strong> <span class="pill-tag">${escHtml(selected.resource_kind || '—')}</span></span>
            <span><strong>resource_id:</strong> <span class="mono">${escHtml(selected.resource_id || '—')}</span></span>
          </div>
          <pre class="code-box" style="max-height:430px">${escHtml(JSON.stringify(selected.payload ?? {}, null, 2))}</pre>
        </div>`
      : `<div class="empty-state">${escHtml(t('selectEvent'))}</div>`;

    return `
      <div class="panel">
        <div class="panel-header">
          <div class="toolbar" style="width:100%">
            <div class="chip-group">
              <button type="button" class="filter-chip ${state.eventsMode === 'live' ? 'active' : ''}" data-action="events-mode" data-mode="live">${escHtml(t('liveMode'))} (${state.liveEvents.length})</button>
              <button type="button" class="filter-chip ${state.eventsMode === 'history' ? 'active' : ''}" data-action="events-mode" data-mode="history">${escHtml(t('historyMode'))} (${state.historyEvents.length})</button>
              <button type="button" class="btn btn-sm btn-ghost" data-action="toggle-events-pause">${escHtml(state.eventsPaused ? t('btn.resume') : t('btn.pause'))}</button>
              <button type="button" class="btn btn-sm btn-ghost" data-action="clear-events">${escHtml(t('btn.clear'))}</button>
            </div>
            <div class="panel-actions">
              <input type="text" class="input-control mono" id="evPrefixInput" placeholder="name_prefix" value="${escHtml(state.eventsFilter.name_prefix)}" style="width:190px" />
              <input type="text" class="input-control mono" id="evKindInput" placeholder="resource_kind" value="${escHtml(state.eventsFilter.resource_kind)}" style="width:130px" />
              <button type="button" class="btn btn-sm btn-primary" data-action="query-events">${escHtml(t('btn.queryHistory'))}</button>
            </div>
          </div>
        </div>
      </div>

      <div class="events-split">
        <div class="panel">${listHtml}</div>
        <div class="panel">${inspectorHtml}</div>
      </div>`;
  }

  function renderLogsView() {
    const f = state.globalLogsFilter;
    const rows = state.globalLogs.length
      ? `<div class="log-console" style="max-height:580px">
          ${state.globalLogs
            .map((l) => {
              const lc = String(l.level || 'info').toLowerCase();
              return `
                <div class="log-row log-row-global lvl-${escHtml(lc)}">
                  <span class="log-ts">${escHtml(fmtClock(l.timestamp))}</span>
                  <span class="log-lvl lvl-${escHtml(lc)}">${escHtml(lc.toUpperCase())}</span>
                  <span class="log-logger" title="${escHtml(l.logger_name)}">${escHtml(l.logger_name || 'rustflow')}</span>
                  ${l.flow_run_id ? `<button type="button" class="log-run-link" data-action="inspect-run" data-id="${escHtml(l.flow_run_id)}" title="${escHtml(l.flow_run_id)}">${escHtml(shortId(l.flow_run_id))}</button>` : '<span class="muted">—</span>'}
                  <span class="log-msg">${escHtml(l.message)}</span>
                </div>`;
            })
            .join('')}
         </div>`
      : `<div class="empty-state">${escHtml(t('noLogs'))}</div>`;

    return `
      <div class="panel">
        <div class="panel-header">
          <div class="toolbar" style="width:100%;flex-wrap:wrap;gap:8px">
            <div class="chip-group">
              <button type="button" class="filter-chip ${state.globalLogsMode === 'history' ? 'active' : ''}" data-action="global-logs-mode" data-mode="history">${escHtml(t('historyMode'))}</button>
              <button type="button" class="filter-chip ${state.globalLogsMode === 'live' ? 'active' : ''}" data-action="global-logs-mode" data-mode="live">Live Tail SSE</button>
              <button type="button" class="btn btn-sm btn-ghost" data-action="clear-global-logs">${escHtml(t('btn.clear'))}</button>
            </div>
            <div class="panel-actions" style="flex-wrap:wrap">
              <input type="search" class="input-control" id="globalLogQ" placeholder="Search message..." value="${escHtml(f.q)}" style="width:180px" />
              <select class="select-control" id="globalLogLevel" aria-label="Log level">
                ${['', 'DEBUG', 'INFO', 'WARN', 'ERROR'].map((lv) => `<option value="${lv}" ${f.level === lv ? 'selected' : ''}>${lv || 'ALL'}</option>`).join('')}
              </select>
              <input type="text" class="input-control mono" id="globalLogRunId" placeholder="flow_run_id" value="${escHtml(f.flow_run_id)}" style="width:200px" />
              <button type="button" class="btn btn-sm btn-primary" data-action="query-global-logs">${escHtml(state.globalLogsMode === 'live' ? 'Reconnect' : t('btn.queryHistory'))}</button>
            </div>
          </div>
        </div>
        <div class="panel-body">${rows}</div>
      </div>`;
  }

  function renderBlocksView() {
    const typeChips = state.blockTypes.length
      ? state.blockTypes
          .map((bt) => `<button type="button" class="filter-chip" data-action="open-block-modal" data-type="${escHtml(bt.slug)}">${escHtml(bt.display_name)} <span class="mono muted">(${escHtml(bt.slug)})</span></button>`)
          .join('')
      : '<span class="muted">No block types registered.</span>';

    const rows = state.blocks.length
      ? `<table class="data-table">
          <thead>
            <tr>
              <th>Type</th>
              <th>Name</th>
              <th>Description</th>
              <th>Data</th>
              <th>${escHtml(t('col.updated'))}</th>
              <th>${escHtml(t('col.actions'))}</th>
            </tr>
          </thead>
          <tbody>
            ${state.blocks
              .map((b) => {
                const key = `${b.block_type_slug}/${b.name}`;
                const shown = state.revealedBlocks[key] !== undefined ? state.revealedBlocks[key] : b.data;
                return `
                  <tr>
                    <td><span class="badge badge-info mono">${escHtml(b.block_type_slug)}</span></td>
                    <td class="mono" style="font-weight:600">${escHtml(b.name)}</td>
                    <td class="text-secondary">${escHtml(b.description || '—')}</td>
                    <td class="mono truncate" style="max-width:300px" title="${escHtml(JSON.stringify(shown))}">${escHtml(JSON.stringify(shown))}</td>
                    <td class="tnum muted">${escHtml(fmtIsoShort(b.updated_at))}</td>
                    <td>
                      <div class="row-actions">
                        <button type="button" class="btn btn-sm btn-ghost" data-action="reveal-block" data-type="${escHtml(b.block_type_slug)}" data-name="${escHtml(b.name)}">${state.revealedBlocks[key] !== undefined ? 'Hide' : escHtml(t('btn.reveal'))}</button>
                        <button type="button" class="btn btn-sm btn-ghost" data-action="open-block-modal" data-type="${escHtml(b.block_type_slug)}" data-name="${escHtml(b.name)}">${escHtml(t('btn.edit'))}</button>
                        <button type="button" class="btn btn-sm btn-danger" data-action="delete-block" data-type="${escHtml(b.block_type_slug)}" data-name="${escHtml(b.name)}">${escHtml(t('btn.delete'))}</button>
                      </div>
                    </td>
                  </tr>`;
              })
              .join('')}
          </tbody>
        </table>`
      : `<div class="empty-state">${escHtml(t('noBlocks'))}</div>`;

    return `
      <div class="panel">
        <div class="panel-header">
          <div class="panel-title-wrap">
            <h2 class="panel-title">Block Types (${state.blockTypes.length})</h2>
            <span class="panel-subtitle">Click a type to create a schema-validated connector or secret block</span>
          </div>
          <button type="button" class="btn btn-primary btn-sm" data-action="open-block-modal">${ICONS.plus}<span>${escHtml(t('btn.newBlock'))}</span></button>
        </div>
        <div class="panel-body">
          <div class="chip-row-wrap">${typeChips}</div>
        </div>
      </div>

      <div class="panel">
        <div class="panel-header">
          <h2 class="panel-title">Saved Blocks (${state.blocks.length})</h2>
        </div>
        <div class="table-wrap">${rows}</div>
      </div>`;
  }

  function renderAccessView() {
    const p = state.whoami;
    const roleBadge = p?.role === 'admin' ? 'badge-ok' : p?.role === 'operator' ? 'badge-info' : 'badge-neutral';
    const wsRows = state.workspaces.length
      ? `<table class="data-table compact">
          <thead><tr><th>Name</th><th>Description</th><th>${escHtml(t('col.updated'))}</th><th>${escHtml(t('col.actions'))}</th></tr></thead>
          <tbody>
            ${state.workspaces.map((ws) => `
              <tr>
                <td class="mono" style="font-weight:600">${escHtml(ws.name)}</td>
                <td class="text-secondary">${escHtml(ws.description || '—')}</td>
                <td class="tnum muted">${escHtml(fmtIsoShort(ws.updated_at))}</td>
                <td>${ws.name === 'default' ? '<span class="muted">protected</span>' : `<button type="button" class="btn btn-sm btn-danger" data-action="delete-workspace" data-name="${escHtml(ws.name)}">${escHtml(t('btn.delete'))}</button>`}</td>
              </tr>`).join('')}
          </tbody>
        </table>`
      : '<div class="empty-state">No workspaces loaded.</div>';

    const keyRows = state.apiKeys.length
      ? `<table class="data-table compact">
          <thead><tr><th>Name</th><th>Prefix</th><th>Role</th><th>Workspace</th><th>Status</th><th>${escHtml(t('col.actions'))}</th></tr></thead>
          <tbody>
            ${state.apiKeys.map((k) => `
              <tr>
                <td style="font-weight:600">${escHtml(k.name)}</td>
                <td class="mono">${escHtml(k.key_prefix)}…</td>
                <td><span class="badge ${k.role === 'admin' ? 'badge-ok' : k.role === 'operator' ? 'badge-info' : 'badge-neutral'} mono">${escHtml(k.role)}</span></td>
                <td class="mono">${escHtml(k.workspace)}</td>
                <td>${k.revoked ? '<span class="badge badge-bad">revoked</span>' : '<span class="badge badge-ok">active</span>'}</td>
                <td>${k.revoked ? '<span class="muted">—</span>' : `<button type="button" class="btn btn-sm btn-danger" data-action="revoke-api-key" data-id="${escHtml(k.id)}">Revoke</button>`}</td>
              </tr>`).join('')}
          </tbody>
        </table>`
      : `<div class="empty-state">${state.accessError ? escHtml(state.accessError) : 'No dynamic API keys issued yet.'}</div>`;

    const auditRows = state.auditLogs.length
      ? `<table class="data-table compact">
          <thead><tr><th>Time</th><th>Actor</th><th>Role</th><th>Workspace</th><th>Request</th><th>Status</th></tr></thead>
          <tbody>
            ${state.auditLogs.map((a) => `
              <tr>
                <td class="mono muted">${escHtml(fmtIsoShort(a.occurred_at))}</td>
                <td class="mono">${escHtml(a.actor)}</td>
                <td><span class="badge badge-neutral mono">${escHtml(a.role)}</span></td>
                <td class="mono">${escHtml(a.workspace)}</td>
                <td class="mono truncate" style="max-width:340px" title="${escHtml(a.detail || '')}"><strong>${escHtml(a.method)}</strong> ${escHtml(a.path)}</td>
                <td><span class="badge ${a.status_code >= 400 ? 'badge-bad' : 'badge-ok'} tnum">${escHtml(a.status_code)}</span></td>
              </tr>`).join('')}
          </tbody>
        </table>`
      : `<div class="empty-state">${state.accessError ? 'Admin role required to view audit logs.' : 'No audit log entries recorded yet.'}</div>`;

    return `
      <div class="panel">
        <div class="identity-banner">
          <div class="identity-meta">
            <strong>Identity:</strong>
            <span class="mono">${escHtml(p?.actor || 'anonymous')}</span>
            <span class="badge ${roleBadge} mono">${escHtml(p?.role || 'unknown')}</span>
            <span class="pill-tag mono">workspace: ${escHtml(p?.workspace || state.workspace || '*')}</span>
            <span class="pill-tag mono">${escHtml(p?.is_anonymous ? 'open-mode' : 'authenticated')}</span>
          </div>
          <button type="button" class="btn btn-sm btn-ghost" data-action="open-auth-modal">Switch Credentials / Workspace</button>
        </div>
      </div>

      <div class="analytics-grid">
        <div class="panel">
          <div class="panel-header">
            <h2 class="panel-title">Workspaces (${state.workspaces.length})</h2>
            <button type="button" class="btn btn-primary btn-sm" data-action="open-workspace-modal">${ICONS.plus}<span>${escHtml(t('btn.newWorkspace'))}</span></button>
          </div>
          <div class="table-wrap">${wsRows}</div>
        </div>

        <div class="panel">
          <div class="panel-header">
            <h2 class="panel-title">API Keys (${state.apiKeys.length})</h2>
            <button type="button" class="btn btn-primary btn-sm" data-action="open-key-modal">${ICONS.plus}<span>${escHtml(t('btn.newKey'))}</span></button>
          </div>
          <div class="table-wrap">${keyRows}</div>
        </div>
      </div>

      <div class="panel">
        <div class="panel-header">
          <h2 class="panel-title">Audit Logs (${state.auditLogs.length})</h2>
          <button type="button" class="btn btn-sm btn-ghost" data-action="refresh-access">${escHtml(t('btn.refresh'))}</button>
        </div>
        <div class="table-wrap">${auditRows}</div>
      </div>`;
  }

  /* ── Slide-Over Run Inspector Drawer ────────────────────────────────── */

  async function openRunDrawer(runId) {
    if (state.drawer.runId && state.drawer.runId !== runId) {
      closeDrawerLogSSE();
      state.drawer.logTaskId = '';
    }
    state.drawer.open = true;
    state.drawer.runId = runId;
    state.drawer.tab = state.drawer.tab || 'tasks';
    state.drawer.loading = true;
    $('#drawerBackdrop').hidden = false;
    const drawer = $('#runDrawer');
    drawer.hidden = false;
    drawer.setAttribute('aria-hidden', 'false');
    renderDrawer();
    await loadDrawerData(runId, false);
  }

  function closeRunDrawer() {
    closeDrawerLogSSE();
    state.drawer.open = false;
    state.drawer.runId = null;
    $('#drawerBackdrop').hidden = true;
    const drawer = $('#runDrawer');
    drawer.hidden = true;
    drawer.setAttribute('aria-hidden', 'true');
    if (location.hash.startsWith('#runs/')) {
      history.replaceState(null, '', '#runs');
    }
  }

  async function loadDrawerData(runId, silent) {
    if (!silent) {
      state.drawer.loading = true;
      renderDrawer();
    }
    try {
      const [detail, transRes, logsRes, subflowsRes] = await Promise.all([
        apiFetch(`/api/v1/flow-runs/${encodeURIComponent(runId)}`),
        apiFetch(`/api/v1/flow-runs/${encodeURIComponent(runId)}/transitions`),
        apiFetch(`/api/v1/flow-runs/${encodeURIComponent(runId)}/logs?limit=250`),
        apiFetch(`/api/v1/flow-runs?root_flow_run_id=${encodeURIComponent(runId)}&limit=50`).catch(() => ({ flow_runs: [] })),
      ]);
      if (state.drawer.runId !== runId) return;
      state.drawer.flowRun = detail.flow_run;
      state.drawer.taskRuns = detail.task_runs || [];
      state.drawer.artifacts = detail.artifacts || [];
      state.drawer.subflows = (subflowsRes.flow_runs || []).filter((sf) => sf.id !== runId);
      state.drawer.transitions = transRes.transitions || [];
      state.drawer.logs = logsRes.logs || [];
      state.drawer.loading = false;
      renderDrawer();
    } catch (err) {
      state.drawer.loading = false;
      if (!silent) toast(`Failed to load run details: ${err.message}`, 'bad');
      renderDrawer();
    }
  }

  function renderDrawer() {
    const drawer = $('#runDrawer');
    if (!drawer || !state.drawer.open) return;

    const r = state.drawer.flowRun;
    if (state.drawer.loading && !r) {
      drawer.innerHTML = `
        <div class="drawer-header">
          <div class="drawer-title-row">
            <h2 class="drawer-title">Loading ${escHtml(shortId(state.drawer.runId))}…</h2>
            <button type="button" class="icon-btn" data-action="close-drawer" aria-label="Close">${ICONS.close}</button>
          </div>
        </div>
        <div class="drawer-body"><div class="skeleton-card"></div></div>`;
      return;
    }

    if (!r) {
      drawer.innerHTML = `
        <div class="drawer-header">
          <div class="drawer-title-row">
            <h2 class="drawer-title">Flow Run Not Found</h2>
            <button type="button" class="icon-btn" data-action="close-drawer" aria-label="Close">${ICONS.close}</button>
          </div>
        </div>
        <div class="drawer-body"><div class="empty-state">${escHtml(state.drawer.runId)}</div></div>`;
      return;
    }

    const canCancel = !TERMINAL_STATES.has(r.state_type);
    const tabs = [
      { id: 'tasks', label: `${t('drawer.tasks')} (${state.drawer.taskRuns.length})` },
      { id: 'artifacts', label: `${t('drawer.artifacts')} (${state.drawer.artifacts.length})` },
      { id: 'transitions', label: `${t('drawer.transitions')} (${state.drawer.transitions.length})` },
      { id: 'logs', label: `${t('drawer.logs')} (${state.drawer.logs.length})` },
      { id: 'json', label: t('drawer.json') },
    ];

    let bodyHtml = '';
    if (state.drawer.tab === 'tasks') {
      const tasks = state.drawer.taskRuns;
      const subflows = state.drawer.subflows || [];
      const subflowsHtml = subflows.length
        ? `
          <div class="panel">
            <div class="panel-header"><h3 class="panel-title">${escHtml(t('subflows'))} (${subflows.length})</h3></div>
            <div class="table-wrap">
              <table class="data-table compact">
                <tbody>
                  ${subflows
                    .map(
                      (sf) => `
                    <tr class="clickable" data-action="inspect-run" data-id="${escHtml(sf.id)}">
                      <td>
                        <div class="cell-primary">${escHtml(sf.name)}</div>
                        <div class="cell-secondary mono">${escHtml(flowLabel(sf.flow_id))}</div>
                      </td>
                      <td>${badgeHtml(sf.state_type)}</td>
                      <td class="tnum">${escHtml(formatDurationMs(runDurationMs(sf)))}</td>
                      <td style="text-align:right"><button type="button" class="btn btn-xs btn-ghost" data-action="inspect-run" data-id="${escHtml(sf.id)}">${escHtml(t('btn.inspect'))} →</button></td>
                    </tr>`
                    )
                    .join('')}
                </tbody>
              </table>
            </div>
          </div>`
        : '';
      bodyHtml = tasks.length
        ? `
          ${subflowsHtml}
          <div class="panel">
            <div class="panel-header">
              <h3 class="panel-title">${state.drawer.tasksView === 'dag' ? 'Task Dependency DAG' : 'Gantt Execution Timeline'}</h3>
              <div class="chip-group">
                <button type="button" class="filter-chip ${state.drawer.tasksView !== 'dag' ? 'active' : ''}" data-action="tasks-view" data-mode="gantt">Gantt</button>
                <button type="button" class="filter-chip ${state.drawer.tasksView === 'dag' ? 'active' : ''}" data-action="tasks-view" data-mode="dag">DAG</button>
              </div>
            </div>
            <div class="panel-body">${state.drawer.tasksView === 'dag' ? renderTaskDagSvg(tasks) : renderTaskGanttSvg(r, tasks)}</div>
          </div>
          <div class="panel">
            <div class="table-wrap">
              <table class="data-table compact">
                <thead>
                  <tr>
                    <th>${escHtml(t('col.task'))}</th>
                    <th>${escHtml(t('col.state'))}</th>
                    <th>${escHtml(t('col.attempt'))}</th>
                    <th>${escHtml(t('col.duration'))}</th>
                    <th>${escHtml(t('col.cache'))}</th>
                  </tr>
                </thead>
                <tbody>
                  ${tasks
                    .map(
                      (tr) => `
                      <tr>
                        <td>
                          <div class="cell-primary">${escHtml(tr.name)}</div>
                          <div class="cell-secondary mono">${escHtml(tr.task_key)}</div>
                          ${tr.state_message ? `<div class="cell-secondary ${tr.state_type === 'failed' || tr.state_type === 'crashed' || tr.state_type === 'cancelled' || tr.state_type === 'cancelling' ? 'msg-bad' : tr.state_type === 'completed' ? 'msg-ok' : 'msg-info'}">${escHtml(tr.state_message)}</div>` : ''}
                        </td>
                        <td>${badgeHtml(tr.state_type)}</td>
                        <td class="mono tnum">${tr.attempt > 1 ? `<span class="badge badge-warn">×${escHtml(tr.attempt)}</span>` : `×${escHtml(tr.attempt)}`}</td>
                        <td class="tnum">${runDurationMs(tr) != null ? escHtml(formatDurationMs(runDurationMs(tr))) : (tr.cache_key && tr.state_type === 'completed' ? `<span class="badge badge-info">cached</span>` : '—')}</td>
                        <td>
                          ${tr.cache_key ? `<span class="pill-tag mono">cache:${escHtml(tr.cache_key)}</span>` : ''}
                          ${tr.state_data_ref ? `<div class="cell-secondary mono truncate" style="max-width:220px" title="${escHtml(tr.state_data_ref)}">${escHtml(tr.state_data_ref)}</div>` : ''}
                          ${!tr.cache_key && !tr.state_data_ref ? '<span class="muted">—</span>' : ''}
                        </td>
                      </tr>`
                    )
                    .join('')}
                </tbody>
              </table>
            </div>
          </div>`
        : `${subflowsHtml}<div class="empty-state">${escHtml(t('noTasks'))}</div>`;
    } else if (state.drawer.tab === 'artifacts') {
      const arts = state.drawer.artifacts || [];
      bodyHtml = arts.length
        ? `<div class="artifact-list">
            ${arts
              .map(
                (art) => `
                <article class="artifact-card">
                  <div class="artifact-card-head">
                    <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
                      <span class="badge badge-info mono">${escHtml(art.kind)}</span>
                      <span class="mono" style="font-weight:600">${escHtml(art.key || shortId(art.id))}</span>
                      ${art.description ? `<span class="muted">${escHtml(art.description)}</span>` : ''}
                    </div>
                    <span class="mono muted" style="font-size:11px">${escHtml(fmtIsoShort(art.created_at))}</span>
                  </div>
                  <div class="artifact-card-body">${renderArtifactBody(art)}</div>
                </article>`
              )
              .join('')}
           </div>`
        : `<div class="empty-state">${escHtml(t('noArtifacts'))}</div>`;
    } else if (state.drawer.tab === 'transitions') {
      const list = state.drawer.transitions;
      bodyHtml = list.length
        ? `<div class="timeline">
            ${list
              .map((tr, i) => {
                const prev = i > 0 ? Date.parse(list[i - 1].occurred_at) : null;
                const cur = Date.parse(tr.occurred_at);
                const delta = prev != null && !Number.isNaN(prev) && !Number.isNaN(cur) ? `+${formatDurationMs(Math.max(0, cur - prev))}` : '';
                const color = stateMeta(tr.to_state).color;
                return `
                  <div class="timeline-item">
                    <span class="timeline-node" style="background:${color}"></span>
                    <div class="timeline-card">
                      <div class="timeline-head">
                        <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
                          <span class="mono muted">${escHtml(tr.from_state || '∅')}</span>
                          <span class="muted">→</span>
                          ${badgeHtml(tr.to_state)}
                          ${delta ? `<span class="pill-tag mono tnum">${escHtml(delta)}</span>` : ''}
                        </div>
                        <span class="mono muted" style="font-size:11px">${escHtml(fmtIsoShort(tr.occurred_at))}</span>
                      </div>
                      ${tr.reason ? `<div class="timeline-reason">${escHtml(tr.reason)}</div>` : ''}
                    </div>
                  </div>`;
              })
              .join('')}
           </div>`
        : `<div class="empty-state">${escHtml(t('noTransitions'))}</div>`;
    } else if (state.drawer.tab === 'logs') {
      const lvl = state.drawer.logLevel;
      const q = state.drawer.logSearch.trim().toLowerCase();
      const taskFilter = state.drawer.logTaskId;
      const filteredLogs = state.drawer.logs.filter((l) => {
        if (taskFilter && l.task_run_id !== taskFilter) return false;
        if (lvl !== 'ALL' && String(l.level || '').toUpperCase() !== lvl) return false;
        if (q && !`${l.message} ${l.logger_name}`.toLowerCase().includes(q)) return false;
        return true;
      });
      bodyHtml = `
        <div class="toolbar" style="flex-wrap:wrap;gap:8px">
          <div class="chip-group">
            ${['ALL', 'DEBUG', 'INFO', 'WARN', 'ERROR']
              .map((k) => `<button type="button" class="filter-chip ${lvl === k ? 'active' : ''}" data-action="log-level" data-level="${k}">${k}</button>`)
              .join('')}
          </div>
          <div class="panel-actions" style="flex-wrap:wrap">
            <select class="select-control" id="drawerLogTaskFilter" aria-label="Filter by task">
              <option value="">All Tasks</option>
              ${state.drawer.taskRuns.map((tr) => `<option value="${escHtml(tr.id)}" ${taskFilter === tr.id ? 'selected' : ''}>${escHtml(tr.name)}</option>`).join('')}
            </select>
            <input type="search" class="input-control" id="drawerLogSearch" placeholder="Filter logs..." value="${escHtml(state.drawer.logSearch)}" style="width:150px" />
            <button type="button" class="btn btn-sm ${state.drawer.logStreamActive ? 'btn-primary' : 'btn-ghost'}" data-action="toggle-drawer-log-stream">${state.drawer.logStreamActive ? '● Live' : 'Live Stream'}</button>
            <button type="button" class="btn btn-sm btn-ghost" data-action="copy-logs">${escHtml(t('btn.copy'))}</button>
            <button type="button" class="btn btn-sm btn-ghost" data-action="download-logs">${escHtml(t('btn.download'))}</button>
          </div>
        </div>
        ${filteredLogs.length
          ? `<div class="log-console">
              ${filteredLogs
                .map((l) => {
                  const lc = String(l.level || 'info').toLowerCase();
                  return `
                    <div class="log-row lvl-${escHtml(lc)}">
                      <span class="log-ts">${escHtml(fmtClock(l.timestamp))}</span>
                      <span class="log-lvl lvl-${escHtml(lc)}">${escHtml(lc.toUpperCase())}</span>
                      <span class="log-logger" title="${escHtml(l.logger_name)}">${escHtml(l.logger_name || 'rustflow')}</span>
                      <span class="log-msg">${escHtml(l.message)}</span>
                    </div>`;
                })
                .join('')}
             </div>`
          : `<div class="empty-state">${escHtml(t('noLogs'))}</div>`}`;
    } else if (state.drawer.tab === 'json') {
      bodyHtml = `
        <div class="panel">
          <div class="panel-header">
            <h3 class="panel-title">${escHtml(t('drawer.parameters'))}</h3>
            <button type="button" class="btn btn-sm btn-ghost" data-action="copy" data-copy="${escHtml(JSON.stringify(r.parameters ?? {}, null, 2))}">${escHtml(t('btn.copy'))}</button>
          </div>
          <div class="panel-body"><pre class="code-box">${escHtml(JSON.stringify(r.parameters ?? {}, null, 2))}</pre></div>
        </div>
        <div class="panel">
          <div class="panel-header">
            <h3 class="panel-title">${escHtml(t('drawer.rawPayload'))}</h3>
            <button type="button" class="btn btn-sm btn-ghost" data-action="copy" data-copy="${escHtml(JSON.stringify(r, null, 2))}">${escHtml(t('btn.copy'))}</button>
          </div>
          <div class="panel-body"><pre class="code-box">${escHtml(JSON.stringify(r, null, 2))}</pre></div>
        </div>`;
    }

    withPreservedFocus(() => {
      drawer.innerHTML = `
      <div class="drawer-header">
        <div class="drawer-title-row">
          <div>
            <h2 class="drawer-title">
              <span>${escHtml(r.name)}</span>
              ${badgeHtml(r.state_type)}
            </h2>
            <div class="drawer-meta-grid" style="margin-top:6px">
              ${idChip(r.id)}
              <span class="mono">${escHtml(flowLabel(r.flow_id))}</span>
              <span class="mono muted">v${escHtml(r.version)}</span>
              <span class="tnum">${escHtml(formatDurationMs(runDurationMs(r)))}</span>
              <span class="muted">${escHtml(fmtIsoShort(r.start_time || r.created_at))}</span>
            </div>
          </div>
          <div class="row-actions">
            <button type="button" class="btn btn-sm btn-ghost" data-action="refresh-drawer">${escHtml(t('btn.refresh'))}</button>
            ${r.deployment_id ? `<button type="button" class="btn btn-sm btn-primary" data-action="open-trigger-modal" data-id="${escHtml(r.deployment_id)}">${ICONS.play}<span>${escHtml(t('btn.rerun'))}</span></button>` : ''}
            ${canCancel ? `<button type="button" class="btn btn-sm btn-danger" data-action="cancel-run" data-id="${escHtml(r.id)}">${escHtml(t('btn.cancel'))}</button>` : ''}
            <button type="button" class="icon-btn" data-action="close-drawer" aria-label="Close">${ICONS.close}</button>
          </div>
        </div>
        ${r.state_message ? `<div class="drawer-callout ${r.state_type === 'failed' || r.state_type === 'crashed' ? 'bad' : ''}">${escHtml(r.state_message)}</div>` : ''}
        ${r.state_data_ref ? `<div class="drawer-callout mono"><strong>data_ref:</strong> ${escHtml(r.state_data_ref)}</div>` : ''}
      </div>
      <div class="drawer-tabs">
        ${tabs.map((tb) => `<button type="button" class="drawer-tab ${state.drawer.tab === tb.id ? 'active' : ''}" data-action="drawer-tab" data-tab="${tb.id}">${escHtml(tb.label)}</button>`).join('')}
      </div>
      <div class="drawer-body">${bodyHtml}</div>`;
    });
  }

  /* ── Modals ─────────────────────────────────────────────────────────── */

  function openModal({ title, wide = false, bodyHtml, footerHtml, onMount }) {
    $('#modalBackdrop').hidden = false;
    const host = $('#modalHost');
    host.hidden = false;
    host.innerHTML = `
      <div class="modal-dialog ${wide ? 'wide' : ''}">
        <div class="modal-header">
          <h3 class="modal-title">${escHtml(title)}</h3>
          <button type="button" class="icon-btn" data-action="close-modal" aria-label="Close">${ICONS.close}</button>
        </div>
        <div class="modal-body">${bodyHtml}</div>
        ${footerHtml ? `<div class="modal-footer">${footerHtml}</div>` : ''}
      </div>`;
    if (typeof onMount === 'function') onMount(host);
  }

  function closeModal() {
    $('#modalBackdrop').hidden = true;
    const host = $('#modalHost');
    host.hidden = true;
    host.innerHTML = '';
  }

  async function openMetricsModal() {
    openModal({
      title: t('modal.metrics'),
      wide: true,
      bodyHtml: `<pre class="code-box" id="metricsPre" style="max-height:520px">Loading /metrics…</pre>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="copy-metrics">${escHtml(t('btn.copy'))}</button>
        <button type="button" class="btn btn-primary" data-action="close-modal">${escHtml(t('btn.close'))}</button>`,
    });
    try {
      const resp = await fetch('/metrics');
      const txt = await resp.text();
      const pre = $('#metricsPre');
      if (pre) pre.textContent = txt;
    } catch (err) {
      const pre = $('#metricsPre');
      if (pre) pre.textContent = `Error: ${err.message}`;
    }
  }

  function openCancelRunModal(runId) {
    openModal({
      title: t('modal.cancelTitle'),
      bodyHtml: `
        <div class="field">
          <label for="cancelReasonInput">Run ID</label>
          <div class="mono muted">${escHtml(runId)}</div>
        </div>
        <div class="field">
          <label for="cancelReasonInput">Reason</label>
          <input type="text" id="cancelReasonInput" class="input-control" value="cancelled via Web UI" />
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-danger" id="confirmCancelBtn">${escHtml(t('btn.cancel'))}</button>`,
      onMount: () => {
        $('#confirmCancelBtn').addEventListener('click', async () => {
          const reason = $('#cancelReasonInput').value.trim() || 'cancelled via Web UI';
          try {
            await apiFetch(`/api/v1/flow-runs/${encodeURIComponent(runId)}/cancel`, {
              method: 'POST',
              body: JSON.stringify({ reason }),
            });
            toast(t('cancelled'), 'ok');
            closeModal();
            await refreshAll(true);
            if (state.drawer.open && state.drawer.runId === runId) {
              await loadDrawerData(runId, true);
            }
          } catch (err) {
            toast(`Cancel failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function openAuthModal() {
    openModal({
      title: 'Authentication & Workspace',
      bodyHtml: `
        <div class="field">
          <label for="authApiKeyInput">Bearer Token / API Key</label>
          <input type="password" id="authApiKeyInput" class="input-control mono" value="${escHtml(state.apiKey)}" placeholder="Leave empty if auth is disabled" />
          <span class="field-hint">Stored in browser localStorage and sent via Authorization: Bearer and SSE ?api_key=.</span>
        </div>
        <div class="field">
          <label for="authWorkspaceInput">Workspace (optional)</label>
          <input type="text" id="authWorkspaceInput" class="input-control mono" value="${escHtml(state.workspace)}" placeholder="default" />
          <span class="field-hint">Sent via X-Rustflow-Workspace header for scoped API keys and auditing.</span>
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" id="clearAuthKeyBtn">Clear</button>
        <button type="button" class="btn btn-primary" id="saveAuthKeyBtn">Save &amp; Reconnect</button>`,
      onMount: () => {
        $('#clearAuthKeyBtn').addEventListener('click', async () => {
          state.apiKey = '';
          state.workspace = '';
          state.authPrompted = false;
          localStorage.removeItem('rf_api_key');
          localStorage.removeItem('rf_workspace');
          closeModal();
          connectSSE();
          await refreshAll(false);
        });
        $('#saveAuthKeyBtn').addEventListener('click', async () => {
          state.apiKey = $('#authApiKeyInput').value.trim();
          state.workspace = $('#authWorkspaceInput').value.trim();
          state.authPrompted = false;
          if (state.apiKey) localStorage.setItem('rf_api_key', state.apiKey);
          else localStorage.removeItem('rf_api_key');
          if (state.workspace) localStorage.setItem('rf_workspace', state.workspace);
          else localStorage.removeItem('rf_workspace');
          closeModal();
          connectSSE();
          await refreshAll(false);
        });
      },
    });
  }

  function openBlockModal(typeSlug = null, existingName = null) {
    const chosenSlug = typeSlug || state.blockTypes[0]?.slug || 'secret-credential';
    const existing = existingName ? state.blocks.find((b) => b.block_type_slug === chosenSlug && b.name === existingName) : null;
    const renderFieldsForType = (slug, seedData) => {
      const bt = state.blockTypes.find((x) => x.slug === slug);
      const props = bt?.schema?.properties || {};
      const required = new Set(Array.isArray(bt?.schema?.required) ? bt.schema.required : []);
      const secrets = new Set(Array.isArray(bt?.secret_fields) ? bt.secret_fields : []);
      const entries = Object.entries(props);
      if (!entries.length) {
        return `<div class="field full"><label>Data (JSON)</label><textarea id="blockRawJson" class="textarea-control mono" rows="6">${escHtml(JSON.stringify(seedData || {}, null, 2))}</textarea></div>`;
      }
      return entries
        .map(([k, spec]) => {
          const info = resolveSchemaProp(spec);
          const isSecret = secrets.has(k);
          const reqMark = required.has(k) ? '<span style="color:var(--bad)"> *</span>' : '';
          const val = seedData?.[k] !== undefined && seedData[k] !== '********' ? seedData[k] : (spec?.default ?? '');
          if (info.type === 'boolean') {
            return `<div class="field"><label class="checkbox-row"><input type="checkbox" data-block-field="${escHtml(k)}" data-block-type="boolean" ${val ? 'checked' : ''} /><span>${escHtml(k)}${reqMark}</span></label></div>`;
          }
          if (info.type === 'integer' || info.type === 'number') {
            return `<div class="field"><label>${escHtml(k)}${reqMark}</label><input type="number" step="${info.type === 'integer' ? '1' : 'any'}" class="input-control mono" data-block-field="${escHtml(k)}" data-block-type="${escHtml(info.type)}" value="${escHtml(val)}" /></div>`;
          }
          return `<div class="field"><label>${escHtml(k)}${reqMark}${isSecret ? ' <span class="badge badge-warn">secret</span>' : ''}</label><input type="${isSecret ? 'password' : 'text'}" class="input-control mono" data-block-field="${escHtml(k)}" data-block-type="string" value="${escHtml(val)}" placeholder="${isSecret ? 'Enter secret value' : ''}" /></div>`;
        })
        .join('');
    };

    const seed = existing ? (state.revealedBlocks[`${chosenSlug}/${existingName}`] || existing.data) : {};
    openModal({
      title: existing ? `Edit Block: ${chosenSlug}/${existingName}` : 'New Block',
      wide: true,
      bodyHtml: `
        <div class="form-grid">
          <div class="field">
            <label for="blockTypeSelect">Block Type</label>
            <select id="blockTypeSelect" class="select-control" ${existing ? 'disabled' : ''}>
              ${state.blockTypes.map((bt) => `<option value="${escHtml(bt.slug)}" ${bt.slug === chosenSlug ? 'selected' : ''}>${escHtml(bt.display_name)} (${escHtml(bt.slug)})</option>`).join('')}
            </select>
          </div>
          <div class="field">
            <label for="blockNameInput">Block Name</label>
            <input type="text" id="blockNameInput" class="input-control mono" value="${escHtml(existing?.name || '')}" placeholder="prod-postgres" ${existing ? 'readonly' : ''} />
          </div>
          <div class="field full">
            <label for="blockDescInput">Description</label>
            <input type="text" id="blockDescInput" class="input-control" value="${escHtml(existing?.description || '')}" />
          </div>
        </div>
        <div id="blockFieldsWrap" class="form-grid">${renderFieldsForType(chosenSlug, seed)}</div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="saveBlockBtn">${escHtml(t('btn.save'))}</button>`,
      onMount: () => {
        if (!existing) {
          $('#blockTypeSelect').addEventListener('change', (ev) => {
            $('#blockFieldsWrap').innerHTML = renderFieldsForType(ev.target.value, {});
          });
        }
        $('#saveBlockBtn').addEventListener('click', async () => {
          const slug = $('#blockTypeSelect').value;
          const name = $('#blockNameInput').value.trim();
          if (!name) {
            toast('Block name must not be empty', 'warn');
            return;
          }
          let data = {};
          const rawEl = $('#blockRawJson');
          if (rawEl) {
            try { data = JSON.parse(rawEl.value || '{}'); } catch { toast(t('invalidJson'), 'bad'); return; }
          } else {
            document.querySelectorAll('[data-block-field]').forEach((el) => {
              const k = el.dataset.blockField;
              const tp = el.dataset.blockType;
              if (tp === 'boolean') data[k] = el.checked;
              else if (tp === 'integer' || tp === 'number') {
                if (el.value !== '') data[k] = Number(el.value);
              } else if (el.value !== '') {
                data[k] = el.value;
              }
            });
          }
          try {
            await apiFetch('/api/v1/blocks', {
              method: 'POST',
              body: JSON.stringify({
                block_type_slug: slug,
                name,
                data,
                description: $('#blockDescInput').value.trim() || null,
              }),
            });
            delete state.revealedBlocks[`${slug}/${name}`];
            toast(t('saved'), 'ok');
            closeModal();
            await refreshAll(true);
          } catch (err) {
            toast(`Save failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function openWorkspaceModal() {
    openModal({
      title: 'New Workspace',
      bodyHtml: `
        <div class="field">
          <label for="wsNameInput">Name</label>
          <input type="text" id="wsNameInput" class="input-control mono" placeholder="analytics" />
        </div>
        <div class="field">
          <label for="wsDescInput">Description</label>
          <input type="text" id="wsDescInput" class="input-control" placeholder="Analytics team workflows" />
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="saveWsBtn">${escHtml(t('btn.save'))}</button>`,
      onMount: () => {
        $('#saveWsBtn').addEventListener('click', async () => {
          const name = $('#wsNameInput').value.trim();
          if (!name) { toast('Workspace name is required', 'warn'); return; }
          try {
            await apiFetch('/api/v1/workspaces', {
              method: 'POST',
              body: JSON.stringify({ name, description: $('#wsDescInput').value.trim() || null }),
            });
            toast(t('saved'), 'ok');
            closeModal();
            await loadAccessData();
          } catch (err) {
            toast(`Save failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function openApiKeyModal() {
    openModal({
      title: 'Create Scoped API Key',
      bodyHtml: `
        <div class="form-grid">
          <div class="field full">
            <label for="keyNameInput">Key Name</label>
            <input type="text" id="keyNameInput" class="input-control" placeholder="ci-deployer" />
          </div>
          <div class="field">
            <label for="keyRoleSelect">Role</label>
            <select id="keyRoleSelect" class="select-control">
              <option value="viewer">viewer (read-only)</option>
              <option value="operator" selected>operator (read + writes)</option>
              <option value="admin">admin (full access)</option>
            </select>
          </div>
          <div class="field">
            <label for="keyWorkspaceInput">Workspace</label>
            <input type="text" id="keyWorkspaceInput" class="input-control mono" value="default" placeholder="* or workspace name" />
          </div>
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="createKeyBtn">Create Key</button>`,
      onMount: () => {
        $('#createKeyBtn').addEventListener('click', async () => {
          const name = $('#keyNameInput').value.trim();
          if (!name) { toast('Key name is required', 'warn'); return; }
          try {
            const res = await apiFetch('/api/v1/auth/keys', {
              method: 'POST',
              body: JSON.stringify({
                name,
                role: $('#keyRoleSelect').value,
                workspace: $('#keyWorkspaceInput').value.trim() || 'default',
              }),
            });
            await loadAccessData();
            openModal({
              title: 'API Key Created (Shown Once)',
              bodyHtml: `
                <div class="field">
                  <label>Copy this key now — it will never be shown again:</label>
                  <div class="key-once-box mono">${escHtml(res.api_key)}</div>
                </div>
                <div class="muted" style="font-size:12px">Role: <strong>${escHtml(res.record?.role)}</strong> · Workspace: <strong>${escHtml(res.record?.workspace)}</strong></div>`,
              footerHtml: `
                <button type="button" class="btn btn-ghost" data-action="copy" data-copy="${escHtml(res.api_key)}">${escHtml(t('btn.copy'))}</button>
                <button type="button" class="btn btn-primary" data-action="close-modal">Done</button>`,
            });
          } catch (err) {
            toast(`Create key failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function openVariableModal(key = null) {
    const existing = key ? state.variables.find((v) => v.key === key) : null;
    const rawVal = existing
      ? existing.is_secret
        ? state.revealedVars[existing.key] !== undefined
          ? JSON.stringify(state.revealedVars[existing.key], null, 2)
          : ''
        : typeof existing.value === 'string'
          ? existing.value
          : JSON.stringify(existing.value, null, 2)
      : '';
    openModal({
      title: existing ? `Edit Variable: ${existing.key}` : 'New Variable / Secret',
      bodyHtml: `
        <div class="field">
          <label for="varKeyInput">Key</label>
          <input type="text" id="varKeyInput" class="input-control mono" value="${escHtml(existing?.key || '')}" placeholder="warehouse_dsn" ${existing ? 'readonly' : ''} />
        </div>
        <div class="field">
          <label for="varValInput">Value (JSON or plain string)</label>
          <textarea id="varValInput" class="textarea-control mono" rows="4" placeholder="${existing?.is_secret ? 'Enter new secret value to overwrite' : 'value or {\"k\":\"v\"}'}">${escHtml(rawVal)}</textarea>
        </div>
        <div class="field">
          <label for="varDescInput">Description</label>
          <input type="text" id="varDescInput" class="input-control" value="${escHtml(existing?.description || '')}" />
        </div>
        <label class="checkbox-row">
          <input type="checkbox" id="varSecretCheck" ${existing?.is_secret ? 'checked' : ''} />
          <span>Mark as secret (masked in lists; encrypted at rest when server.secret_key is set)</span>
        </label>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="saveVarBtn">${escHtml(t('btn.save'))}</button>`,
      onMount: () => {
        $('#saveVarBtn').addEventListener('click', async () => {
          const k = $('#varKeyInput').value.trim();
          if (!k) {
            toast('Key must not be empty', 'warn');
            return;
          }
          const raw = $('#varValInput').value;
          let parsed = raw;
          try {
            parsed = JSON.parse(raw);
          } catch {
            parsed = raw;
          }
          try {
            await apiFetch('/api/v1/variables', {
              method: 'POST',
              body: JSON.stringify({
                key: k,
                value: parsed,
                is_secret: $('#varSecretCheck').checked,
                description: $('#varDescInput').value.trim() || null,
              }),
            });
            delete state.revealedVars[k];
            toast(t('saved'), 'ok');
            closeModal();
            await refreshAll(true);
          } catch (err) {
            toast(`Save failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function openBackfillModal(depId) {
    const dep = state.deployments.find((d) => d.id === depId);
    if (!dep) return;
    const now = new Date();
    const start = new Date(now.getTime() - 24 * 3600 * 1000).toISOString().slice(0, 19) + 'Z';
    const end = now.toISOString().slice(0, 19) + 'Z';
    openModal({
      title: `Backfill Deployment: ${dep.name}`,
      bodyHtml: `
        <div class="form-grid">
          <div class="field">
            <label for="bfStart">Start Time (UTC RFC3339)</label>
            <input type="text" id="bfStart" class="input-control mono" value="${escHtml(start)}" />
          </div>
          <div class="field">
            <label for="bfEnd">End Time (UTC RFC3339)</label>
            <input type="text" id="bfEnd" class="input-control mono" value="${escHtml(end)}" />
          </div>
          <div class="field">
            <label for="bfMax">Max Runs</label>
            <input type="number" id="bfMax" class="input-control mono" min="1" max="500" value="24" />
          </div>
        </div>
        <div class="field">
          <label for="bfParams">Parameter Overrides (JSON)</label>
          <textarea id="bfParams" class="textarea-control mono" rows="4">${escHtml(JSON.stringify(dep.parameters ?? {}, null, 2))}</textarea>
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="submitBfBtn">${escHtml(t('btn.backfill'))}</button>`,
      onMount: () => {
        $('#submitBfBtn').addEventListener('click', async () => {
          let params;
          try {
            params = JSON.parse($('#bfParams').value || '{}');
          } catch {
            toast(t('invalidJson'), 'bad');
            return;
          }
          const validationErrs = validateSchemaParamsClient(dep.parameter_schema, params);
          if (validationErrs.length > 0) {
            toast(`Validation failed: ${validationErrs[0]}`, 'bad');
            return;
          }
          try {
            const res = await apiFetch(`/api/v1/deployments/${encodeURIComponent(dep.id)}/backfill`, {
              method: 'POST',
              body: JSON.stringify({
                start_time: $('#bfStart').value.trim(),
                end_time: $('#bfEnd').value.trim(),
                max_runs: Number($('#bfMax').value || 24),
                parameters: params,
              }),
            });
            toast(`Scheduled ${res.count || 0} backfill runs`, 'ok');
            closeModal();
            await refreshAll(true);
          } catch (err) {
            toast(`Backfill failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function resolveSchemaProp(rawSpec) {
    if (!rawSpec || typeof rawSpec !== 'object') return { type: 'string', nullable: false, enumVals: null };
    let nullable = false;
    let spec = rawSpec;
    if (Array.isArray(rawSpec.anyOf)) {
      nullable = rawSpec.anyOf.some((v) => v && v.type === 'null');
      const nonNull = rawSpec.anyOf.find((v) => v && v.type !== 'null');
      if (nonNull) spec = nonNull;
    }
    const enumVals = Array.isArray(spec.enum) ? spec.enum : null;
    const type = Array.isArray(spec.type) ? (spec.type.find((x) => x !== 'null') || 'string') : (spec.type || 'string');
    if (Array.isArray(spec.type) && spec.type.includes('null')) nullable = true;
    return {
      type,
      nullable,
      enumVals,
      minimum: spec.minimum,
      maximum: spec.maximum,
      minLength: spec.minLength,
      maxLength: spec.maxLength,
    };
  }

  function validateSchemaParamsClient(schema, params) {
    if (!schema || typeof schema !== 'object' || !schema.properties) return [];
    const errs = [];
    const required = Array.isArray(schema.required) ? schema.required : [];
    for (const k of required) {
      if (!(k in params) || params[k] === undefined || params[k] === '') {
        errs.push(`missing required field: ${k}`);
      }
    }
    for (const [k, rawSpec] of Object.entries(schema.properties)) {
      if (!(k in params) || params[k] === undefined) continue;
      const val = params[k];
      const info = resolveSchemaProp(rawSpec);
      if (val === null) {
        if (!info.nullable) errs.push(`${k}: cannot be null`);
        continue;
      }
      if (info.enumVals && !info.enumVals.some((candidate) => candidate === val)) {
        errs.push(`${k}: must be one of [${info.enumVals.join(', ')}]`);
      }
      if (info.type === 'integer' && (typeof val !== 'number' || !Number.isInteger(val))) {
        errs.push(`${k}: must be an integer`);
      }
      if ((info.type === 'integer' || info.type === 'number') && typeof val === 'number') {
        if (info.minimum !== undefined && val < info.minimum) errs.push(`${k}: must be >= ${info.minimum}`);
        if (info.maximum !== undefined && val > info.maximum) errs.push(`${k}: must be <= ${info.maximum}`);
      }
      if (info.type === 'string' && typeof val === 'string') {
        if (info.minLength !== undefined && val.length < info.minLength) errs.push(`${k}: length must be >= ${info.minLength}`);
        if (info.maxLength !== undefined && val.length > info.maxLength) errs.push(`${k}: length must be <= ${info.maxLength}`);
      }
    }
    return errs;
  }

  function openTriggerModal(depId) {
    const dep = state.deployments.find((d) => d.id === depId);
    if (!dep) return;
    const schemaProps = dep.parameter_schema && typeof dep.parameter_schema === 'object' ? dep.parameter_schema.properties || null : null;
    const requiredSet = new Set(Array.isArray(dep.parameter_schema?.required) ? dep.parameter_schema.required : []);
    const hasSchema = schemaProps && Object.keys(schemaProps).length > 0;
    const schemaFormHtml = hasSchema
      ? `<div id="schemaFormWrap" class="form-grid">
          ${Object.entries(schemaProps)
            .map(([k, rawSpec]) => {
              const defVal = dep.parameters?.[k] !== undefined ? dep.parameters[k] : rawSpec?.default;
              const info = resolveSchemaProp(rawSpec);
              const reqMark = requiredSet.has(k) ? '<span style="color:var(--bad)"> *</span>' : '';
              if (info.enumVals) {
                return `<div class="field"><label>${escHtml(k)}${reqMark}</label><select class="select-control" data-schema-key="${escHtml(k)}" data-schema-type="enum">${info.nullable ? `<option value="" ${defVal == null ? 'selected' : ''}>(null)</option>` : ''}${info.enumVals.map((v) => `<option value="${escHtml(JSON.stringify(v))}" ${defVal === v ? 'selected' : ''}>${escHtml(String(v))}</option>`).join('')}</select></div>`;
              }
              if (info.type === 'boolean') {
                return `<div class="field"><label class="checkbox-row"><input type="checkbox" data-schema-key="${escHtml(k)}" data-schema-type="boolean" ${defVal ? 'checked' : ''} /><span>${escHtml(k)}${reqMark}</span></label></div>`;
              }
              if (info.type === 'integer' || info.type === 'number') {
                const minAttr = info.minimum !== undefined ? `min="${escHtml(info.minimum)}"` : '';
                const maxAttr = info.maximum !== undefined ? `max="${escHtml(info.maximum)}"` : '';
                return `<div class="field"><label>${escHtml(k)}${reqMark} <span class="muted">(${escHtml(info.type)}${info.nullable ? '?' : ''})</span></label><input type="number" step="${info.type === 'integer' ? '1' : 'any'}" ${minAttr} ${maxAttr} class="input-control mono" data-schema-key="${escHtml(k)}" data-schema-type="${escHtml(info.type)}" data-nullable="${info.nullable ? '1' : '0'}" value="${escHtml(defVal ?? '')}" /></div>`;
              }
              if (info.type === 'object' || info.type === 'array') {
                return `<div class="field full"><label>${escHtml(k)}${reqMark} <span class="muted">(JSON ${escHtml(info.type)})</span></label><textarea class="textarea-control mono" rows="2" data-schema-key="${escHtml(k)}" data-schema-type="json">${escHtml(JSON.stringify(defVal ?? (info.type === 'array' ? [] : {})))}</textarea></div>`;
              }
              return `<div class="field"><label>${escHtml(k)}${reqMark}${info.nullable ? ' <span class="muted">(optional)</span>' : ''}</label><input type="text" class="input-control" data-schema-key="${escHtml(k)}" data-schema-type="string" data-nullable="${info.nullable ? '1' : '0'}" value="${escHtml(defVal ?? '')}" /></div>`;
            })
            .join('')}
        </div>`
      : '';
    openModal({
      title: `${t('modal.triggerTitle')}: ${dep.name}`,
      bodyHtml: `
        <div class="field">
          <label for="trigName">Run Name (optional)</label>
          <input type="text" id="trigName" class="input-control" value="${escHtml(`${dep.name}-manual`)}" />
        </div>
        ${schemaFormHtml}
        <div class="field">
          <label for="trigParams">${hasSchema ? 'Raw Parameters Override (JSON, optional)' : 'Parameters (JSON)'}</label>
          <textarea id="trigParams" class="textarea-control mono" rows="${hasSchema ? '4' : '7'}">${escHtml(JSON.stringify(dep.parameters ?? {}, null, 2))}</textarea>
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="submitTriggerBtn">${ICONS.play}<span>${escHtml(t('btn.run'))}</span></button>`,
      onMount: () => {
        if (hasSchema) {
          const syncJson = () => {
            const out = {};
            document.querySelectorAll('[data-schema-key]').forEach((el) => {
              const k = el.dataset.schemaKey;
              const tp = el.dataset.schemaType;
              const isNull = el.dataset.nullable === '1';
              if (tp === 'boolean') out[k] = el.checked;
              else if (tp === 'enum') out[k] = el.value === '' ? null : JSON.parse(el.value);
              else if (tp === 'integer') out[k] = el.value === '' ? (isNull ? null : undefined) : Number(el.value);
              else if (tp === 'number') out[k] = el.value === '' ? (isNull ? null : undefined) : Number(el.value);
              else if (tp === 'json') {
                try { out[k] = JSON.parse(el.value); } catch { out[k] = el.value; }
              } else out[k] = el.value === '' && isNull ? null : el.value;
              if (out[k] === undefined) delete out[k];
            });
            $('#trigParams').value = JSON.stringify(out, null, 2);
          };
          document.querySelectorAll('[data-schema-key]').forEach((el) => {
            el.addEventListener('input', syncJson);
            el.addEventListener('change', syncJson);
          });
        }
        $('#submitTriggerBtn').addEventListener('click', async () => {
          let params;
          try {
            params = JSON.parse($('#trigParams').value || '{}');
          } catch {
            toast(t('invalidJson'), 'bad');
            return;
          }
          const validationErrs = validateSchemaParamsClient(dep.parameter_schema, params);
          if (validationErrs.length > 0) {
            toast(`Validation failed: ${validationErrs[0]}`, 'bad');
            return;
          }
          try {
            const res = await apiFetch(`/api/v1/deployments/${encodeURIComponent(dep.id)}/run`, {
              method: 'POST',
              body: JSON.stringify({
                name: $('#trigName').value.trim() || undefined,
                parameters: params,
              }),
            });
            toast(`${t('triggered')}: ${shortId(res.flow_run?.id)}`, 'ok');
            closeModal();
            await refreshAll(true);
            if (res.flow_run?.id) openRunDrawer(res.flow_run.id);
          } catch (err) {
            toast(`Trigger failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function scheduleRowHtml(sched = null) {
    const kind = sched?.kind || 'cron';
    const val = kind === 'cron' ? (sched?.expression || '') : kind === 'interval' ? String(sched?.seconds || '') : (sched?.rrule || '');
    const tz = sched?.timezone || 'UTC';
    return `
      <div class="sched-row" style="display:grid;grid-template-columns:130px 1fr 110px auto;gap:8px;align-items:center;margin-bottom:6px">
        <select class="select-control" data-sched-kind>
          <option value="cron" ${kind === 'cron' ? 'selected' : ''}>Cron</option>
          <option value="interval" ${kind === 'interval' ? 'selected' : ''}>Interval (s)</option>
          <option value="rrule" ${kind === 'rrule' ? 'selected' : ''}>RRule</option>
        </select>
        <input type="text" class="input-control mono" data-sched-val value="${escHtml(val)}" placeholder="0 2 * * * or 3600" />
        <input type="text" class="input-control mono" data-sched-tz value="${escHtml(tz)}" placeholder="UTC" />
        <button type="button" class="btn btn-sm btn-danger" data-remove-sched>×</button>
      </div>`;
  }

  function openDeploymentModal(depId = null) {
    const dep = depId ? state.deployments.find((d) => d.id === depId) : null;
    const initialPoolId = dep?.work_pool_id || '';
    const initScheds = effectiveSchedules(dep);

    const queueOptionsHtml = (poolId, selectedQueueId) => {
      const qs = poolId ? (state.queuesByPool[poolId] || []) : [];
      return `<option value="">(Default P1000)</option>${qs.map((q) => `<option value="${escHtml(q.id)}" ${selectedQueueId === q.id ? 'selected' : ''}>${escHtml(q.name)} (P${escHtml(q.priority)})</option>`).join('')}`;
    };

    openModal({
      title: t('modal.depTitle'),
      wide: true,
      bodyHtml: `
        <div class="form-grid">
          <div class="field">
            <label for="depName">Name</label>
            <input type="text" id="depName" class="input-control" value="${escHtml(dep?.name || '')}" placeholder="nightly-etl" />
          </div>
          <div class="field">
            <label for="depFlow">Flow</label>
            <select id="depFlow" class="select-control">
              ${state.flows.map((f) => `<option value="${escHtml(f.id)}" ${dep?.flow_id === f.id ? 'selected' : ''}>${escHtml(f.namespace)}/${escHtml(f.name)}</option>`).join('')}
            </select>
          </div>
          <div class="field">
            <label for="depPool">Work Pool</label>
            <select id="depPool" class="select-control">
              <option value="">(None)</option>
              ${state.pools.map((p) => `<option value="${escHtml(p.id)}" ${initialPoolId === p.id ? 'selected' : ''}>${escHtml(p.name)} (${escHtml(p.pool_type)})</option>`).join('')}
            </select>
          </div>
          <div class="field">
            <label for="depQueue">Work Queue</label>
            <select id="depQueue" class="select-control">${queueOptionsHtml(initialPoolId, dep?.work_queue_id || '')}</select>
          </div>
          <div class="field">
            <label for="depCap">Concurrency Limit (optional)</label>
            <input type="number" id="depCap" class="input-control mono" min="1" value="${escHtml(dep?.concurrency_limit ?? '')}" placeholder="unlimited" />
          </div>
          <div class="field">
            <label for="depCollision">Collision Strategy</label>
            <select id="depCollision" class="select-control">
              <option value="enqueue" ${(dep?.collision_strategy || 'enqueue') === 'enqueue' ? 'selected' : ''}>enqueue (wait)</option>
              <option value="cancel_new" ${dep?.collision_strategy === 'cancel_new' ? 'selected' : ''}>cancel_new (skip new)</option>
              <option value="cancel_old" ${dep?.collision_strategy === 'cancel_old' ? 'selected' : ''}>cancel_old (supersede)</option>
            </select>
          </div>
          <div class="field">
            <label for="depEntrypoint">Entrypoint (optional)</label>
            <input type="text" id="depEntrypoint" class="input-control mono" value="${escHtml(dep?.entrypoint || '')}" placeholder="flows/etl.py:daily_etl" />
          </div>
          <div class="field">
            <label for="depWorkingDir">Working Dir (optional)</label>
            <input type="text" id="depWorkingDir" class="input-control mono" value="${escHtml(dep?.working_dir || '')}" placeholder="/opt/flows" />
          </div>
          <div class="field full">
            <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:4px">
              <label style="margin:0">Schedules (multiple allowed, merged &amp; deduplicated)</label>
              <button type="button" class="btn btn-sm btn-ghost" id="addSchedRowBtn">+ Add Schedule</button>
            </div>
            <div id="schedRowsWrap">${initScheds.map((s) => scheduleRowHtml(s)).join('')}</div>
          </div>
          <div class="field full">
            <label for="depParams">Default Parameters (JSON)</label>
            <textarea id="depParams" class="textarea-control mono" rows="4">${escHtml(JSON.stringify(dep?.parameters ?? {}, null, 2))}</textarea>
          </div>
          <div class="field full">
            <label for="depPullSteps">Pull Steps (JSON array, optional: git_clone / s3_pull / http_archive / set_working_directory)</label>
            <textarea id="depPullSteps" class="textarea-control mono" rows="3">${escHtml(JSON.stringify(dep?.pull_steps ?? [], null, 2))}</textarea>
          </div>
          <div class="field full">
            <label class="checkbox-row">
              <input type="checkbox" id="depPaused" ${dep?.paused ? 'checked' : ''} />
              <span>Paused</span>
            </label>
          </div>
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="saveDepBtn">${escHtml(t('btn.save'))}</button>`,
      onMount: () => {
        const bindRemove = (container) => {
          container.querySelectorAll('[data-remove-sched]').forEach((btn) => {
            btn.onclick = () => btn.closest('.sched-row')?.remove();
          });
        };
        bindRemove($('#schedRowsWrap'));
        $('#addSchedRowBtn').addEventListener('click', () => {
          $('#schedRowsWrap').insertAdjacentHTML('beforeend', scheduleRowHtml());
          bindRemove($('#schedRowsWrap'));
        });
        $('#depPool').addEventListener('change', (ev) => {
          $('#depQueue').innerHTML = queueOptionsHtml(ev.target.value, '');
        });
        $('#saveDepBtn').addEventListener('click', async () => {
          let parameters, pull_steps;
          try {
            parameters = JSON.parse($('#depParams').value || '{}');
            pull_steps = JSON.parse($('#depPullSteps').value || '[]');
            if (!Array.isArray(pull_steps)) throw new Error('pull_steps must be an array');
          } catch {
            toast(t('invalidJson'), 'bad');
            return;
          }
          const schedules = [];
          document.querySelectorAll('#schedRowsWrap .sched-row').forEach((row) => {
            const kind = row.querySelector('[data-sched-kind]').value;
            const val = row.querySelector('[data-sched-val]').value.trim();
            const tz = row.querySelector('[data-sched-tz]').value.trim() || 'UTC';
            if (!val) return;
            if (kind === 'cron') schedules.push({ kind: 'cron', expression: val, timezone: tz });
            else if (kind === 'interval') schedules.push({ kind: 'interval', seconds: Number(val), anchor_time: null });
            else if (kind === 'rrule') schedules.push({ kind: 'rrule', rrule: val, timezone: tz });
          });
          const capRaw = $('#depCap').value.trim();
          const concurrency_limit = capRaw === '' ? null : Number(capRaw);

          try {
            await apiFetch('/api/v1/deployments', {
              method: 'POST',
              body: JSON.stringify({
                flow_id: $('#depFlow').value,
                work_pool_id: $('#depPool').value || null,
                work_queue_id: $('#depQueue').value || null,
                name: $('#depName').value.trim(),
                schedule: schedules[0] || null,
                schedules,
                parameters,
                parameter_schema: dep?.parameter_schema ?? {},
                concurrency_limit,
                collision_strategy: $('#depCollision').value,
                entrypoint: $('#depEntrypoint').value.trim() || null,
                working_dir: $('#depWorkingDir').value.trim() || null,
                pull_steps,
                paused: $('#depPaused').checked,
              }),
            });
            toast(t('saved'), 'ok');
            closeModal();
            await refreshAll(true);
          } catch (err) {
            toast(`Save failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function openQueueModal(poolId) {
    const pool = state.pools.find((p) => p.id === poolId);
    if (!pool) return;
    openModal({
      title: `New Work Queue — ${pool.name}`,
      bodyHtml: `
        <div class="form-grid">
          <div class="field">
            <label for="qName">Queue Name</label>
            <input type="text" id="qName" class="input-control mono" placeholder="critical" />
          </div>
          <div class="field">
            <label for="qPriority">Priority (1 = highest)</label>
            <input type="number" id="qPriority" class="input-control mono" min="1" value="1" />
          </div>
          <div class="field">
            <label for="qCap">Concurrency Limit (optional)</label>
            <input type="number" id="qCap" class="input-control mono" min="0" placeholder="unlimited" />
          </div>
          <div class="field">
            <label for="qDesc">Description</label>
            <input type="text" id="qDesc" class="input-control" placeholder="Low-latency priority queue" />
          </div>
          <div class="field full">
            <label class="checkbox-row">
              <input type="checkbox" id="qPaused" />
              <span>Paused</span>
            </label>
          </div>
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="saveQueueBtn">${escHtml(t('btn.save'))}</button>`,
      onMount: () => {
        $('#saveQueueBtn').addEventListener('click', async () => {
          const capRaw = $('#qCap').value.trim();
          try {
            await apiFetch(`/api/v1/work-pools/${encodeURIComponent(pool.id)}/queues`, {
              method: 'POST',
              body: JSON.stringify({
                name: $('#qName').value.trim(),
                priority: Number($('#qPriority').value || 1),
                concurrency_limit: capRaw === '' ? null : Number(capRaw),
                paused: $('#qPaused').checked,
                description: $('#qDesc').value.trim() || null,
              }),
            });
            toast('Queue saved', 'ok');
            closeModal();
            await refreshAll(true);
          } catch (err) {
            toast(`Save failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function openPoolModal(poolId = null) {
    const pool = poolId ? state.pools.find((p) => p.id === poolId) : null;
    const pType = pool?.pool_type || 'process';
    const tmpl = pool ? pool.base_job_template : POOL_TEMPLATE_PRESETS[pType];
    openModal({
      title: t('modal.poolTitle'),
      bodyHtml: `
        <div class="form-grid">
          <div class="field">
            <label for="poolName">Name</label>
            <input type="text" id="poolName" class="input-control" value="${escHtml(pool?.name || '')}" placeholder="docker-batch" />
          </div>
          <div class="field">
            <label for="poolType">Type</label>
            <select id="poolType" class="select-control">
              ${['process', 'docker', 'kubernetes'].map((k) => `<option value="${k}" ${pType === k ? 'selected' : ''}>${k}</option>`).join('')}
            </select>
          </div>
          <div class="field full">
            <label for="poolTemplate">Base Job Template (JSON)</label>
            <textarea id="poolTemplate" class="textarea-control mono" rows="8">${escHtml(JSON.stringify(tmpl || {}, null, 2))}</textarea>
          </div>
          <div class="field full">
            <label class="checkbox-row">
              <input type="checkbox" id="poolPaused" ${pool?.paused ? 'checked' : ''} />
              <span>Paused</span>
            </label>
          </div>
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="savePoolBtn">${escHtml(t('btn.save'))}</button>`,
      onMount: () => {
        if (!pool) {
          $('#poolType').addEventListener('change', (e) => {
            const preset = POOL_TEMPLATE_PRESETS[e.target.value] || {};
            $('#poolTemplate').value = JSON.stringify(preset, null, 2);
          });
        }
        $('#savePoolBtn').addEventListener('click', async () => {
          let base_job_template;
          try {
            base_job_template = JSON.parse($('#poolTemplate').value || '{}');
          } catch {
            toast(t('invalidJson'), 'bad');
            return;
          }
          try {
            await apiFetch('/api/v1/work-pools', {
              method: 'POST',
              body: JSON.stringify({
                name: $('#poolName').value.trim(),
                pool_type: $('#poolType').value,
                base_job_template,
                paused: $('#poolPaused').checked,
              }),
            });
            toast(t('saved'), 'ok');
            closeModal();
            await refreshAll(true);
          } catch (err) {
            toast(`Save failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function openLimitModal(tag = null) {
    const lim = tag ? state.limits.find((x) => x.tag === tag) : null;
    openModal({
      title: t('modal.limitTitle'),
      bodyHtml: `
        <div class="form-grid">
          <div class="field full">
            <label for="limTag">Tag</label>
            <input type="text" id="limTag" class="input-control mono" value="${escHtml(lim?.tag || '')}" placeholder="gpu-pool" />
          </div>
          <div class="field">
            <label for="limMax">Max Slots</label>
            <input type="number" id="limMax" class="input-control mono" min="0" value="${escHtml(lim?.max_slots ?? 4)}" />
          </div>
          <div class="field">
            <label for="limDecay">Slot Decay / Second</label>
            <input type="number" id="limDecay" class="input-control mono" step="0.1" min="0" value="${escHtml(lim?.slot_decay_per_second ?? 0)}" />
          </div>
          <div class="field full">
            <label class="checkbox-row">
              <input type="checkbox" id="limActive" ${lim ? (lim.active ? 'checked' : '') : 'checked'} />
              <span>Active</span>
            </label>
          </div>
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="saveLimBtn">${escHtml(t('btn.save'))}</button>`,
      onMount: () => {
        $('#saveLimBtn').addEventListener('click', async () => {
          try {
            await apiFetch('/api/v1/concurrency-limits', {
              method: 'POST',
              body: JSON.stringify({
                tag: $('#limTag').value.trim(),
                max_slots: Number($('#limMax').value),
                slot_decay_per_second: Number($('#limDecay').value || 0),
                active: $('#limActive').checked,
              }),
            });
            toast(t('saved'), 'ok');
            closeModal();
            await refreshAll(true);
          } catch (err) {
            toast(`Save failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function openAutomationModal(autoId = null) {
    const existing = autoId ? state.automations.find((x) => x.id === autoId) : null;
    const initial = existing
      ? {
          name: existing.name,
          enabled: existing.enabled,
          trigger: existing.trigger_spec,
          actions: existing.actions_spec,
        }
      : AUTOMATION_PRESETS.reactive_webhook;

    openModal({
      title: t('modal.autoTitle'),
      wide: true,
      bodyHtml: `
        <div class="chip-group">
          <span class="muted" style="font-size:11.5px">Presets:</span>
          <button type="button" class="filter-chip" data-preset="reactive_webhook">Reactive Webhook</button>
          <button type="button" class="filter-chip" data-preset="proactive_sla">Proactive SLA</button>
          <button type="button" class="filter-chip" data-preset="reactive_failure">Failure Alert</button>
        </div>
        <div class="form-grid">
          <div class="field">
            <label for="autoName">Name</label>
            <input type="text" id="autoName" class="input-control mono" value="${escHtml(initial.name)}" />
          </div>
          <div class="field" style="justify-content:flex-end">
            <label class="checkbox-row">
              <input type="checkbox" id="autoEnabled" ${initial.enabled ? 'checked' : ''} />
              <span>Enabled</span>
            </label>
          </div>
          <div class="field full">
            <label for="autoTrigger">Trigger (JSON)</label>
            <textarea id="autoTrigger" class="textarea-control mono" rows="6">${escHtml(JSON.stringify(initial.trigger, null, 2))}</textarea>
          </div>
          <div class="field full">
            <label for="autoActions">Actions (JSON array)</label>
            <textarea id="autoActions" class="textarea-control mono" rows="6">${escHtml(JSON.stringify(initial.actions, null, 2))}</textarea>
          </div>
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="saveAutoBtn">${escHtml(t('btn.save'))}</button>`,
      onMount: (host) => {
        host.querySelectorAll('[data-preset]').forEach((btn) => {
          btn.addEventListener('click', () => {
            const p = AUTOMATION_PRESETS[btn.dataset.preset];
            if (!p) return;
            $('#autoName').value = p.name;
            $('#autoEnabled').checked = p.enabled;
            $('#autoTrigger').value = JSON.stringify(p.trigger, null, 2);
            $('#autoActions').value = JSON.stringify(p.actions, null, 2);
          });
        });
        $('#saveAutoBtn').addEventListener('click', async () => {
          let trigger, actions;
          try {
            trigger = JSON.parse($('#autoTrigger').value);
            actions = JSON.parse($('#autoActions').value);
          } catch {
            toast(t('invalidJson'), 'bad');
            return;
          }
          try {
            await apiFetch('/api/v1/automations', {
              method: 'POST',
              body: JSON.stringify({
                name: $('#autoName').value.trim(),
                enabled: $('#autoEnabled').checked,
                trigger,
                actions,
              }),
            });
            toast(t('saved'), 'ok');
            closeModal();
            await refreshAll(true);
          } catch (err) {
            toast(`Save failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  function openWebhookModal() {
    openModal({
      title: t('modal.webhookTitle'),
      bodyHtml: `
        <div class="field">
          <label for="whSlug">Webhook Slug</label>
          <input type="text" id="whSlug" class="input-control mono" value="demo" />
          <span class="field-hint mono" id="whPreview">POST /webhooks/demo</span>
        </div>
        <div class="field">
          <label for="whBody">JSON Payload</label>
          <textarea id="whBody" class="textarea-control mono" rows="6">{
  "source": "workbench",
  "batch": 1
}</textarea>
        </div>
        <div id="whRespWrap" hidden>
          <label style="font-size:11.5px;font-weight:600;color:var(--text-secondary)">Response</label>
          <pre class="code-box" id="whRespPre" style="max-height:180px;margin-top:4px"></pre>
        </div>`,
      footerHtml: `
        <button type="button" class="btn btn-ghost" data-action="close-modal">${escHtml(t('btn.close'))}</button>
        <button type="button" class="btn btn-primary" id="sendWhBtn">${ICONS.webhook}<span>${escHtml(t('btn.send'))}</span></button>`,
      onMount: () => {
        const slugInput = $('#whSlug');
        slugInput.addEventListener('input', () => {
          $('#whPreview').textContent = `POST /webhooks/${slugInput.value.trim() || 'demo'}`;
        });
        $('#sendWhBtn').addEventListener('click', async () => {
          const slug = slugInput.value.trim();
          if (!slug) {
            toast('Slug must not be empty', 'warn');
            return;
          }
          let body;
          try {
            body = JSON.parse($('#whBody').value || '{}');
          } catch {
            toast(t('invalidJson'), 'bad');
            return;
          }
          try {
            const resp = await fetch(`/webhooks/${encodeURIComponent(slug)}`, {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify(body),
            });
            const data = await resp.json();
            $('#whRespWrap').hidden = false;
            $('#whRespPre').textContent = `HTTP ${resp.status}\n${JSON.stringify(data, null, 2)}`;
            toast(`Webhook ${resp.status} accepted`, 'ok');
            await refreshAll(true);
          } catch (err) {
            toast(`Webhook failed: ${err.message}`, 'bad');
          }
        });
      },
    });
  }

  /* ── Delegated Event Handling ───────────────────────────────────────── */

  document.addEventListener('click', async (e) => {
    const navBtn = e.target.closest('[data-nav]');
    if (navBtn) {
      e.preventDefault();
      navigateTo(navBtn.dataset.nav);
      return;
    }

    const actionEl = e.target.closest('[data-action]');
    if (!actionEl) return;
    const action = actionEl.dataset.action;

    if (['copy', 'cancel-run', 'toggle-deployment', 'delete-dep', 'toggle-pool', 'open-queue-modal', 'toggle-queue', 'delete-queue', 'toggle-limit', 'toggle-automation', 'delete-automation', 'open-trigger-modal', 'open-backfill-modal', 'open-dep-modal', 'open-pool-modal', 'open-limit-modal', 'open-auto-modal', 'reveal-var', 'open-var-modal', 'delete-var', 'reveal-block', 'open-block-modal', 'delete-block', 'delete-workspace', 'revoke-api-key'].includes(action)) {
      e.stopPropagation();
    }

    if (action === 'toggle-sidebar') {
      $('#sidebar')?.classList.toggle('open');
    } else if (action === 'refresh') {
      await refreshAll(false);
    } else if (action === 'toggle-theme') {
      state.theme = state.theme === 'dark' ? 'light' : 'dark';
      localStorage.setItem('rf_theme', state.theme);
      applyThemeAndLang();
    } else if (action === 'toggle-lang') {
      state.lang = state.lang === 'en' ? 'zh' : 'en';
      localStorage.setItem('rf_lang', state.lang);
      applyThemeAndLang();
      renderMain();
      if (state.drawer.open) renderDrawer();
    } else if (action === 'copy') {
      await copyText(actionEl.dataset.copy || '');
    } else if (action === 'copy-metrics') {
      await copyText($('#metricsPre')?.textContent || '');
    } else if (action === 'open-metrics') {
      openMetricsModal();
    } else if (action === 'inspect-run') {
      openRunDrawer(actionEl.dataset.id);
    } else if (action === 'close-drawer') {
      closeRunDrawer();
    } else if (action === 'refresh-drawer' && state.drawer.runId) {
      await loadDrawerData(state.drawer.runId, false);
    } else if (action === 'drawer-tab') {
      state.drawer.tab = actionEl.dataset.tab;
      renderDrawer();
    } else if (action === 'tasks-view') {
      state.drawer.tasksView = actionEl.dataset.mode;
      renderDrawer();
    } else if (action === 'inspect-task-logs') {
      state.drawer.logTaskId = actionEl.dataset.taskId || '';
      state.drawer.tab = 'logs';
      renderDrawer();
    } else if (action === 'toggle-drawer-log-stream') {
      if (state.drawer.logStreamActive) closeDrawerLogSSE();
      else connectDrawerLogSSE();
      renderDrawer();
    } else if (action === 'log-level') {
      state.drawer.logLevel = actionEl.dataset.level;
      renderDrawer();
    } else if (action === 'copy-logs') {
      const text = state.drawer.logs.map((l) => `${l.timestamp} [${l.level}] ${l.logger_name}: ${l.message}`).join('\n');
      await copyText(text);
    } else if (action === 'download-logs') {
      const text = state.drawer.logs.map((l) => `${l.timestamp} [${l.level}] ${l.logger_name}: ${l.message}`).join('\n');
      const blob = new Blob([text], { type: 'text/plain;charset=utf-8' });
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = `rustflow-${state.drawer.runId || 'run'}.log`;
      a.click();
      URL.revokeObjectURL(url);
    } else if (action === 'cancel-run') {
      openCancelRunModal(actionEl.dataset.id);
    } else if (action === 'filter-state') {
      state.runsFilter.state_type = actionEl.dataset.state;
      state.runsFilter.offset = 0;
      await refreshAll(true);
    } else if (action === 'runs-prev') {
      state.runsFilter.offset = Math.max(0, state.runsFilter.offset - state.runsFilter.limit);
      await refreshAll(true);
    } else if (action === 'runs-next') {
      state.runsFilter.offset += state.runsFilter.limit;
      await refreshAll(true);
    } else if (action === 'jump-flow-runs') {
      state.runsFilter.flow_id = actionEl.dataset.id;
      state.runsFilter.offset = 0;
      navigateTo('runs');
      await refreshAll(true);
    } else if (action === 'open-trigger-modal') {
      openTriggerModal(actionEl.dataset.id);
    } else if (action === 'open-dep-modal') {
      openDeploymentModal(actionEl.dataset.id || null);
    } else if (action === 'toggle-deployment') {
      const dep = state.deployments.find((d) => d.id === actionEl.dataset.id);
      if (!dep) return;
      try {
        await apiFetch('/api/v1/deployments', {
          method: 'POST',
          body: JSON.stringify({
            flow_id: dep.flow_id,
            work_pool_id: dep.work_pool_id,
            work_queue_id: dep.work_queue_id ?? null,
            name: dep.name,
            schedule: dep.schedule,
            schedules: effectiveSchedules(dep),
            parameters: dep.parameters ?? {},
            parameter_schema: dep.parameter_schema ?? {},
            concurrency_limit: dep.concurrency_limit ?? null,
            collision_strategy: dep.collision_strategy ?? 'enqueue',
            entrypoint: dep.entrypoint ?? null,
            working_dir: dep.working_dir ?? null,
            pull_steps: dep.pull_steps ?? [],
            paused: !dep.paused,
          }),
        });
        toast(t('saved'), 'ok');
        await refreshAll(true);
      } catch (err) {
        toast(`Update failed: ${err.message}`, 'bad');
      }
    } else if (action === 'delete-dep') {
      try {
        await apiFetch(`/api/v1/deployments/${encodeURIComponent(actionEl.dataset.id)}`, { method: 'DELETE' });
        toast('Deployment deleted', 'ok');
        await refreshAll(true);
      } catch (err) {
        toast(`Delete failed: ${err.message}`, 'bad');
      }
    } else if (action === 'open-queue-modal') {
      openQueueModal(actionEl.dataset.poolId);
    } else if (action === 'toggle-queue') {
      const q = findQueueById(actionEl.dataset.id);
      if (!q) return;
      try {
        await apiFetch(`/api/v1/work-pools/${encodeURIComponent(q.work_pool_id)}/queues`, {
          method: 'POST',
          body: JSON.stringify({
            name: q.name,
            priority: q.priority,
            concurrency_limit: q.concurrency_limit ?? null,
            paused: !q.paused,
            description: q.description ?? null,
          }),
        });
        toast(t('saved'), 'ok');
        await refreshAll(true);
      } catch (err) {
        toast(`Update failed: ${err.message}`, 'bad');
      }
    } else if (action === 'delete-queue') {
      try {
        await apiFetch(`/api/v1/work-queues/${encodeURIComponent(actionEl.dataset.id)}`, { method: 'DELETE' });
        toast('Queue deleted', 'ok');
        await refreshAll(true);
      } catch (err) {
        toast(`Delete failed: ${err.message}`, 'bad');
      }
    } else if (action === 'open-pool-modal') {
      openPoolModal(actionEl.dataset.id || null);
    } else if (action === 'toggle-pool') {
      const pool = state.pools.find((p) => p.id === actionEl.dataset.id);
      if (!pool) return;
      try {
        await apiFetch('/api/v1/work-pools', {
          method: 'POST',
          body: JSON.stringify({
            name: pool.name,
            pool_type: pool.pool_type,
            base_job_template: pool.base_job_template ?? {},
            paused: !pool.paused,
          }),
        });
        toast(t('saved'), 'ok');
        await refreshAll(true);
      } catch (err) {
        toast(`Update failed: ${err.message}`, 'bad');
      }
    } else if (action === 'open-limit-modal') {
      openLimitModal(actionEl.dataset.tag || null);
    } else if (action === 'toggle-limit') {
      const lim = state.limits.find((l) => l.tag === actionEl.dataset.tag);
      if (!lim) return;
      try {
        await apiFetch('/api/v1/concurrency-limits', {
          method: 'POST',
          body: JSON.stringify({
            tag: lim.tag,
            max_slots: lim.max_slots,
            slot_decay_per_second: lim.slot_decay_per_second ?? 0,
            active: !lim.active,
          }),
        });
        toast(t('saved'), 'ok');
        await refreshAll(true);
      } catch (err) {
        toast(`Update failed: ${err.message}`, 'bad');
      }
    } else if (action === 'open-auto-modal') {
      openAutomationModal(actionEl.dataset.id || null);
    } else if (action === 'toggle-automation') {
      const auto = state.automations.find((a) => a.id === actionEl.dataset.id);
      if (!auto) return;
      try {
        await apiFetch('/api/v1/automations', {
          method: 'POST',
          body: JSON.stringify({
            name: auto.name,
            enabled: !auto.enabled,
            trigger: auto.trigger_spec,
            actions: auto.actions_spec,
          }),
        });
        toast(t('saved'), 'ok');
        await refreshAll(true);
      } catch (err) {
        toast(`Update failed: ${err.message}`, 'bad');
      }
    } else if (action === 'delete-automation') {
      try {
        await apiFetch(`/api/v1/automations/${encodeURIComponent(actionEl.dataset.id)}`, { method: 'DELETE' });
        toast('Automation deleted', 'ok');
        await refreshAll(true);
      } catch (err) {
        toast(`Delete failed: ${err.message}`, 'bad');
      }
    } else if (action === 'open-auth-modal') {
      openAuthModal();
    } else if (action === 'open-var-modal') {
      openVariableModal(actionEl.dataset.key || null);
    } else if (action === 'reveal-var') {
      const k = actionEl.dataset.key;
      if (state.revealedVars[k] !== undefined) {
        delete state.revealedVars[k];
        renderMain();
      } else {
        try {
          const res = await apiFetch(`/api/v1/variables/${encodeURIComponent(k)}`);
          state.revealedVars[k] = res.variable?.value;
          renderMain();
        } catch (err) {
          toast(`Reveal failed: ${err.message}`, 'bad');
        }
      }
    } else if (action === 'delete-var') {
      const k = actionEl.dataset.key;
      try {
        await apiFetch(`/api/v1/variables/${encodeURIComponent(k)}`, { method: 'DELETE' });
        delete state.revealedVars[k];
        toast('Variable deleted', 'ok');
        await refreshAll(true);
      } catch (err) {
        toast(`Delete failed: ${err.message}`, 'bad');
      }
    } else if (action === 'open-backfill-modal') {
      openBackfillModal(actionEl.dataset.id);
    } else if (action === 'open-webhook-modal') {
      openWebhookModal();
    } else if (action === 'events-mode') {
      state.eventsMode = actionEl.dataset.mode;
      if (state.eventsMode === 'history' && state.historyEvents.length === 0) {
        await queryHistoryEvents();
      } else {
        renderMain();
      }
    } else if (action === 'toggle-events-pause') {
      state.eventsPaused = !state.eventsPaused;
      updateSsePill();
      renderMain();
    } else if (action === 'clear-events') {
      if (state.eventsMode === 'live') state.liveEvents = [];
      else state.historyEvents = [];
      state.selectedEventId = null;
      renderSidebar();
      renderMain();
    } else if (action === 'query-events') {
      await queryHistoryEvents();
    } else if (action === 'select-event') {
      state.selectedEventId = actionEl.dataset.id;
      renderMain();
    } else if (action === 'open-event') {
      state.selectedEventId = actionEl.dataset.id;
      state.eventsMode = 'live';
      navigateTo('events');
    } else if (action === 'global-logs-mode') {
      state.globalLogsMode = actionEl.dataset.mode;
      if (state.globalLogsMode === 'live') {
        connectGlobalLogSSE();
      } else {
        closeGlobalLogSSE();
        await queryGlobalLogs();
      }
      renderMain();
    } else if (action === 'query-global-logs') {
      if (state.globalLogsMode === 'live') connectGlobalLogSSE();
      else await queryGlobalLogs();
    } else if (action === 'clear-global-logs') {
      state.globalLogs = [];
      renderMain();
    } else if (action === 'open-block-modal') {
      openBlockModal(actionEl.dataset.type || null, actionEl.dataset.name || null);
    } else if (action === 'reveal-block') {
      const slug = actionEl.dataset.type;
      const name = actionEl.dataset.name;
      const k = `${slug}/${name}`;
      if (state.revealedBlocks[k] !== undefined) {
        delete state.revealedBlocks[k];
        renderMain();
      } else {
        try {
          const res = await apiFetch(`/api/v1/blocks/${encodeURIComponent(slug)}/${encodeURIComponent(name)}`);
          state.revealedBlocks[k] = res.block?.data;
          renderMain();
        } catch (err) {
          toast(`Reveal failed: ${err.message}`, 'bad');
        }
      }
    } else if (action === 'delete-block') {
      const slug = actionEl.dataset.type;
      const name = actionEl.dataset.name;
      try {
        await apiFetch(`/api/v1/blocks/${encodeURIComponent(slug)}/${encodeURIComponent(name)}`, { method: 'DELETE' });
        delete state.revealedBlocks[`${slug}/${name}`];
        toast('Block deleted', 'ok');
        await refreshAll(true);
      } catch (err) {
        toast(`Delete failed: ${err.message}`, 'bad');
      }
    } else if (action === 'open-workspace-modal') {
      openWorkspaceModal();
    } else if (action === 'delete-workspace') {
      try {
        await apiFetch(`/api/v1/workspaces/${encodeURIComponent(actionEl.dataset.name)}`, { method: 'DELETE' });
        toast('Workspace deleted', 'ok');
        await loadAccessData();
      } catch (err) {
        toast(`Delete failed: ${err.message}`, 'bad');
      }
    } else if (action === 'open-key-modal') {
      openApiKeyModal();
    } else if (action === 'revoke-api-key') {
      try {
        await apiFetch(`/api/v1/auth/keys/${encodeURIComponent(actionEl.dataset.id)}`, { method: 'DELETE' });
        toast('API key revoked', 'ok');
        await loadAccessData();
      } catch (err) {
        toast(`Revoke failed: ${err.message}`, 'bad');
      }
    } else if (action === 'refresh-access') {
      await loadAccessData();
    } else if (action === 'close-modal') {
      closeModal();
    }
  });

  document.addEventListener('change', async (e) => {
    if (e.target.id === 'autoRefreshSelect') {
      state.refreshMs = Number(e.target.value);
      setupAutoRefresh();
    } else if (e.target.id === 'runFlowFilter') {
      state.runsFilter.flow_id = e.target.value;
      state.runsFilter.offset = 0;
      await refreshAll(true);
    } else if (e.target.id === 'runLimitSelect') {
      state.runsFilter.limit = Number(e.target.value);
      state.runsFilter.offset = 0;
      await refreshAll(true);
    } else if (e.target.id === 'drawerLogTaskFilter') {
      state.drawer.logTaskId = e.target.value;
      if (state.drawer.logStreamActive) connectDrawerLogSSE();
      renderDrawer();
    } else if (e.target.id === 'globalLogLevel') {
      state.globalLogsFilter.level = e.target.value;
    }
  });

  document.addEventListener('input', (e) => {
    if (e.target.id === 'globalSearch') {
      state.globalSearch = e.target.value;
      if (state.view === 'overview' || state.view === 'runs') renderMain();
    } else if (e.target.id === 'evPrefixInput') {
      state.eventsFilter.name_prefix = e.target.value;
      if (state.eventsMode === 'live') renderMain();
    } else if (e.target.id === 'evKindInput') {
      state.eventsFilter.resource_kind = e.target.value;
      if (state.eventsMode === 'live') renderMain();
    } else if (e.target.id === 'drawerLogSearch') {
      state.drawer.logSearch = e.target.value;
      renderDrawer();
    } else if (e.target.id === 'globalLogQ') {
      state.globalLogsFilter.q = e.target.value;
    } else if (e.target.id === 'globalLogRunId') {
      state.globalLogsFilter.flow_run_id = e.target.value;
    }
  });

  document.addEventListener('keydown', (e) => {
    const tag = (document.activeElement?.tagName || '').toLowerCase();
    const typing = tag === 'input' || tag === 'textarea' || tag === 'select';
    if (e.key === 'Escape') {
      if (!$('#modalHost').hidden) closeModal();
      else if (state.drawer.open) closeRunDrawer();
    } else if (!typing && e.key === '/') {
      e.preventDefault();
      $('#globalSearch')?.focus();
    } else if (!typing && e.key === 'r' && !e.ctrlKey && !e.metaKey && !e.altKey) {
      refreshAll(false);
    }
  });

  $('#drawerBackdrop')?.addEventListener('click', closeRunDrawer);
  $('#modalBackdrop')?.addEventListener('click', closeModal);

  // Floating tooltip for SVG bars & Gantt rows
  document.addEventListener('mousemove', (e) => {
    const tipEl = $('#chartTooltip');
    const target = e.target.closest?.('[data-tip]');
    if (!target || !tipEl) {
      if (tipEl) tipEl.hidden = true;
      return;
    }
    tipEl.innerHTML = escHtml(target.dataset.tip).replace(/\n/g, '<br/>');
    tipEl.hidden = false;
    const x = Math.min(window.innerWidth - 270, e.clientX + 14);
    const y = Math.min(window.innerHeight - 90, e.clientY + 14);
    tipEl.style.left = `${x}px`;
    tipEl.style.top = `${y}px`;
  });

  window.addEventListener('hashchange', () => {
    const parsed = parseHash();
    navigateTo(parsed.view, parsed.runId);
  });

  /* ── Boot ───────────────────────────────────────────────────────────── */

  async function boot() {
    applyThemeAndLang();
    const initial = parseHash();
    state.view = initial.view;
    renderSidebar();
    updateTopbarHeading();
    connectSSE();
    await refreshAll(true);
    if (state.view === 'logs') await queryGlobalLogs();
    else if (state.view === 'access') await loadAccessData();
    if (initial.runId) {
      await openRunDrawer(initial.runId);
    }
    setupAutoRefresh();
  }

  boot();
})();
