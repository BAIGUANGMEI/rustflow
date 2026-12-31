<script setup lang="ts">
import { computed, onMounted, onUnmounted, reactive, ref, watch } from 'vue'
import { useData, withBase } from 'vitepress'
import { VirtualControlPlane } from '../demo/controlPlane'
import { computeDecayedSlots, isTerminalState, makeRunState } from '../demo/rulePipeline'
import { validateParameters } from '../demo/schemaValidator'
import { REST_ENDPOINTS, SCENARIO_PRESETS } from '../demo/scenarios'
import {
  STATE_META,
  type CollisionStrategy,
  type RestEndpointDef,
  type Role,
  type ScenarioKey,
  type StateType,
  type TaskRun,
} from '../demo/types'

const { lang } = useData()
const isZh = computed(() => lang.value.startsWith('zh'))
const prefix = computed(() => (isZh.value ? '/zh' : ''))

// Reactive Virtual Control Plane (pure browser simulation, M0–M7, zero backend)
const cp = reactive(new VirtualControlPlane())
const tickNow = ref(Date.now())
let ticker: ReturnType<typeof setInterval> | null = null

type MainTab = 'simulator' | 'automations' | 'events' | 'api' | 'governance'
const activeTab = ref<MainTab>('simulator')

// Tab 1: Simulator state
const selectedScenarioKey = ref<ScenarioKey>('daily-etl')
const injectFailure = ref(true)
const enableCacheHit = ref(true)
const maxSlotsInput = ref(2)
const decayInput = ref(0.5)
const collisionStrategyInput = ref<CollisionStrategy>('enqueue')
const paramsText = ref('{\n  "batch_size": 500,\n  "env": "prod"\n}')
const paramsError = ref<string[]>([])
const inspectedRunId = ref<string>('run-seed-etl')
const taskViewMode = ref<'gantt' | 'dag'>('gantt')
const activeSubTab = ref<'trace' | 'artifacts' | 'logs' | 'transitions'>('trace')
const logLevelFilter = ref<'ALL' | 'INFO' | 'WARN' | 'ERROR'>('ALL')
const logSearch = ref('')
const simRunning = ref(false)
const activeSimRunId = ref<string | null>(null)
const cancelRequested = ref(false)
const statusToast = ref<string>('')
const simTimers: Array<ReturnType<typeof setTimeout>> = []

// Tab 2: Automations & Webhooks
const webhookSlug = ref('deploy-trigger')
const webhookPayloadText = ref('{\n  "source": "ci-pipeline",\n  "batch": 12\n}')
const webhookFeedback = ref<string>('')
const slaResourceId = ref('run-sla-demo-1')
const slaSeq = ref(1)

// Tab 3: Events & Metrics
const eventPrefixFilter = ref('')

// Tab 4: REST API Explorer
const selectedEndpointIdx = ref(0)
const paramValues = reactive<Record<string, string>>({})
const apiBodyText = ref('')
const apiResponse = ref<{
  status: number
  elapsedMs: number
  contentType: string
  formatted: string
} | null>(null)
const curlCopied = ref(false)

// Tab 5: M7 Blocks, RBAC, Workspaces & Audit Logs
const selectedBlockTypeSlug = ref('postgres-connector')
const blockNameInput = ref('staging-dw')
const blockDescInput = ref('Staging PostgreSQL warehouse')
const blockDataText = ref(
  JSON.stringify(
    {
      host: 'pg-staging.internal',
      port: 5432,
      database: 'mart_staging',
      username: 'etl_runner',
      password: 'change-me-secret',
      ssl_mode: 'require',
    },
    null,
    2,
  ),
)
const blockFeedback = ref<{ ok: boolean; text: string } | null>(null)
const revealedBlockJson = ref<string>('')
const newKeyName = ref('ci-deploy-bot')
const newKeyRole = ref<Role>('operator')
const issuedKeyBanner = ref<string>('')
const newWorkspaceName = ref('analytics-prod')
const newWorkspaceDesc = ref('Isolated analytics workspace')
const govFeedback = ref<{ ok: boolean; text: string } | null>(null)

const currentScenario = computed(
  () => SCENARIO_PRESETS.find((s) => s.key === selectedScenarioKey.value) ?? SCENARIO_PRESETS[0],
)

const currentDeployment = computed(() =>
  cp.deployments.find((d) => d.id === currentScenario.value.deploymentId),
)

const inspectedRun = computed(
  () => cp.flowRuns.find((r) => r.id === inspectedRunId.value) ?? cp.flowRuns[0],
)

const inspectedTasks = computed(() =>
  inspectedRun.value ? cp.taskRuns.filter((t) => t.flowRunId === inspectedRun.value!.id) : [],
)

const inspectedArtifacts = computed(() =>
  inspectedRun.value ? cp.artifacts.filter((a) => a.flowRunId === inspectedRun.value!.id) : [],
)

const inspectedTransitions = computed(() =>
  inspectedRun.value
    ? cp.transitions.filter((t) => t.flowRunId === inspectedRun.value!.id)
    : [],
)

const inspectedLogs = computed(() => {
  if (!inspectedRun.value) return []
  const q = logSearch.value.trim().toLowerCase()
  return cp.logs.filter((l) => {
    if (l.flowRunId !== inspectedRun.value!.id) return false
    if (logLevelFilter.value !== 'ALL' && l.level !== logLevelFilter.value) return false
    if (q && !l.message.toLowerCase().includes(q) && !l.logger.toLowerCase().includes(q)) return false
    return true
  })
})

const ganttTotalMs = computed(() => {
  const maxEnd = inspectedTasks.value.reduce(
    (acc, t) => Math.max(acc, t.offsetMs + Math.max(20, t.durationMs)),
    100,
  )
  return Math.max(maxEnd, 200)
})

// Compute topological SVG DAG layout for inspectedTasks
interface DagNodeLayout {
  task: TaskRun
  x: number
  y: number
  w: number
  h: number
  depth: number
}

interface DagEdgeLayout {
  key: string
  d: string
}

const dagLayout = computed(() => {
  const tasks = inspectedTasks.value
  const nodeW = 166
  const nodeH = 56
  const colGap = 58
  const rowGap = 24
  const padX = 24
  const padY = 24

  if (tasks.length === 0) {
    return { width: 420, height: 120, nodes: [] as DagNodeLayout[], edges: [] as DagEdgeLayout[] }
  }

  const byId = new Map<string, TaskRun>(tasks.map((t) => [t.id, t]))
  const depthMemo = new Map<string, number>()

  const getDepth = (id: string, visiting: Set<string>): number => {
    const cached = depthMemo.get(id)
    if (cached !== undefined) return cached
    if (visiting.has(id)) return 0
    visiting.add(id)
    const task = byId.get(id)
    const ups = (task?.upstreamTaskRunIds ?? []).filter((uid) => byId.has(uid))
    const depth = ups.length === 0 ? 0 : Math.max(...ups.map((uid) => getDepth(uid, visiting) + 1))
    visiting.delete(id)
    depthMemo.set(id, depth)
    return depth
  }

  const columns = new Map<number, TaskRun[]>()
  let maxDepth = 0
  for (const t of tasks) {
    const d = getDepth(t.id, new Set())
    maxDepth = Math.max(maxDepth, d)
    if (!columns.has(d)) columns.set(d, [])
    columns.get(d)!.push(t)
  }

  let maxRows = 1
  for (const col of columns.values()) {
    maxRows = Math.max(maxRows, col.length)
  }

  const width = padX * 2 + (maxDepth + 1) * nodeW + maxDepth * colGap
  const height = padY * 2 + maxRows * nodeH + Math.max(0, maxRows - 1) * rowGap

  const nodes: DagNodeLayout[] = []
  const nodeById = new Map<string, DagNodeLayout>()

  for (let d = 0; d <= maxDepth; d++) {
    const col = columns.get(d) ?? []
    const colHeight = col.length * nodeH + Math.max(0, col.length - 1) * rowGap
    const startY = (height - colHeight) / 2
    col.forEach((task, rowIdx) => {
      const node: DagNodeLayout = {
        task,
        x: padX + d * (nodeW + colGap),
        y: startY + rowIdx * (nodeH + rowGap),
        w: nodeW,
        h: nodeH,
        depth: d,
      }
      nodes.push(node)
      nodeById.set(task.id, node)
    })
  }

  const edges: DagEdgeLayout[] = []
  for (const node of nodes) {
    for (const upId of node.task.upstreamTaskRunIds ?? []) {
      const src = nodeById.get(upId)
      if (!src) continue
      const x1 = src.x + src.w
      const y1 = src.y + src.h / 2
      const x2 = node.x
      const y2 = node.y + node.h / 2
      const cx = (x1 + x2) / 2
      edges.push({
        key: `${upId}->${node.task.id}`,
        d: `M ${x1} ${y1} C ${cx} ${y1}, ${cx} ${y2}, ${x2} ${y2}`,
      })
    }
  }

  return { width, height, nodes, edges }
})

const liveGpuLimit = computed(() => {
  const limit = cp.concurrencyLimits.get('gpu-pool')
  if (!limit) return { active: 0, max: 2, decay: 0.5 }
  return {
    active: computeDecayedSlots(limit, tickNow.value),
    max: limit.maxSlots,
    decay: limit.slotDecayPerSecond,
  }
})

const reactiveRule = computed(() => cp.automations.find((a) => a.triggerSpec.kind === 'reactive'))
const reactiveBucket = computed(() => {
  if (!reactiveRule.value) return { count: 0, threshold: 2 }
  const b = cp.getReactiveBucket(reactiveRule.value.id)
  const threshold =
    reactiveRule.value.triggerSpec.kind === 'reactive' ? reactiveRule.value.triggerSpec.threshold : 2
  return { count: b?.count ?? 0, threshold }
})

const proactiveRule = computed(() => cp.automations.find((a) => a.triggerSpec.kind === 'proactive'))
const latestProactiveTimers = computed(() => cp.proactiveTimers.slice(0, 6))

const filteredEvents = computed(() => {
  const p = eventPrefixFilter.value.trim()
  return p ? cp.events.filter((e) => e.name.startsWith(p)) : cp.events
})

const prometheusText = computed(() => cp.renderPrometheusMetrics())

const selectedEndpoint = computed<RestEndpointDef>(
  () => REST_ENDPOINTS[selectedEndpointIdx.value] ?? REST_ENDPOINTS[0],
)

const apiEndpointsByTag = computed(() => {
  const map = new Map<string, Array<{ idx: number; def: RestEndpointDef }>>()
  REST_ENDPOINTS.forEach((def, idx) => {
    if (!map.has(def.tag)) map.set(def.tag, [])
    map.get(def.tag)!.push({ idx, def })
  })
  return [...map.entries()]
})

const activeBlockType = computed(() =>
  cp.blockTypes.find((t) => t.slug === selectedBlockTypeSlug.value) ?? cp.blockTypes[0],
)

const savedBlocks = computed(() => cp.listBlocks())
const workspaceList = computed(() => [...cp.workspaces.values()])

function toast(msg: string) {
  statusToast.value = msg
  setTimeout(() => {
    if (statusToast.value === msg) statusToast.value = ''
  }, 3000)
}

function formatState(stateType: StateType) {
  return STATE_META[stateType] ?? STATE_META.pending
}

function formatTime(ms: number) {
  const d = new Date(ms)
  const pad = (n: number, len = 2) => String(n).padStart(len, '0')
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`
}

function validateCurrentParams(): { valid: boolean; parsed?: unknown } {
  let parsed: unknown
  try {
    parsed = JSON.parse(paramsText.value)
  } catch (err) {
    paramsError.value = [`Invalid JSON: ${err instanceof Error ? err.message : String(err)}`]
    return { valid: false }
  }
  const schema = currentDeployment.value?.parameterSchema
  const res = validateParameters(schema, parsed)
  paramsError.value = res.errors
  return { valid: res.valid, parsed }
}

function syncScenarioDefaults() {
  const dep = currentDeployment.value
  if (dep) {
    paramsText.value = JSON.stringify(dep.parameters, null, 2)
    collisionStrategyInput.value = dep.collisionStrategy
  }
  paramsError.value = []
}

watch(selectedScenarioKey, syncScenarioDefaults)
watch(paramsText, () => {
  validateCurrentParams()
})

watch(selectedBlockTypeSlug, (slug) => {
  const templates: Record<string, Record<string, unknown>> = {
    'secret-credential': { value: 'tok_live_example_123', notes: 'API token' },
    'postgres-connector': {
      host: 'pg-staging.internal',
      port: 5432,
      database: 'mart_staging',
      username: 'etl_runner',
      password: 'change-me-secret',
      ssl_mode: 'require',
    },
    'aws-credentials': {
      access_key_id: 'AKIAEXAMPLEKEY',
      secret_access_key: 'super-secret-iam-key',
      region: 'us-east-1',
    },
    'slack-webhook': {
      url: 'https://hooks.slack.com/services/T000/B000/XYZ',
      channel: '#alerts',
    },
    's3-bucket': {
      bucket: 'rustflow-artifacts',
      prefix: 'daily/',
      region: 'us-east-1',
    },
    'http-webhook': {
      url: 'https://example.com/hook',
      bearer_token: 'secret-bearer-token',
    },
  }
  blockDataText.value = JSON.stringify(templates[slug] ?? {}, null, 2)
  blockFeedback.value = null
})

watch(
  selectedEndpointIdx,
  () => {
    const ep = selectedEndpoint.value
    Object.keys(paramValues).forEach((k) => delete paramValues[k])
    for (const p of ep.parameters ?? []) {
      paramValues[`${p.in}:${p.name}`] = p.defaultValue ?? ''
    }
    apiBodyText.value = ep.sampleBody ? JSON.stringify(ep.sampleBody, null, 2) : ''
    apiResponse.value = null
  },
  { immediate: true },
)

function buildApiUrl(): string {
  const ep = selectedEndpoint.value
  let path = ep.path
  const query = new URLSearchParams()
  for (const p of ep.parameters ?? []) {
    const val = (paramValues[`${p.in}:${p.name}`] ?? '').trim()
    if (p.in === 'path') {
      path = path.replace(`{${p.name}}`, encodeURIComponent(val || p.defaultValue || p.name))
    } else if (p.in === 'query' && val !== '') {
      query.set(p.name, val)
    }
  }
  const qs = query.toString()
  return qs ? `${path}?${qs}` : path
}

const curlPreview = computed(() => {
  const ep = selectedEndpoint.value
  const url = `http://127.0.0.1:4200${buildApiUrl()}`
  const lines = [`curl -i -X ${ep.method} "${url}"`]
  if (apiBodyText.value.trim() && ep.method === 'POST') {
    lines[0] += ' \\'
    lines.push('  -H "Content-Type: application/json" \\')
    lines.push(`  -d '${apiBodyText.value.trim().replace(/'/g, "'\\''")}'`)
  }
  return lines.join('\n')
})

function sendVirtualRequest() {
  const ep = selectedEndpoint.value
  let body: unknown = undefined
  if (ep.method === 'POST' && apiBodyText.value.trim()) {
    try {
      body = JSON.parse(apiBodyText.value)
    } catch {
      apiResponse.value = {
        status: 400,
        elapsedMs: 0.1,
        contentType: 'application/json',
        formatted: JSON.stringify({ error: 'Invalid JSON request body' }, null, 2),
      }
      return
    }
  }
  const resp = cp.handleHttpRequest(ep.method, buildApiUrl(), body)
  apiResponse.value = {
    status: resp.status,
    elapsedMs: resp.elapsedMs,
    contentType: resp.headers['content-type'] || 'application/json',
    formatted: typeof resp.body === 'string' ? resp.body : JSON.stringify(resp.body, null, 2),
  }
}

async function copyCurl() {
  if (typeof navigator === 'undefined' || !navigator.clipboard) return
  try {
    await navigator.clipboard.writeText(curlPreview.value)
    curlCopied.value = true
    setTimeout(() => (curlCopied.value = false), 1500)
  } catch {
    curlCopied.value = false
  }
}

function clearSimTimers() {
  while (simTimers.length > 0) {
    const id = simTimers.pop()
    if (id !== undefined) clearTimeout(id)
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => {
    const id = setTimeout(resolve, ms)
    simTimers.push(id)
  })
}

function resetSandbox() {
  clearSimTimers()
  simRunning.value = false
  activeSimRunId.value = null
  cancelRequested.value = false
  cp.reset()
  maxSlotsInput.value = 2
  decayInput.value = 0.5
  inspectedRunId.value = 'run-seed-etl'
  revealedBlockJson.value = ''
  issuedKeyBanner.value = ''
  blockFeedback.value = null
  govFeedback.value = null
  syncScenarioDefaults()
  toast(isZh.value ? '沙盒已重置到初始状态' : 'Sandbox reset to initial seed state')
}

function applyConcurrencyConfig() {
  cp.upsertConcurrencyLimit('gpu-pool', maxSlotsInput.value, decayInput.value, true)
  toast(`gpu-pool updated: max=${maxSlotsInput.value}, decay=${decayInput.value}/s`)
}

function cancelActiveFlow() {
  if (!activeSimRunId.value) return
  cancelRequested.value = true
  cp.cancelFlowRun(activeSimRunId.value, 'operator clicked Cancel in Interactive Demo')
  toast(isZh.value ? '已发送取消信号：CancellationPropagatorRule 生效' : 'Cancellation signal sent')
}

async function runScenarioSimulation() {
  const scenario = currentScenario.value
  const dep = currentDeployment.value
  if (!dep) return

  const check = validateCurrentParams()
  if (!check.valid) {
    toast(isZh.value ? '参数校验失败（HTTP 400）— 请检查下方错误' : 'Parameter validation failed (HTTP 400)')
    return
  }

  cp.setDeploymentPolicy(
    dep.id,
    scenario.key === 'backfill-schema-demo' ? 1 : dep.concurrencyLimit,
    collisionStrategyInput.value,
  )
  cp.upsertConcurrencyLimit('gpu-pool', maxSlotsInput.value, decayInput.value, true)

  const triggerRes = cp.triggerDeployment(dep.id, check.parsed)
  if (!triggerRes.ok || !triggerRes.flowRun) {
    if (triggerRes.flowRun) inspectedRunId.value = triggerRes.flowRun.id
    toast(triggerRes.error || `HTTP ${triggerRes.status}`)
    return
  }

  const runId = triggerRes.flowRun.id
  inspectedRunId.value = runId
  activeSimRunId.value = runId
  simRunning.value = true
  cancelRequested.value = false

  const startMs = Date.now()
  cp.proposeFlowState(runId, makeRunState('pending', { timestampMs: startMs }))
  cp.appendLog(runId, 'INFO', 'rustflow-worker', `Claimed by worker on pool; starting scenario "${scenario.key}"`)
  cp.proposeFlowState(runId, makeRunState('running', { timestampMs: Date.now() }))

  const taskIdByName = new Map<string, string>()

  const runTaskPlan = async (taskPlan: (typeof scenario.tasks)[number], initialOffsetMs: number) => {
    const upstreamIds = (taskPlan.dependsOn ?? [])
      .map((depName) => taskIdByName.get(depName))
      .filter((id): id is string => Boolean(id))

    const task = cp.createTaskRun(runId, taskPlan.name, initialOffsetMs, [], upstreamIds)
    if (!task) return
    taskIdByName.set(taskPlan.name, task.id)

    const runRef = cp.flowRuns.find((r) => r.id === runId)
    if (cancelRequested.value || (runRef && isTerminalState(runRef.state.stateType))) {
      cp.proposeTaskState(task.id, makeRunState('running', { timestampMs: Date.now() }))
      cp.appendLog(runId, 'WARN', taskPlan.name, 'Aborted by CancellationPropagatorRule before start', task.id)
      task.durationMs = 40
      return
    }

    const cacheRef =
      enableCacheHit.value && taskPlan.cacheKey
        ? `s3://rustflow-results/${taskPlan.cacheKey.replace('cache:', '')}.json`
        : undefined

    let leaseAcquired = false
    let leaseResult = taskPlan.concurrencyTag
      ? cp.acquireConcurrencyLease(taskPlan.concurrencyTag, 1)
      : { result: { kind: 'not_required' as const } }

    while (leaseResult.result.kind === 'exhausted') {
      if (cancelRequested.value) {
        cp.proposeTaskState(task.id, makeRunState('running', { timestampMs: Date.now() }))
        cp.appendLog(runId, 'WARN', taskPlan.name, 'Aborted while waiting for concurrency slot', task.id)
        task.durationMs = Math.max(40, Date.now() - startMs - task.offsetMs)
        return
      }
      cp.proposeTaskState(task.id, makeRunState('running', { timestampMs: Date.now() }), {
        leaseCheck: leaseResult.result,
      })
      cp.appendLog(
        runId,
        'WARN',
        taskPlan.name,
        `ConcurrencyGateRule delayed: ${leaseResult.result.activeSlots}/${leaseResult.result.maxSlots} slots in use`,
        task.id,
      )
      await sleep(Math.min(480, leaseResult.result.retryAfterMs))
      leaseResult = cp.acquireConcurrencyLease(taskPlan.concurrencyTag!, 1)
    }

    leaseAcquired = leaseResult.result.kind === 'acquired'
    const startRes = cp.proposeTaskState(task.id, makeRunState('running', { timestampMs: Date.now() }), {
      cachedResultRef: cacheRef,
      leaseCheck: leaseResult.result,
    })

    if (!startRes.ok) {
      if (leaseAcquired && taskPlan.concurrencyTag) cp.releaseConcurrencyLease(taskPlan.concurrencyTag, 1)
      cp.appendLog(runId, 'WARN', taskPlan.name, startRes.error || 'Task aborted by RulePipeline', task.id)
      task.durationMs = 45
      return
    }

    if (startRes.evaluation?.decision.kind === 'reject' && startRes.entityState?.stateType === 'completed') {
      if (leaseAcquired && taskPlan.concurrencyTag) cp.releaseConcurrencyLease(taskPlan.concurrencyTag, 1)
      task.offsetMs = Date.now() - startMs
      task.durationMs = 35
      cp.appendLog(runId, 'INFO', taskPlan.name, `CacheLookupRule hit -> ${cacheRef}`, task.id)
      return
    }

    task.offsetMs = Date.now() - startMs

    if (injectFailure.value && taskPlan.transientFailFirstAttempt && taskPlan.retryPolicy) {
      await sleep(Math.round(taskPlan.durationMs * 0.45))
      const failRes = cp.proposeTaskState(
        task.id,
        makeRunState('failed', { message: 'transient upstream timeout', timestampMs: Date.now() }),
        { retryPolicy: taskPlan.retryPolicy },
      )
      const delayMs =
        failRes.entityState?.details.retry_delay_ms &&
        typeof failRes.entityState.details.retry_delay_ms === 'number'
          ? failRes.entityState.details.retry_delay_ms
          : 260
      cp.appendLog(
        runId,
        'WARN',
        taskPlan.name,
        `Attempt 1 failed; RetryPolicyRule transitioned to AwaitingRetry (backoff ${delayMs}ms)`,
        task.id,
      )
      await sleep(delayMs)
      if (!cancelRequested.value) {
        cp.proposeTaskState(task.id, makeRunState('running', { timestampMs: Date.now() }))
      }
    }

    const remaining = taskPlan.durationMs
    const steps = Math.max(2, Math.ceil(remaining / 120))
    for (let i = 0; i < steps; i++) {
      if (cancelRequested.value) break
      await sleep(Math.round(remaining / steps))
    }

    if (leaseAcquired && taskPlan.concurrencyTag) {
      cp.releaseConcurrencyLease(taskPlan.concurrencyTag, 1)
    }

    task.durationMs = Math.max(60, Date.now() - startMs - task.offsetMs)

    if (cancelRequested.value) {
      cp.proposeTaskState(task.id, makeRunState('cancelled', { message: 'parent flow cancelled', timestampMs: Date.now() }))
      cp.appendLog(runId, 'WARN', taskPlan.name, 'Task cancelled after parent cancellation signal', task.id)
      return
    }

    cp.proposeTaskState(task.id, makeRunState('completed', { timestampMs: Date.now() }))
    cp.appendLog(runId, 'INFO', taskPlan.name, `Completed in ${task.durationMs}ms (attempt #${task.attempt})`, task.id)
  }

  // Group tasks by lane so parallel DAG siblings execute concurrently!
  const lanes = new Map<number, typeof scenario.tasks[number][]>()
  for (const plan of scenario.tasks) {
    if (!lanes.has(plan.lane)) lanes.set(plan.lane, [])
    lanes.get(plan.lane)!.push(plan)
  }
  const orderedLanes = [...lanes.keys()].sort((a, b) => a - b)

  for (const lane of orderedLanes) {
    const plans = lanes.get(lane) ?? []
    const offset = Date.now() - startMs
    await Promise.all(plans.map((p) => runTaskPlan(p, offset)))
  }

  if (!cancelRequested.value) {
    cp.proposeFlowState(runId, makeRunState('completed', { message: 'All tasks succeeded', timestampMs: Date.now() }))
    const totalMs = Date.now() - startMs
    // M7: Publish visual Artifacts when flow completes
    cp.createArtifact({
      key: `${scenario.key}-summary`,
      kind: 'markdown',
      flowRunId: runId,
      description: 'Auto-published flow summary',
      data: {
        markdown: `### ${scenario.key} Completed\n- Total elapsed: **${totalMs} ms**\n- Tasks executed: **${scenario.tasks.length}**`,
      },
    })
    cp.createArtifact({
      key: `${scenario.key}-progress`,
      kind: 'progress',
      flowRunId: runId,
      description: 'Final completion ratio',
      data: { progress: 100 },
    })
    if (scenario.key === 'daily-etl') {
      cp.createArtifact({
        key: 'regional-revenue',
        kind: 'table',
        flowRunId: runId,
        description: 'Order aggregation by region',
        data: {
          rows: [
            { region: 'us-east-1', orders: 210, revenue_usd: '$48,210' },
            { region: 'eu-west-1', orders: 165, revenue_usd: '$36,940' },
            { region: 'ap-east-1', orders: 125, revenue_usd: '$29,480' },
          ],
        },
      })
    }
    cp.appendLog(runId, 'INFO', 'rustflow-server', `Flow run ${runId} reached Completed; artifacts emitted`)
  }

  simRunning.value = false
  activeSimRunId.value = null
}

function sendSandboxWebhook() {
  let payload: Record<string, unknown> = {}
  try {
    const parsed = JSON.parse(webhookPayloadText.value)
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      payload = parsed as Record<string, unknown>
    }
  } catch {
    webhookFeedback.value = isZh.value ? 'JSON 负载格式无效' : 'Invalid JSON payload'
    return
  }
  const slug = webhookSlug.value.trim() || 'deploy-trigger'
  const outcome = cp.ingestWebhook(slug, payload)
  if (outcome.firedAutomations.length > 0) {
    const first = outcome.firedAutomations[0]
    if (first.triggeredFlowRunId) {
      inspectedRunId.value = first.triggeredFlowRunId
    }
    webhookFeedback.value = isZh.value
      ? `202 Accepted · 触发自动化「${first.name}」并自动创建运行 ${first.triggeredFlowRunId ?? ''}`
      : `202 Accepted · Fired "${first.name}" and triggered run ${first.triggeredFlowRunId ?? ''}`
    toast(webhookFeedback.value)
  } else {
    webhookFeedback.value = isZh.value
      ? `202 Accepted · 已写入 rustflow.webhook.${slug}（滑窗计数 ${reactiveBucket.value.count}/${reactiveBucket.value.threshold}）`
      : `202 Accepted · Persisted rustflow.webhook.${slug} (bucket ${reactiveBucket.value.count}/${reactiveBucket.value.threshold})`
  }
}

function startSlaWatchdog() {
  const id = `run-sla-${slaSeq.value++}`
  slaResourceId.value = id
  cp.armProactiveWatchdog(id, 4000)
  toast(isZh.value ? `已为 ${id} 启动 4s Proactive SLA 监控` : `Armed 4s Proactive SLA watchdog for ${id}`)
}

function completeSlaFlow(resourceId: string) {
  const count = cp.disarmProactiveWatchdog(resourceId)
  toast(
    isZh.value
      ? `已收到 completed 事件，撤防 ${count} 个定时器`
      : `Disarmed ${count} timer(s) on flow-run.completed`,
  )
}

function timerRemainingMs(deadlineMs: number): number {
  return Math.max(0, deadlineMs - tickNow.value)
}

function jumpToRun(runId: string) {
  if (cp.flowRuns.some((r) => r.id === runId)) {
    inspectedRunId.value = runId
    activeTab.value = 'simulator'
  }
}

// Tab 5: Blocks, RBAC, Workspaces & Audit handlers
function saveSandboxBlock() {
  let parsed: Record<string, unknown>
  try {
    const raw = JSON.parse(blockDataText.value)
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
      blockFeedback.value = { ok: false, text: 'Block data must be a JSON object' }
      return
    }
    parsed = raw as Record<string, unknown>
  } catch (err) {
    blockFeedback.value = { ok: false, text: `Invalid JSON: ${err instanceof Error ? err.message : String(err)}` }
    return
  }

  const resp = cp.handleHttpRequest('POST', '/api/v1/blocks', {
    block_type_slug: selectedBlockTypeSlug.value,
    name: blockNameInput.value,
    description: blockDescInput.value,
    data: parsed,
  })
  if (resp.status >= 400) {
    const errText = (resp.body as { error?: string })?.error ?? `HTTP ${resp.status}`
    blockFeedback.value = { ok: false, text: `HTTP ${resp.status}: ${errText}` }
    toast(`HTTP ${resp.status}: ${errText}`)
    return
  }
  blockFeedback.value = {
    ok: true,
    text: `HTTP ${resp.status}: saved ${selectedBlockTypeSlug.value}/${blockNameInput.value} (secret_fields masked)`,
  }
  toast(blockFeedback.value.text)
}

function revealSandboxBlock(slug: string, name: string) {
  const resp = cp.handleHttpRequest('GET', `/api/v1/blocks/${encodeURIComponent(slug)}/${encodeURIComponent(name)}`)
  revealedBlockJson.value = JSON.stringify(resp.body, null, 2)
}

function deleteSandboxBlock(slug: string, name: string) {
  const resp = cp.handleHttpRequest('DELETE', `/api/v1/blocks/${encodeURIComponent(slug)}/${encodeURIComponent(name)}`)
  if (resp.status >= 400) {
    const errText = (resp.body as { error?: string })?.error ?? `HTTP ${resp.status}`
    blockFeedback.value = { ok: false, text: `HTTP ${resp.status}: ${errText}` }
    return
  }
  blockFeedback.value = { ok: true, text: `HTTP ${resp.status}: deleted ${slug}/${name}` }
}

function updatePrincipal(role: Role, workspace: string) {
  cp.setPrincipal(role, workspace)
  govFeedback.value = { ok: true, text: `Active principal: ${cp.activePrincipal.actor} (${role}) @ ${cp.activePrincipal.workspace}` }
}

function toggleRbac(enabled: boolean) {
  cp.setRbacEnforced(enabled)
  cp.setPrincipal(cp.activePrincipal.role, cp.activePrincipal.workspace)
  govFeedback.value = {
    ok: true,
    text: enabled ? 'RBAC enforced (viewer=read, operator=write, admin=governance)' : 'Open-admin local mode enabled',
  }
}

function issueSandboxKey() {
  const resp = cp.handleHttpRequest('POST', '/api/v1/auth/keys', {
    name: newKeyName.value,
    role: newKeyRole.value,
    workspace: cp.activePrincipal.workspace,
  })
  if (resp.status >= 400) {
    const errText = (resp.body as { error?: string })?.error ?? `HTTP ${resp.status}`
    govFeedback.value = { ok: false, text: `HTTP ${resp.status}: ${errText}` }
    return
  }
  const key = (resp.body as { api_key: string }).api_key
  issuedKeyBanner.value = key
  govFeedback.value = { ok: true, text: `HTTP 201: issued key ${key.slice(0, 8)}... (shown once)` }
}

function revokeSandboxKey(id: string) {
  const resp = cp.handleHttpRequest('DELETE', `/api/v1/auth/keys/${encodeURIComponent(id)}`)
  if (resp.status >= 400) {
    govFeedback.value = { ok: false, text: `HTTP ${resp.status}: ${(resp.body as { error?: string })?.error}` }
    return
  }
  govFeedback.value = { ok: true, text: `HTTP 200: revoked ${id}` }
}

function createSandboxWorkspace() {
  const resp = cp.handleHttpRequest('POST', '/api/v1/workspaces', {
    name: newWorkspaceName.value,
    description: newWorkspaceDesc.value,
  })
  if (resp.status >= 400) {
    govFeedback.value = { ok: false, text: `HTTP ${resp.status}: ${(resp.body as { error?: string })?.error}` }
    return
  }
  govFeedback.value = { ok: true, text: `HTTP 200: upserted workspace ${newWorkspaceName.value}` }
}

function deleteSandboxWorkspace(name: string) {
  const resp = cp.handleHttpRequest('DELETE', `/api/v1/workspaces/${encodeURIComponent(name)}`)
  if (resp.status >= 400) {
    govFeedback.value = { ok: false, text: `HTTP ${resp.status}: ${(resp.body as { error?: string })?.error}` }
    return
  }
  govFeedback.value = { ok: true, text: `HTTP 200: deleted workspace ${name}` }
}

function tableColumns(rows: unknown): string[] {
  if (!Array.isArray(rows) || rows.length === 0 || typeof rows[0] !== 'object' || rows[0] === null) return []
  return Object.keys(rows[0] as Record<string, unknown>)
}

onMounted(() => {
  ticker = setInterval(() => {
    const now = Date.now()
    tickNow.value = now
    const fired = cp.checkProactiveTimers(now)
    if (fired.length > 0) {
      toast(
        isZh.value
          ? `Proactive SLA 超时触发：${fired[0].resourceId}`
          : `Proactive SLA breached for ${fired[0].resourceId}`,
      )
    }
  }, 150)
})

onUnmounted(() => {
  if (ticker) clearInterval(ticker)
  clearSimTimers()
})
</script>

<template>
  <div class="rf-page-shell demo-root">
    <!-- Intro Banner -->
    <header class="demo-hero rf-card">
      <div class="demo-hero-copy">
        <div class="demo-badges">
          <span class="rf-badge rf-badge-brand">{{ isZh ? '纯浏览器交互沙盒 · M0–M7' : 'In-Browser Sandbox · M0–M7' }}</span>
          <span class="rf-badge rf-badge-ok">{{ isZh ? '零后端 · 实时执行' : 'Zero Backend · Live Engine' }}</span>
        </div>
        <h1>{{ isZh ? 'rustflow 在线交互 Demo' : 'rustflow Interactive Demo' }}</h1>
        <p>
          <template v-if="isZh">
            完整覆盖 <code>RulePipeline</code>（5 条纯规则）、M6 <code>slot_decay_per_second</code> 衰减与 JSON Schema 校验，以及最新
            <strong>M7</strong> 的 <strong>Task DAG 拓扑图</strong>、<strong>Artifacts 产出物</strong>、<strong>强类型加密 Blocks</strong> 和
            <strong>RBAC / Workspaces / 审计日志</strong>。
          </template>
          <template v-else>
            Covers <code>RulePipeline</code> (all 5 rules), M6 <code>slot_decay_per_second</code> decay &amp; JSON Schema validation, plus the latest
            <strong>M7</strong> additions: <strong>Task DAG topology</strong>, <strong>Artifacts</strong>,
            <strong>typed encrypted Blocks</strong>, and <strong>RBAC / Workspaces / Audit Logs</strong>.
          </template>
        </p>
      </div>
      <div class="demo-hero-actions">
        <button type="button" class="rf-btn" @click="resetSandbox">
          {{ isZh ? '重置沙盒' : 'Reset Sandbox' }}
        </button>
        <a :href="withBase(`${prefix}/guide/quickstart`)" class="rf-btn rf-btn-primary">
          {{ isZh ? '本地运行原生 Rust 二进制 →' : 'Run Native Binary Locally →' }}
        </a>
      </div>
    </header>

    <!-- Toast -->
    <div v-if="statusToast" class="demo-toast" role="status">{{ statusToast }}</div>

    <!-- Live KPI Bar -->
    <section class="demo-kpi-bar">
      <div class="demo-kpi rf-card">
        <span class="demo-kpi-k">{{ isZh ? 'Flow 运行总数' : 'Flow Runs' }}</span>
        <span class="demo-kpi-v rf-tnum">{{ cp.counters.flowRunsCreated }}</span>
        <span class="demo-kpi-s">{{ cp.counters.flowRunsCompleted }} completed · {{ cp.counters.flowRunsCancelled }} cancelled</span>
      </div>
      <div class="demo-kpi rf-card">
        <span class="demo-kpi-k">{{ isZh ? 'Artifacts 产出物' : 'Artifacts' }}</span>
        <span class="demo-kpi-v rf-tnum">{{ cp.artifacts.length }}</span>
        <span class="demo-kpi-s">{{ savedBlocks.length }} blocks · {{ workspaceList.length }} workspaces</span>
      </div>
      <div class="demo-kpi rf-card">
        <span class="demo-kpi-k">gpu-pool {{ isZh ? '并发槽位' : 'Slots' }}</span>
        <span class="demo-kpi-v rf-tnum">{{ liveGpuLimit.active.toFixed(1) }} / {{ liveGpuLimit.max }}</span>
        <span class="demo-kpi-s">decay {{ liveGpuLimit.decay }}/s</span>
      </div>
      <div class="demo-kpi rf-card">
        <span class="demo-kpi-k">{{ isZh ? '已落库事件' : 'Events Ingested' }}</span>
        <span class="demo-kpi-v rf-tnum">{{ cp.counters.eventsIngested }}</span>
        <span class="demo-kpi-s">{{ cp.counters.webhookRequests }} webhooks</span>
      </div>
      <div class="demo-kpi rf-card">
        <span class="demo-kpi-k">{{ isZh ? '自动化 / 审计' : 'Automations / Audit' }}</span>
        <span class="demo-kpi-v rf-tnum">{{ cp.counters.automationsTriggered }} / {{ cp.auditLogs.length }}</span>
        <span class="demo-kpi-s">{{ cp.rbacEnforced ? cp.activePrincipal.role : 'open_admin' }}</span>
      </div>
    </section>

    <!-- Primary Tabs -->
    <nav class="demo-tabs" role="tablist">
      <button type="button" role="tab" :aria-selected="activeTab === 'simulator'" class="demo-tab" :class="{ active: activeTab === 'simulator' }" @click="activeTab = 'simulator'">
        {{ isZh ? '1. 模拟器与甘特 / DAG' : '1. Simulator & Gantt / DAG' }}
      </button>
      <button type="button" role="tab" :aria-selected="activeTab === 'automations'" class="demo-tab" :class="{ active: activeTab === 'automations' }" @click="activeTab = 'automations'">
        {{ isZh ? '2. 自动化与 Webhook' : '2. Automations & Webhooks' }}
      </button>
      <button type="button" role="tab" :aria-selected="activeTab === 'events'" class="demo-tab" :class="{ active: activeTab === 'events' }" @click="activeTab = 'events'">
        {{ isZh ? '3. 事件流与 /metrics' : '3. Events & /metrics' }}
      </button>
      <button type="button" role="tab" :aria-selected="activeTab === 'api'" class="demo-tab" :class="{ active: activeTab === 'api' }" @click="activeTab = 'api'">
        {{ isZh ? '4. REST API 调试器' : '4. REST API Explorer' }}
      </button>
      <button type="button" role="tab" :aria-selected="activeTab === 'governance'" class="demo-tab" :class="{ active: activeTab === 'governance' }" @click="activeTab = 'governance'">
        {{ isZh ? '5. Blocks、RBAC 与审计 (M7)' : '5. Blocks, RBAC & Audit (M7)' }}
      </button>
    </nav>

    <!-- TAB 1: WORKFLOW SIMULATOR & GANTT / DAG -->
    <section v-if="activeTab === 'simulator'" class="sim-layout">
      <div class="sim-controls rf-card">
        <div class="panel-head">
          <h3>{{ isZh ? '场景与控制参数' : 'Scenario & Controls' }}</h3>
          <span class="rf-badge rf-badge-info">{{ isZh ? currentScenario.badge.zh : currentScenario.badge.en }}</span>
        </div>

        <div class="scenario-list">
          <button
            v-for="sc in SCENARIO_PRESETS"
            :key="sc.key"
            type="button"
            class="scenario-item"
            :class="{ active: sc.key === selectedScenarioKey }"
            @click="selectedScenarioKey = sc.key"
          >
            <strong>{{ isZh ? sc.title.zh : sc.title.en }}</strong>
            <span>{{ isZh ? sc.badge.zh : sc.badge.en }}</span>
          </button>
        </div>

        <p class="scenario-desc">{{ isZh ? currentScenario.summary.zh : currentScenario.summary.en }}</p>

        <div class="control-actions">
          <button type="button" class="rf-btn rf-btn-primary" :disabled="simRunning" @click="runScenarioSimulation">
            {{ simRunning ? (isZh ? '执行中…' : 'Running…') : (isZh ? '▶ 运行 Flow' : '▶ Run Flow') }}
          </button>
          <button type="button" class="rf-btn rf-btn-danger" :disabled="!simRunning" @click="cancelActiveFlow">
            {{ isZh ? '取消运行中 Flow' : 'Cancel Active Flow' }}
          </button>
        </div>

        <div class="toggles-box">
          <label class="toggle-row">
            <input v-model="injectFailure" type="checkbox" />
            <span>{{ isZh ? '注入首次临时故障（触发 RetryPolicyRule）' : 'Inject Transient Failure (Retry)' }}</span>
          </label>
          <label class="toggle-row">
            <input v-model="enableCacheHit" type="checkbox" />
            <span>{{ isZh ? '启用缓存命中（触发 CacheLookupRule）' : 'Enable Cache Hit' }}</span>
          </label>
        </div>

        <div class="inline-fields">
          <label class="field">
            <span>gpu-pool max_slots</span>
            <input v-model.number="maxSlotsInput" type="number" min="1" max="8" class="rf-input" @change="applyConcurrencyConfig" />
          </label>
          <label class="field">
            <span>slot_decay_per_second</span>
            <input v-model.number="decayInput" type="number" min="0" max="4" step="0.25" class="rf-input" @change="applyConcurrencyConfig" />
          </label>
        </div>

        <label class="field">
          <span>{{ isZh ? '部署冲突策略 (collision_strategy)' : 'Deployment collision_strategy' }}</span>
          <select v-model="collisionStrategyInput" class="rf-input">
            <option value="enqueue">enqueue</option>
            <option value="cancel_new">cancel_new</option>
            <option value="cancel_old">cancel_old</option>
          </select>
        </label>

        <label class="field">
          <span>{{ isZh ? 'JSON 参数（实时 Schema 校验）' : 'JSON Parameters (Live Schema Validation)' }}</span>
          <textarea v-model="paramsText" rows="4" class="rf-input rf-mono" />
        </label>
        <ul v-if="paramsError.length > 0" class="error-list">
          <li v-for="err in paramsError" :key="err">{{ err }}</li>
        </ul>
        <div v-else class="schema-ok">
          {{ isZh ? '✓ JSON Schema 校验通过' : '✓ JSON Schema valid' }}
        </div>

        <div class="history-box">
          <div class="history-title">{{ isZh ? '运行历史（点击切换检查）' : 'Run History (click to inspect)' }}</div>
          <div class="history-list">
            <button
              v-for="run in cp.flowRuns.slice(0, 8)"
              :key="run.id"
              type="button"
              class="history-row"
              :class="{ active: run.id === inspectedRun?.id }"
              @click="inspectedRunId = run.id"
            >
              <span class="rf-mono truncate">{{ run.name }}</span>
              <span class="rf-badge" :class="formatState(run.state.stateType).badgeClass">
                {{ formatState(run.state.stateType).label }}
              </span>
            </button>
          </div>
        </div>
      </div>

      <div class="sim-inspector rf-card">
        <div v-if="inspectedRun" class="inspector-head">
          <div>
            <div class="inspector-title-row">
              <h3>{{ inspectedRun.name }}</h3>
              <span class="rf-badge" :class="formatState(inspectedRun.state.stateType).badgeClass">
                {{ formatState(inspectedRun.state.stateType).label }}
              </span>
              <span class="rf-badge rf-badge-neutral rf-mono">v{{ inspectedRun.version }}</span>
            </div>
            <div class="inspector-meta rf-mono">
              {{ inspectedRun.id }} · {{ inspectedRun.flowLabel }}
            </div>
          </div>
          <span class="inspector-msg">{{ inspectedRun.state.message }}</span>
        </div>

        <!-- Gantt / DAG Panel -->
        <div class="gantt-panel">
          <div class="panel-head">
            <h4>
              {{ taskViewMode === 'gantt'
                ? (isZh ? '任务甘特执行时间线' : 'Task Gantt Execution Timeline')
                : (isZh ? '任务 DAG 拓扑图 (M7)' : 'Task DAG Topology (M7)') }}
            </h4>
            <div class="view-toggle">
              <button type="button" class="rf-btn rf-btn-sm" :class="{ 'rf-btn-primary': taskViewMode === 'gantt' }" @click="taskViewMode = 'gantt'">
                Gantt
              </button>
              <button type="button" class="rf-btn rf-btn-sm" :class="{ 'rf-btn-primary': taskViewMode === 'dag' }" @click="taskViewMode = 'dag'">
                DAG
              </button>
            </div>
          </div>

          <div v-if="inspectedTasks.length === 0" class="empty-box">
            {{ isZh ? '当前 Flow Run 尚未产生任务记录。' : 'No task runs recorded yet for this flow run.' }}
          </div>

          <div v-else-if="taskViewMode === 'gantt'" class="gantt-rows">
            <div v-for="task in inspectedTasks" :key="task.id" class="gantt-row">
              <div class="gantt-label">
                <span class="rf-mono">{{ task.name }}</span>
                <span class="gantt-tags">
                  <span v-if="task.attempt > 1" class="rf-badge rf-badge-warn">×{{ task.attempt }}</span>
                  <span v-if="task.tags.includes('cached')" class="rf-badge rf-badge-info">cached</span>
                  <span v-if="task.tags.includes('awaiting_slot')" class="rf-badge rf-badge-warn">slot wait</span>
                  <span v-if="task.tags.includes('aborted')" class="rf-badge rf-badge-bad">aborted</span>
                </span>
              </div>
              <div class="gantt-track">
                <div
                  class="gantt-bar"
                  :style="{
                    left: `${Math.min(94, (task.offsetMs / ganttTotalMs) * 100)}%`,
                    width: `${Math.max(4, (Math.max(task.durationMs, 30) / ganttTotalMs) * 100)}%`,
                    background: formatState(task.state.stateType).color,
                  }"
                >
                  <span class="gantt-bar-text rf-mono">
                    {{ task.durationMs > 0 ? `${task.durationMs}ms` : formatState(task.state.stateType).label }}
                  </span>
                </div>
              </div>
            </div>
          </div>

          <div v-else class="dag-wrap">
            <svg :viewBox="`0 0 ${dagLayout.width} ${dagLayout.height}`" :width="dagLayout.width" :height="dagLayout.height" class="dag-svg">
              <defs>
                <marker id="dagArrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
                  <path d="M 0 1.5 L 8.5 5 L 0 8.5 z" fill="#64748b" />
                </marker>
              </defs>
              <path
                v-for="edge in dagLayout.edges"
                :key="edge.key"
                :d="edge.d"
                fill="none"
                stroke="#64748b"
                stroke-width="2"
                marker-end="url(#dagArrow)"
              />
              <g v-for="node in dagLayout.nodes" :key="node.task.id" :transform="`translate(${node.x}, ${node.y})`">
                <rect
                  :width="node.w"
                  :height="node.h"
                  rx="9"
                  fill="#101725"
                  :stroke="formatState(node.task.state.stateType).color"
                  stroke-width="2"
                />
                <circle cx="14" cy="19" r="4.5" :fill="formatState(node.task.state.stateType).color" />
                <text x="25" y="23" fill="#eef3fb" font-size="11.5" font-weight="700" font-family="ui-monospace, monospace">
                  {{ node.task.name.length > 18 ? `${node.task.name.slice(0, 17)}…` : node.task.name }}
                </text>
                <text x="14" y="42" fill="#9bb0ca" font-size="10.5" font-family="ui-monospace, monospace">
                  {{ formatState(node.task.state.stateType).label }} · {{ node.task.durationMs > 0 ? `${node.task.durationMs}ms` : '…' }}{{ node.task.attempt > 1 ? ` · ×${node.task.attempt}` : '' }}{{ node.task.tags.includes('cached') ? ' · cache' : '' }}
                </text>
              </g>
            </svg>
          </div>
        </div>

        <!-- Inspector Sub-Tabs -->
        <div class="subtabs">
          <button type="button" class="subtab" :class="{ active: activeSubTab === 'trace' }" @click="activeSubTab = 'trace'">
            {{ isZh ? 'RulePipeline 评估追踪' : 'RulePipeline Trace' }} ({{ inspectedTransitions.length }})
          </button>
          <button type="button" class="subtab" :class="{ active: activeSubTab === 'artifacts' }" @click="activeSubTab = 'artifacts'">
            Artifacts ({{ inspectedArtifacts.length }})
          </button>
          <button type="button" class="subtab" :class="{ active: activeSubTab === 'logs' }" @click="activeSubTab = 'logs'">
            {{ isZh ? '结构化日志' : 'Structured Logs' }} ({{ inspectedLogs.length }})
          </button>
          <button type="button" class="subtab" :class="{ active: activeSubTab === 'transitions' }" @click="activeSubTab = 'transitions'">
            {{ isZh ? '状态迁移审计' : 'Transitions Audit' }}
          </button>
        </div>

        <div v-if="activeSubTab === 'trace'" class="trace-list">
          <div v-for="tr in inspectedTransitions.slice().reverse()" :key="tr.id" class="trace-card">
            <div class="trace-card-head">
              <span class="rf-mono strong">{{ tr.entityName }}</span>
              <span class="rf-mono muted">{{ tr.fromState }} → {{ tr.toState }} (v{{ tr.versionAfter }})</span>
              <span
                class="rf-badge"
                :class="
                  tr.decisionKind === 'accept'
                    ? 'rf-badge-ok'
                    : tr.decisionKind === 'reject'
                      ? 'rf-badge-info'
                      : tr.decisionKind === 'delay'
                        ? 'rf-badge-warn'
                        : 'rf-badge-bad'
                "
              >
                {{ tr.decisionKind }}
              </span>
            </div>
            <div class="trace-reason">{{ tr.reason }}</div>
            <div class="trace-rules">
              <span v-for="r in tr.ruleTrace" :key="r.ruleName" class="rule-pill rf-mono" :class="`verdict-${r.verdict}`" :title="r.reason || r.verdict">
                {{ r.ruleName }}: {{ r.verdict }}
              </span>
            </div>
          </div>
        </div>

        <div v-else-if="activeSubTab === 'artifacts'" class="artifacts-list">
          <div v-if="inspectedArtifacts.length === 0" class="empty-box">
            {{ isZh ? '当前运行尚无 Artifacts，运行任意场景完成后会自动生成。' : 'No artifacts yet. Run any scenario to auto-emit visual artifacts.' }}
          </div>
          <article v-for="art in inspectedArtifacts" :key="art.id" class="artifact-card">
            <div class="trace-card-head">
              <span class="rf-badge rf-badge-info rf-mono">{{ art.kind }}</span>
              <span class="rf-mono strong">{{ art.key || art.id }}</span>
              <span class="muted">{{ art.description }}</span>
            </div>
            <pre v-if="art.kind === 'markdown'" class="artifact-md rf-mono">{{ art.data.markdown }}</pre>
            <div v-else-if="art.kind === 'table'" class="audit-table-wrap">
              <table class="rf-table">
                <thead>
                  <tr>
                    <th v-for="col in tableColumns(art.data.rows)" :key="col">{{ col }}</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="(row, rIdx) in (art.data.rows as Array<Record<string, unknown>>)" :key="rIdx">
                    <td v-for="col in tableColumns(art.data.rows)" :key="col" class="rf-mono">{{ row[col] }}</td>
                  </tr>
                </tbody>
              </table>
            </div>
            <div v-else-if="art.kind === 'progress'" class="progress-row">
              <div class="meter-track" style="flex: 1">
                <div class="meter-fill" style="background: #10b981" :style="{ width: `${Number(art.data.progress ?? 0)}%` }" />
              </div>
              <span class="rf-mono strong">{{ art.data.progress }}%</span>
            </div>
            <div v-else-if="art.kind === 'link'">
              <a
                v-if="/^https?:\/\//i.test(String(art.data.link ?? '').trim())"
                :href="String(art.data.link).trim()"
                target="_blank"
                rel="noopener noreferrer"
                class="jump-link rf-mono"
              >
                {{ art.data.link_text || art.data.link }} ↗
              </a>
              <span v-else class="rf-mono muted">{{ art.data.link_text || art.data.link }}</span>
            </div>
            <pre v-else class="log-console rf-mono" style="min-height: auto">{{ JSON.stringify(art.data, null, 2) }}</pre>
          </article>
        </div>

        <div v-else-if="activeSubTab === 'logs'" class="logs-panel">
          <div class="logs-toolbar">
            <select v-model="logLevelFilter" class="rf-input" style="max-width: 120px">
              <option value="ALL">ALL</option>
              <option value="INFO">INFO</option>
              <option value="WARN">WARN</option>
              <option value="ERROR">ERROR</option>
            </select>
            <input v-model="logSearch" type="search" class="rf-input" :placeholder="isZh ? '过滤日志内容…' : 'Filter log messages…'" />
          </div>
          <pre class="log-console rf-mono"><template v-for="log in inspectedLogs" :key="log.id"><span class="log-line" :class="`lvl-${log.level.toLowerCase()}`">[{{ formatTime(log.timestampMs) }}] {{ log.level.padEnd(5) }} {{ log.logger }} — {{ log.message }}
</span></template><span v-if="inspectedLogs.length === 0" class="muted">{{ isZh ? '无匹配日志。' : 'No matching log entries.' }}</span></pre>
        </div>

        <div v-else class="audit-table-wrap">
          <table class="rf-table">
            <thead>
              <tr>
                <th>Time</th>
                <th>Entity</th>
                <th>Transition</th>
                <th>Decision</th>
                <th>Ver</th>
                <th>Reason</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="tr in inspectedTransitions" :key="tr.id">
                <td class="rf-mono">{{ formatTime(tr.timestampMs) }}</td>
                <td class="rf-mono">{{ tr.entityName }}</td>
                <td class="rf-mono">{{ tr.fromState }} → {{ tr.toState }}</td>
                <td class="rf-mono">{{ tr.decisionKind }}</td>
                <td class="rf-mono">v{{ tr.versionAfter }}</td>
                <td>{{ tr.reason }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
    </section>

    <!-- TAB 2: AUTOMATIONS & WEBHOOKS -->
    <section v-else-if="activeTab === 'automations'" class="auto-grid">
      <div class="auto-card rf-card">
        <div class="panel-head">
          <h3>{{ isZh ? 'Reactive 滑窗自动化规则' : 'Reactive Sliding-Window Rule' }}</h3>
          <span class="rf-badge rf-badge-brand">threshold: {{ reactiveBucket.threshold }} / 60s</span>
        </div>
        <p class="muted-copy">
          {{ isZh
            ? '连续发送 2 次匹配 rustflow.webhook.deploy-trigger 的 Webhook 请求，滑窗计数器满额后将自动触发 analytics/daily-etl 部署。'
            : 'Send 2 webhooks matching rustflow.webhook.deploy-trigger within 60s to reach threshold and automatically trigger analytics/daily-etl.' }}
        </p>

        <div class="bucket-meter">
          <div class="bucket-meter-head">
            <span class="rf-mono">rustflow.webhook.deploy-trigger</span>
            <strong class="rf-tnum">{{ reactiveBucket.count }} / {{ reactiveBucket.threshold }}</strong>
          </div>
          <div class="meter-track">
            <div class="meter-fill" :style="{ width: `${Math.min(100, (reactiveBucket.count / reactiveBucket.threshold) * 100)}%` }" />
          </div>
          <div class="meter-sub">{{ isZh ? '累计触发次数' : 'Total fires' }}: {{ reactiveRule?.fireCount ?? 0 }}</div>
        </div>

        <label class="field">
          <span>Webhook Slug (<code>POST /webhooks/{slug}</code>)</span>
          <input v-model="webhookSlug" type="text" class="rf-input rf-mono" />
        </label>
        <label class="field">
          <span>JSON Payload</span>
          <textarea v-model="webhookPayloadText" rows="4" class="rf-input rf-mono" />
        </label>
        <div class="control-actions">
          <button type="button" class="rf-btn rf-btn-primary" @click="sendSandboxWebhook">
            {{ isZh ? '发送 Webhook' : 'Send Webhook' }}
          </button>
        </div>
        <div v-if="webhookFeedback" class="feedback-pill rf-mono">{{ webhookFeedback }}</div>
      </div>

      <div class="auto-card rf-card">
        <div class="panel-head">
          <h3>{{ isZh ? 'Proactive SLA 定时器 (DelayQueue)' : 'Proactive SLA Watchdog (DelayQueue)' }}</h3>
          <span class="rf-badge rf-badge-warn">window: 4s</span>
        </div>
        <p class="muted-copy">
          {{ isZh
            ? '启动监控后开始 4 秒倒计时：在归零前点击「发送 completed 事件」可撤防定时器；放任归零则立即触发 SLA 超时告警。'
            : 'Starts a 4-second SLA countdown. Emit flow-run.completed before it hits 0s to disarm cleanly, or let it expire to fire an SLA breach alert.' }}
        </p>

        <div class="control-actions">
          <button type="button" class="rf-btn rf-btn-primary" @click="startSlaWatchdog">
            {{ isZh ? '启动监控 Flow (4s SLA)' : 'Start Monitored Flow (4s SLA)' }}
          </button>
          <span class="rf-badge rf-badge-neutral rf-mono">{{ isZh ? '累计告警' : 'Breaches' }}: {{ proactiveRule?.fireCount ?? 0 }}</span>
        </div>

        <div v-if="latestProactiveTimers.length === 0" class="empty-box">
          {{ isZh ? '尚未启动 SLA 定时器。' : 'No SLA watchdogs armed yet.' }}
        </div>
        <div v-else class="timer-list">
          <div v-for="timer in latestProactiveTimers" :key="timer.id" class="timer-card">
            <div class="timer-head">
              <span class="rf-mono strong">{{ timer.resourceId }}</span>
              <span class="rf-badge" :class="timer.status === 'armed' ? 'rf-badge-warn' : timer.status === 'disarmed' ? 'rf-badge-ok' : 'rf-badge-bad'">
                {{ timer.status }}
              </span>
            </div>
            <div v-if="timer.status === 'armed'" class="timer-armed-row">
              <div class="meter-track" style="flex: 1">
                <div
                  class="meter-fill warn"
                  :style="{
                    width: `${Math.max(0, Math.min(100, (timerRemainingMs(timer.deadlineMs) / (timer.deadlineMs - timer.armedAtMs)) * 100))}%`,
                  }"
                />
              </div>
              <span class="rf-mono rf-tnum">{{ (timerRemainingMs(timer.deadlineMs) / 1000).toFixed(1) }}s</span>
              <button type="button" class="rf-btn rf-btn-sm" @click="completeSlaFlow(timer.resourceId)">
                {{ isZh ? '发送 completed' : 'Emit completed' }}
              </button>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- TAB 3: EVENT STREAM & PROMETHEUS METRICS -->
    <section v-else-if="activeTab === 'events'" class="events-grid">
      <div class="rf-card panel-pad">
        <div class="panel-head">
          <h3>{{ isZh ? '实时领域事件流 (SSE)' : 'Live Domain Event Stream (SSE)' }}</h3>
          <input v-model="eventPrefixFilter" type="search" class="rf-input rf-mono" style="max-width: 240px" placeholder="name_prefix filter…" />
        </div>
        <div class="event-list">
          <div v-for="evt in filteredEvents.slice(0, 40)" :key="evt.id" class="event-row">
            <div class="event-head">
              <span class="rf-mono strong">{{ evt.name }}</span>
              <span class="rf-mono muted">{{ formatTime(evt.occurredAtMs) }}</span>
            </div>
            <div class="event-meta">
              <span class="rf-badge rf-badge-neutral rf-mono">{{ evt.resourceKind }}</span>
              <button v-if="evt.resourceKind === 'flow_run'" type="button" class="jump-link rf-mono" @click="jumpToRun(evt.resourceId)">
                {{ evt.resourceId }} →
              </button>
              <span v-else class="rf-mono muted">{{ evt.resourceId }}</span>
              <span class="rf-mono muted truncate">{{ JSON.stringify(evt.payload) }}</span>
            </div>
          </div>
        </div>
      </div>

      <div class="rf-card panel-pad">
        <div class="panel-head">
          <h3>Prometheus <code>/metrics</code></h3>
          <span class="rf-badge rf-badge-ok">text/plain; 0.0.4</span>
        </div>
        <pre class="log-console rf-mono metrics-box">{{ prometheusText }}</pre>
      </div>
    </section>

    <!-- TAB 4: INTERACTIVE REST API EXPLORER -->
    <section v-else-if="activeTab === 'api'" class="api-grid">
      <aside class="rf-card api-sidebar">
        <div v-for="[tag, items] in apiEndpointsByTag" :key="tag" class="api-group">
          <div class="api-group-label">{{ tag }}</div>
          <button
            v-for="item in items"
            :key="`${item.def.method} ${item.def.path}`"
            type="button"
            class="api-op-btn"
            :class="{ active: item.idx === selectedEndpointIdx }"
            @click="selectedEndpointIdx = item.idx"
          >
            <span class="method-pill rf-mono" :class="`m-${item.def.method.toLowerCase()}`">{{ item.def.method }}</span>
            <span class="api-op-path rf-mono truncate">{{ item.def.path }}</span>
          </button>
        </div>
      </aside>

      <div class="rf-card panel-pad api-main">
        <div class="api-hero">
          <span class="method-pill rf-mono" :class="`m-${selectedEndpoint.method.toLowerCase()}`">{{ selectedEndpoint.method }}</span>
          <code class="api-hero-path rf-mono">{{ selectedEndpoint.path }}</code>
          <span class="muted">{{ selectedEndpoint.summary }}</span>
        </div>

        <div v-if="selectedEndpoint.parameters?.length" class="api-params">
          <label v-for="p in selectedEndpoint.parameters" :key="`${p.in}:${p.name}`" class="field">
            <span class="rf-mono">{{ p.name }} <small class="muted">({{ p.in }})</small></span>
            <select v-if="p.options" v-model="paramValues[`${p.in}:${p.name}`]" class="rf-input rf-mono">
              <option v-for="opt in p.options" :key="opt" :value="opt">{{ opt || '(any)' }}</option>
            </select>
            <input v-else v-model="paramValues[`${p.in}:${p.name}`]" type="text" class="rf-input rf-mono" :placeholder="p.defaultValue || p.name" />
          </label>
        </div>

        <label v-if="selectedEndpoint.method === 'POST'" class="field">
          <span>Request Body (JSON)</span>
          <textarea v-model="apiBodyText" rows="6" class="rf-input rf-mono" />
        </label>

        <div class="control-actions">
          <button type="button" class="rf-btn rf-btn-primary" @click="sendVirtualRequest">
            {{ isZh ? '发送请求（虚拟控制面）' : 'Send Request (Live Sandbox)' }}
          </button>
          <button type="button" class="rf-btn" @click="copyCurl">
            {{ curlCopied ? (isZh ? '已复制 cURL' : 'Copied cURL') : (isZh ? '复制 cURL' : 'Copy cURL') }}
          </button>
        </div>

        <div>
          <div class="history-title">cURL</div>
          <pre class="log-console rf-mono" style="min-height: auto">{{ curlPreview }}</pre>
        </div>

        <div>
          <div class="panel-head">
            <div class="history-title" style="margin: 0">Response</div>
            <div v-if="apiResponse" class="resp-badges">
              <span class="rf-badge rf-mono" :class="apiResponse.status < 300 ? 'rf-badge-ok' : apiResponse.status < 500 ? 'rf-badge-warn' : 'rf-badge-bad'">
                HTTP {{ apiResponse.status }}
              </span>
              <span class="rf-badge rf-badge-neutral rf-mono">{{ apiResponse.elapsedMs }} ms</span>
              <span class="rf-badge rf-badge-neutral rf-mono">{{ apiResponse.contentType.split(';')[0] }}</span>
            </div>
          </div>
          <pre class="log-console rf-mono api-resp-box">{{
            apiResponse
              ? apiResponse.formatted
              : (isZh ? '点击「发送请求」以实时调用浏览器内的 VirtualControlPlane。' : 'Click "Send Request" to execute against the in-browser VirtualControlPlane.')
          }}</pre>
        </div>
      </div>
    </section>

    <!-- TAB 5: M7 BLOCKS, RBAC, WORKSPACES & AUDIT LOGS -->
    <section v-else class="auto-grid">
      <!-- Left: Typed Encrypted Blocks -->
      <div class="auto-card rf-card">
        <div class="panel-head">
          <h3>{{ isZh ? '强类型加密 Blocks (M7)' : 'Typed Encrypted Blocks (M7)' }}</h3>
          <span class="rf-badge rf-badge-brand">{{ cp.blockTypes.length }} built-in types</span>
        </div>
        <p class="muted-copy">
          {{ isZh
            ? '保存时执行 JSON Schema 校验并模拟 AES-256-GCM 敏感字段脱敏（"********"）；点击 Decrypt (GET) 可模拟读取解密明文。'
            : 'Validates JSON Schema on save and masks secret_fields as "********" in list/upsert responses. Click Decrypt (GET) to inspect plaintext.' }}
        </p>

        <div class="inline-fields">
          <label class="field">
            <span>Block Type</span>
            <select v-model="selectedBlockTypeSlug" class="rf-input rf-mono">
              <option v-for="bt in cp.blockTypes" :key="bt.slug" :value="bt.slug">{{ bt.slug }}</option>
            </select>
          </label>
          <label class="field">
            <span>Block Name</span>
            <input v-model="blockNameInput" type="text" class="rf-input rf-mono" />
          </label>
        </div>
        <div class="field-hint rf-mono">
          secret_fields: {{ activeBlockType?.secretFields.length ? activeBlockType.secretFields.join(', ') : '(none)' }}
        </div>
        <label class="field">
          <span>Description</span>
          <input v-model="blockDescInput" type="text" class="rf-input" />
        </label>
        <label class="field">
          <span>Data (JSON)</span>
          <textarea v-model="blockDataText" rows="6" class="rf-input rf-mono" />
        </label>
        <div class="control-actions">
          <button type="button" class="rf-btn rf-btn-primary" @click="saveSandboxBlock">
            {{ isZh ? '保存 Block（校验 Schema + 鉴权）' : 'Save Block (Schema + RBAC)' }}
          </button>
        </div>
        <div v-if="blockFeedback" class="feedback-pill rf-mono" :class="{ err: !blockFeedback.ok }">{{ blockFeedback.text }}</div>

        <div class="history-title" style="margin-top: 4px">{{ isZh ? '已保存 Blocks（敏感字段脱敏）' : 'Saved Blocks (Secrets Masked)' }}</div>
        <div class="timer-list">
          <div v-for="doc in savedBlocks" :key="`${doc.blockTypeSlug}/${doc.name}`" class="timer-card">
            <div class="timer-head">
              <span class="rf-mono strong">{{ doc.blockTypeSlug }}/{{ doc.name }}</span>
              <div class="control-actions">
                <button type="button" class="rf-btn rf-btn-sm" @click="revealSandboxBlock(doc.blockTypeSlug, doc.name)">Decrypt (GET)</button>
                <button type="button" class="rf-btn rf-btn-sm rf-btn-danger" @click="deleteSandboxBlock(doc.blockTypeSlug, doc.name)">Delete</button>
              </div>
            </div>
            <pre class="log-console rf-mono" style="min-height: auto; padding: 8px 10px">{{ JSON.stringify(doc.data, null, 2) }}</pre>
          </div>
        </div>

        <div v-if="revealedBlockJson">
          <div class="history-title">Decrypted Response (<code>GET /api/v1/blocks/{type}/{name}</code>)</div>
          <pre class="log-console rf-mono" style="min-height: auto">{{ revealedBlockJson }}</pre>
        </div>
      </div>

      <!-- Right: RBAC, Workspaces, API Keys & Audit Logs -->
      <div class="auto-card rf-card">
        <div class="panel-head">
          <h3>{{ isZh ? 'RBAC、Workspaces 与审计日志' : 'RBAC, Workspaces & Audit Logs' }}</h3>
          <span class="rf-badge" :class="cp.rbacEnforced ? 'rf-badge-warn' : 'rf-badge-ok'">
            {{ cp.rbacEnforced ? `RBAC: ${cp.activePrincipal.role}` : 'open_admin' }}
          </span>
        </div>

        <div class="toggles-box">
          <label class="toggle-row">
            <input type="checkbox" :checked="cp.rbacEnforced" @change="toggleRbac(($event.target as HTMLInputElement).checked)" />
            <span>{{ isZh ? '启用 RBAC 鉴权（viewer 只读 / operator 运维 / admin 治理）' : 'Enforce RBAC (viewer=read, operator=write, admin=governance)' }}</span>
          </label>
        </div>

        <div class="inline-fields">
          <label class="field">
            <span>Active Role</span>
            <select :value="cp.activePrincipal.role" class="rf-input rf-mono" @change="updatePrincipal(($event.target as HTMLSelectElement).value as Role, cp.activePrincipal.workspace)">
              <option value="admin">admin</option>
              <option value="operator">operator</option>
              <option value="viewer">viewer</option>
            </select>
          </label>
          <label class="field">
            <span>X-Rustflow-Workspace</span>
            <select :value="cp.activePrincipal.workspace" class="rf-input rf-mono" @change="updatePrincipal(cp.activePrincipal.role, ($event.target as HTMLSelectElement).value)">
              <option v-for="ws in workspaceList" :key="ws.name" :value="ws.name">{{ ws.name }}</option>
            </select>
          </label>
        </div>

        <div v-if="govFeedback" class="feedback-pill rf-mono" :class="{ err: !govFeedback.ok }">{{ govFeedback.text }}</div>

        <div class="history-title">Dynamic Scoped API Keys (<code>rf_*</code>)</div>
        <div class="inline-fields">
          <input v-model="newKeyName" type="text" class="rf-input rf-mono" placeholder="key name" />
          <div style="display: flex; gap: 6px">
            <select v-model="newKeyRole" class="rf-input rf-mono" style="max-width: 115px">
              <option value="viewer">viewer</option>
              <option value="operator">operator</option>
              <option value="admin">admin</option>
            </select>
            <button type="button" class="rf-btn rf-btn-sm rf-btn-primary" @click="issueSandboxKey">Issue</button>
          </div>
        </div>
        <div v-if="issuedKeyBanner" class="feedback-pill rf-mono">Plaintext (shown once): {{ issuedKeyBanner }}</div>
        <div class="timer-list">
          <div v-for="k in cp.apiKeys" :key="k.id" class="timer-card">
            <div class="timer-head">
              <span class="rf-mono">{{ k.name }} (<code>{{ k.prefix }}…</code>) · {{ k.role }} @ {{ k.workspace }}</span>
              <span v-if="k.revoked" class="rf-badge rf-badge-neutral">revoked</span>
              <button v-else type="button" class="rf-btn rf-btn-sm rf-btn-danger" @click="revokeSandboxKey(k.id)">Revoke</button>
            </div>
          </div>
        </div>

        <div class="history-title">Workspaces</div>
        <div class="inline-fields">
          <input v-model="newWorkspaceName" type="text" class="rf-input rf-mono" placeholder="workspace name" />
          <div style="display: flex; gap: 6px">
            <input v-model="newWorkspaceDesc" type="text" class="rf-input" placeholder="description" />
            <button type="button" class="rf-btn rf-btn-sm" @click="createSandboxWorkspace">Create</button>
          </div>
        </div>
        <div class="timer-list">
          <div v-for="ws in workspaceList" :key="ws.name" class="timer-card">
            <div class="timer-head">
              <span class="rf-mono"><strong>{{ ws.name }}</strong> — <small class="muted">{{ ws.description }}</small></span>
              <button type="button" class="rf-btn rf-btn-sm rf-btn-danger" @click="deleteSandboxWorkspace(ws.name)">Delete</button>
            </div>
          </div>
        </div>

        <div class="history-title">Audit Logs ({{ cp.auditLogs.length }})</div>
        <div class="audit-table-wrap" style="max-height: 210px; overflow-y: auto">
          <table class="rf-table">
            <thead>
              <tr>
                <th>Time</th>
                <th>Actor / Role</th>
                <th>Method &amp; Path</th>
                <th>Status</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="aud in cp.auditLogs.slice(0, 20)" :key="aud.id">
                <td class="rf-mono">{{ formatTime(aud.timestampMs) }}</td>
                <td class="rf-mono">{{ aud.actor }} ({{ aud.role }})</td>
                <td class="rf-mono">{{ aud.method }} {{ aud.path }}</td>
                <td>
                  <span class="rf-badge rf-mono" :class="aud.status < 300 ? 'rf-badge-ok' : aud.status < 500 ? 'rf-badge-warn' : 'rf-badge-bad'">
                    {{ aud.status }}
                  </span>
                </td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
    </section>
  </div>
</template>

<style scoped>
.demo-root {
  padding-top: 28px;
  display: flex;
  flex-direction: column;
  gap: 18px;
}

.demo-hero {
  padding: 24px 26px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 20px;
  flex-wrap: wrap;
  background: linear-gradient(135deg, rgba(249, 115, 22, 0.11), var(--rf-surface) 58%);
  border-color: rgba(249, 115, 22, 0.3);
}

.demo-hero-copy { max-width: 720px; }
.demo-badges { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 10px; }
.demo-hero h1 { margin: 0 0 8px; font-size: clamp(24px, 3vw, 34px); font-weight: 800; letter-spacing: -0.025em; }
.demo-hero p { margin: 0; font-size: 14px; color: var(--rf-text-2); line-height: 1.6; }
.demo-hero-actions { display: flex; gap: 10px; flex-wrap: wrap; }

.demo-toast {
  padding: 9px 14px;
  border-radius: 9px;
  border: 1px solid rgba(249, 115, 22, 0.45);
  background: var(--vp-c-brand-soft);
  color: var(--rf-text);
  font-size: 13px;
  font-weight: 600;
}

.demo-kpi-bar { display: grid; grid-template-columns: repeat(5, minmax(0, 1fr)); gap: 12px; }
@media (max-width: 980px) { .demo-kpi-bar { grid-template-columns: repeat(2, minmax(0, 1fr)); } }

.demo-kpi { padding: 13px 15px; box-shadow: none; display: flex; flex-direction: column; gap: 2px; }
.demo-kpi-k { font-size: 11.5px; color: var(--rf-text-muted); font-weight: 600; }
.demo-kpi-v { font-size: 22px; font-weight: 800; letter-spacing: -0.02em; }
.demo-kpi-s { font-size: 11px; color: var(--rf-text-2); }

.demo-tabs { display: flex; gap: 8px; flex-wrap: wrap; }
.demo-tab {
  border: 1px solid var(--rf-border);
  background: var(--rf-surface);
  color: var(--rf-text-2);
  padding: 9px 15px;
  border-radius: 10px;
  font-size: 13px;
  font-weight: 650;
  cursor: pointer;
}
.demo-tab:hover { color: var(--rf-text); border-color: var(--vp-c-brand-1); }
.demo-tab.active {
  background: var(--vp-c-brand-soft);
  color: var(--vp-c-brand-1);
  border-color: rgba(249, 115, 22, 0.45);
}

.sim-layout { display: grid; grid-template-columns: 376px minmax(0, 1fr); gap: 16px; align-items: start; }
@media (max-width: 1020px) { .sim-layout { grid-template-columns: minmax(0, 1fr); } }

.sim-controls, .sim-inspector, .auto-card, .panel-pad {
  padding: 18px;
  box-shadow: none;
  display: flex;
  flex-direction: column;
  gap: 13px;
}

.panel-head { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
.panel-head h3, .panel-head h4 { margin: 0; font-size: 15px; font-weight: 700; }
.view-toggle { display: flex; gap: 6px; }

.scenario-list { display: flex; flex-direction: column; gap: 6px; }
.scenario-item {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 9px 11px;
  border-radius: 9px;
  border: 1px solid var(--rf-border);
  background: var(--rf-surface-2);
  color: var(--rf-text);
  cursor: pointer;
  text-align: left;
  font-size: 12.5px;
}
.scenario-item span { font-size: 10.5px; color: var(--rf-text-muted); white-space: nowrap; }
.scenario-item.active { border-color: var(--vp-c-brand-1); background: var(--vp-c-brand-soft); }
.scenario-desc, .muted-copy { margin: 0; font-size: 12.5px; color: var(--rf-text-2); line-height: 1.5; }
.control-actions { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }

.toggles-box {
  display: flex;
  flex-direction: column;
  gap: 7px;
  padding: 10px 12px;
  border-radius: 9px;
  background: var(--rf-surface-2);
  border: 1px solid var(--rf-border-subtle);
}
.toggle-row { display: flex; align-items: center; gap: 8px; font-size: 12.5px; cursor: pointer; }
.inline-fields { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px; }
.field { display: flex; flex-direction: column; gap: 5px; font-size: 12px; color: var(--rf-text-2); }
.field-hint { font-size: 11px; color: var(--rf-text-muted); }

.rf-input {
  width: 100%;
  border: 1px solid var(--rf-border);
  background: var(--rf-bg);
  color: var(--rf-text);
  border-radius: 8px;
  padding: 7px 10px;
  font-size: 12.5px;
}
.rf-input:focus { outline: none; border-color: var(--vp-c-brand-1); }

.error-list {
  margin: 0;
  padding: 8px 12px 8px 24px;
  border-radius: 8px;
  border: 1px solid rgba(244, 63, 94, 0.35);
  background: var(--rf-bad-soft);
  color: var(--rf-bad);
  font-size: 12px;
}
.schema-ok { font-size: 12px; color: var(--rf-ok); font-weight: 600; }

.history-box { border-top: 1px solid var(--rf-border-subtle); padding-top: 10px; }
.history-title { font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; color: var(--rf-text-muted); margin-bottom: 7px; }
.history-list { display: flex; flex-direction: column; gap: 5px; max-height: 190px; overflow-y: auto; }
.history-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 6px 9px;
  border-radius: 7px;
  border: 1px solid transparent;
  background: var(--rf-surface-2);
  cursor: pointer;
  font-size: 12px;
}
.history-row.active { border-color: var(--vp-c-brand-1); background: var(--vp-c-brand-soft); }
.truncate { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }

.inspector-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
  padding-bottom: 12px;
  border-bottom: 1px solid var(--rf-border-subtle);
}
.inspector-title-row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.inspector-title-row h3 { margin: 0; font-size: 18px; font-weight: 750; }
.inspector-meta { font-size: 11.5px; color: var(--rf-text-muted); margin-top: 4px; }
.inspector-msg { font-size: 12.5px; color: var(--rf-text-2); }

.gantt-panel {
  border: 1px solid var(--rf-border-subtle);
  border-radius: 11px;
  background: var(--rf-bg);
  padding: 14px;
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.gantt-rows { display: flex; flex-direction: column; gap: 10px; }
.gantt-row { display: grid; grid-template-columns: 210px minmax(0, 1fr); gap: 12px; align-items: center; }
@media (max-width: 680px) { .gantt-row { grid-template-columns: minmax(0, 1fr); gap: 5px; } }
.gantt-label { display: flex; align-items: center; justify-content: space-between; gap: 6px; font-size: 12px; }
.gantt-tags { display: flex; gap: 4px; flex-wrap: wrap; }
.gantt-track {
  position: relative;
  height: 26px;
  border-radius: 6px;
  background: var(--rf-surface-2);
  border: 1px solid var(--rf-border-subtle);
  overflow: hidden;
}
.gantt-bar {
  position: absolute;
  top: 2px;
  bottom: 2px;
  border-radius: 4px;
  display: flex;
  align-items: center;
  padding: 0 7px;
  min-width: 44px;
  transition: width 0.2s ease, left 0.2s ease;
}
.gantt-bar-text { font-size: 10.5px; font-weight: 700; color: #080c14; white-space: nowrap; }

.dag-wrap { overflow-x: auto; border-radius: 9px; background: var(--rf-console); border: 1px solid var(--rf-border); padding: 8px; }
.dag-svg { display: block; max-width: 100%; height: auto; }

.subtabs { display: flex; gap: 6px; border-bottom: 1px solid var(--rf-border); padding-bottom: 8px; flex-wrap: wrap; }
.subtab { border: 1px solid transparent; background: transparent; color: var(--rf-text-2); padding: 6px 12px; border-radius: 7px; font-size: 12.5px; font-weight: 600; cursor: pointer; }
.subtab.active { background: var(--vp-c-brand-soft); color: var(--vp-c-brand-1); border-color: rgba(249, 115, 22, 0.35); }

.trace-list, .artifacts-list { display: flex; flex-direction: column; gap: 8px; max-height: 380px; overflow-y: auto; }
.trace-card, .artifact-card {
  border: 1px solid var(--rf-border-subtle);
  border-radius: 9px;
  background: var(--rf-bg);
  padding: 10px 12px;
  display: flex;
  flex-direction: column;
  gap: 7px;
}
.trace-card-head { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; font-size: 12px; }
.artifact-md { margin: 0; white-space: pre-wrap; font-size: 12px; color: var(--rf-text); line-height: 1.5; }
.progress-row { display: flex; align-items: center; gap: 10px; }

.strong { font-weight: 700; }
.muted { color: var(--rf-text-muted); }
.trace-reason { font-size: 12px; color: var(--rf-text-2); }
.trace-rules { display: flex; gap: 5px; flex-wrap: wrap; }
.rule-pill {
  font-size: 10.5px;
  padding: 2px 7px;
  border-radius: 6px;
  border: 1px solid var(--rf-border);
  background: var(--rf-surface);
  color: var(--rf-text-2);
}
.rule-pill.verdict-short_circuit { color: var(--rf-warn); border-color: rgba(245, 158, 11, 0.4); background: var(--rf-warn-soft); }
.rule-pill.verdict-mutate { color: var(--rf-info); border-color: rgba(56, 189, 248, 0.4); background: var(--rf-info-soft); }
.rule-pill.verdict-skipped { opacity: 0.55; }

.logs-panel { display: flex; flex-direction: column; gap: 8px; }
.logs-toolbar { display: flex; gap: 8px; }
.log-console {
  margin: 0;
  padding: 12px 14px;
  border-radius: 9px;
  background: var(--rf-console);
  color: #dbeafe;
  font-size: 12px;
  line-height: 1.55;
  overflow: auto;
  min-height: 150px;
  max-height: 360px;
}
.log-line.lvl-warn { color: #fbbf24; }
.log-line.lvl-error { color: #fb7185; }

.audit-table-wrap { overflow-x: auto; }
.rf-table { width: 100%; border-collapse: collapse; font-size: 12px; }
.rf-table th, .rf-table td { padding: 7px 9px; text-align: left; border-bottom: 1px solid var(--rf-border-subtle); }
.rf-table th { color: var(--rf-text-muted); font-weight: 700; }

.auto-grid, .events-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 16px; }
@media (max-width: 900px) { .auto-grid, .events-grid { grid-template-columns: minmax(0, 1fr); } }

.bucket-meter { padding: 12px 14px; border-radius: 10px; border: 1px solid var(--rf-border); background: var(--rf-bg); display: flex; flex-direction: column; gap: 8px; }
.bucket-meter-head { display: flex; justify-content: space-between; font-size: 12.5px; }
.meter-track { height: 10px; border-radius: 999px; background: var(--rf-surface-2); overflow: hidden; }
.meter-fill { height: 100%; background: #f97316; transition: width 0.2s ease; }
.meter-fill.warn { background: #f59e0b; }
.meter-sub { font-size: 11.5px; color: var(--rf-text-muted); }

.feedback-pill {
  padding: 8px 12px;
  border-radius: 8px;
  background: var(--rf-ok-soft);
  border: 1px solid rgba(16, 185, 129, 0.35);
  color: var(--rf-ok);
  font-size: 12px;
  word-break: break-word;
}
.feedback-pill.err {
  background: var(--rf-bad-soft);
  border-color: rgba(244, 63, 94, 0.35);
  color: var(--rf-bad);
}

.timer-list { display: flex; flex-direction: column; gap: 8px; }
.timer-card { padding: 10px 12px; border-radius: 9px; border: 1px solid var(--rf-border-subtle); background: var(--rf-bg); display: flex; flex-direction: column; gap: 8px; }
.timer-head, .timer-armed-row { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
.empty-box { padding: 20px; text-align: center; font-size: 12.5px; color: var(--rf-text-muted); border-radius: 9px; border: 1px dashed var(--rf-border); }

.event-list { display: flex; flex-direction: column; gap: 7px; max-height: 440px; overflow-y: auto; }
.event-row { padding: 9px 11px; border-radius: 8px; background: var(--rf-bg); border: 1px solid var(--rf-border-subtle); display: flex; flex-direction: column; gap: 4px; }
.event-head, .event-meta { display: flex; align-items: center; justify-content: space-between; gap: 8px; font-size: 12px; }
.event-meta { justify-content: flex-start; overflow: hidden; }
.jump-link { border: none; background: transparent; color: var(--vp-c-brand-1); cursor: pointer; padding: 0; font-weight: 600; text-decoration: none; }
.metrics-box { min-height: 300px; max-height: 440px; }

.api-grid { display: grid; grid-template-columns: 300px minmax(0, 1fr); gap: 16px; align-items: start; }
@media (max-width: 900px) { .api-grid { grid-template-columns: minmax(0, 1fr); } }
.api-sidebar { padding: 12px; box-shadow: none; display: flex; flex-direction: column; gap: 10px; max-height: 660px; overflow-y: auto; }
.api-group { display: flex; flex-direction: column; gap: 3px; }
.api-group-label { font-size: 10.5px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.06em; color: var(--rf-text-muted); padding: 4px 6px; }
.api-op-btn {
  display: flex;
  align-items: center;
  gap: 7px;
  width: 100%;
  border: 1px solid transparent;
  background: transparent;
  color: var(--rf-text-2);
  border-radius: 7px;
  padding: 6px 8px;
  cursor: pointer;
  text-align: left;
}
.api-op-btn:hover { background: var(--rf-surface-2); color: var(--rf-text); }
.api-op-btn.active { background: var(--vp-c-brand-soft); border-color: rgba(249, 115, 22, 0.35); color: var(--rf-text); }
.method-pill { display: inline-flex; align-items: center; justify-content: center; min-width: 46px; padding: 2px 6px; border-radius: 5px; font-size: 10px; font-weight: 700; flex-shrink: 0; }
.method-pill.m-get { background: var(--rf-info-soft); color: var(--rf-info); }
.method-pill.m-post { background: var(--rf-ok-soft); color: var(--rf-ok); }
.method-pill.m-delete { background: var(--rf-bad-soft); color: var(--rf-bad); }
.api-op-path { font-size: 11.5px; }
.api-hero { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
.api-hero-path { font-size: 15px; font-weight: 700; }
.api-params { display: grid; grid-template-columns: repeat(auto-fill, minmax(220px, 1fr)); gap: 10px; }
.resp-badges { display: flex; gap: 6px; flex-wrap: wrap; }
.api-resp-box { min-height: 200px; max-height: 380px; }
</style>
