import { describe, expect, it } from 'vitest'
import { VirtualControlPlane } from '../.vitepress/theme/demo/controlPlane'
import { makeRunState } from '../.vitepress/theme/demo/rulePipeline'
import { REST_ENDPOINTS, SCENARIO_PRESETS } from '../.vitepress/theme/demo/scenarios'

describe('VirtualControlPlane', () => {
  it('merges defaults and rejects invalid deployment parameters with 400', () => {
    const cp = new VirtualControlPlane(() => 100_000)

    const ok = cp.triggerDeployment('dep-backfill-region', { batch_size: 250 })
    expect(ok.ok).toBe(true)
    expect(ok.status).toBe(201)
    expect(ok.flowRun?.parameters).toEqual({
      region: 'us-east-1',
      batch_size: 250,
      dry_run: false,
    })

    const bad = cp.triggerDeployment('dep-backfill-region', { batch_size: 5 })
    expect(bad.ok).toBe(false)
    expect(bad.status).toBe(400)
    expect(bad.error).toContain('parameter validation failed')
  })

  it('enforces deployment concurrency_limit across enqueue, cancel_new, and cancel_old', () => {
    const cp = new VirtualControlPlane(() => 100_000)

    cp.setDeploymentPolicy('dep-backfill-region', 1, 'enqueue')
    const first = cp.triggerDeployment('dep-backfill-region')
    const queued = cp.triggerDeployment('dep-backfill-region')
    expect(first.ok).toBe(true)
    expect(queued.ok).toBe(true)
    expect(queued.flowRun?.state.stateType).toBe('scheduled')

    cp.setDeploymentPolicy('dep-backfill-region', 1, 'cancel_new')
    const rejected = cp.triggerDeployment('dep-backfill-region')
    expect(rejected.ok).toBe(false)
    expect(rejected.status).toBe(409)
    expect(rejected.flowRun?.state.stateType).toBe('cancelled')

    cp.setDeploymentPolicy('dep-backfill-region', 1, 'cancel_old')
    const replaced = cp.triggerDeployment('dep-backfill-region')
    expect(replaced.ok).toBe(true)
    expect(replaced.cancelledRunIds).toContain(first.flowRun!.id)
    expect(replaced.cancelledRunIds).toContain(queued.flowRun!.id)
  })

  it('rejects optimistic CAS expectedVersion mismatches with 409', () => {
    const cp = new VirtualControlPlane(() => 100_000)
    const run = cp.flowRuns.find((r) => r.id === 'run-seed-scheduled')!
    expect(run.version).toBe(1)

    const conflict = cp.proposeFlowState(run.id, makeRunState('running'), 99)
    expect(conflict.ok).toBe(false)
    expect(conflict.status).toBe(409)
    expect(conflict.error).toContain('version mismatch')

    const valid = cp.proposeFlowState(run.id, makeRunState('running'), 1)
    expect(valid.ok).toBe(true)
    expect(valid.version).toBe(2)
  })

  it('fires reactive webhook automation once threshold is reached and resets bucket', () => {
    let clock = 1_000
    const cp = new VirtualControlPlane(() => clock)
    const initialRuns = cp.counters.flowRunsCreated

    const first = cp.ingestWebhook('deploy-trigger', { batch: 1 })
    expect(first.firedAutomations).toHaveLength(0)
    expect(cp.getReactiveBucket('auto-webhook-deploy')?.count).toBe(1)

    clock += 5_000
    const second = cp.ingestWebhook('deploy-trigger', { batch: 2 })
    expect(second.firedAutomations).toHaveLength(1)
    expect(second.firedAutomations[0].triggeredFlowRunId).toBeTruthy()
    expect(cp.counters.automationsTriggered).toBe(1)
    expect(cp.counters.flowRunsCreated).toBe(initialRuns + 1)
    expect(cp.getReactiveBucket('auto-webhook-deploy')?.count).toBe(0)
  })

  it('disarms proactive SLA watchdog on completed event and fires when expired', () => {
    let clock = 10_000
    const cp = new VirtualControlPlane(() => clock)

    const t1 = cp.armProactiveWatchdog('run-alpha', 4_000)
    expect(t1?.status).toBe('armed')
    clock += 1_500
    expect(cp.disarmProactiveWatchdog('run-alpha')).toBe(1)
    clock += 5_000
    expect(cp.checkProactiveTimers(clock)).toHaveLength(0)
    expect(cp.counters.automationsTriggered).toBe(0)

    const t2 = cp.armProactiveWatchdog('run-beta', 4_000)
    expect(t2?.status).toBe('armed')
    clock += 4_100
    const fired = cp.checkProactiveTimers(clock)
    expect(fired).toHaveLength(1)
    expect(fired[0].resourceId).toBe('run-beta')
    expect(fired[0].status).toBe('fired')
    expect(cp.counters.automationsTriggered).toBe(1)
  })

  it('routes virtual REST requests accurately including 404s and Prometheus metrics', () => {
    const cp = new VirtualControlPlane(() => 50_000)

    expect(cp.handleHttpRequest('GET', '/healthz')).toMatchObject({
      status: 200,
      body: { status: 'ok' },
    })

    const metrics = cp.handleHttpRequest('GET', '/metrics')
    expect(metrics.status).toBe(200)
    expect(String(metrics.body)).toContain('rustflow_flow_runs_created_total 2')

    const stats = cp.handleHttpRequest('GET', '/api/v1/stats')
    expect(stats.status).toBe(200)
    expect(stats.body).toMatchObject({
      messaging_broker: 'in_memory',
      metrics: { flow_runs_created: 2 },
    })

    const completedRuns = cp.handleHttpRequest('GET', '/api/v1/flow-runs?state_type=completed')
    expect(completedRuns.status).toBe(200)
    expect((completedRuns.body as { flow_runs: unknown[] }).flow_runs).toHaveLength(1)

    const notFound = cp.handleHttpRequest('GET', '/api/v1/flow-runs/does-not-exist')
    expect(notFound.status).toBe(404)

    const triggerOk = cp.handleHttpRequest('POST', '/api/v1/deployments/dep-daily-etl/run', {
      parameters: { batch_size: 120 },
    })
    expect(triggerOk.status).toBe(201)
    const createdId = (triggerOk.body as { flow_run: { id: string } }).flow_run.id

    const cancelled = cp.handleHttpRequest('POST', `/api/v1/flow-runs/${createdId}/cancel`, {
      reason: 'test cancel',
    })
    expect(cancelled.status).toBe(200)
    expect((cancelled.body as { flow_run: { state: { stateType: string } } }).flow_run.state.stateType).toBe('cancelled')

    const wh = cp.handleHttpRequest('POST', '/webhooks/demo', { ok: true })
    expect(wh.status).toBe(202)
  })

  it('supports M7 artifacts CRUD and includes artifacts in GET /api/v1/flow-runs/{id}', () => {
    const cp = new VirtualControlPlane(() => 60_000)

    const runDetail = cp.handleHttpRequest('GET', '/api/v1/flow-runs/run-seed-etl')
    expect(runDetail.status).toBe(200)
    const initialArts = (runDetail.body as { artifacts: Array<{ id: string }> }).artifacts
    expect(initialArts.length).toBeGreaterThanOrEqual(4)

    const created = cp.handleHttpRequest('POST', '/api/v1/artifacts', {
      key: 'qa-report',
      kind: 'markdown',
      flow_run_id: 'run-seed-etl',
      description: 'Test artifact',
      data: { markdown: '# OK' },
    })
    expect(created.status).toBe(201)
    const createdId = (created.body as { artifact: { id: string } }).artifact.id

    const listed = cp.handleHttpRequest('GET', '/api/v1/artifacts?flow_run_id=run-seed-etl&kind=markdown')
    expect(listed.status).toBe(200)
    expect((listed.body as { artifacts: Array<{ id: string }> }).artifacts.some((a) => a.id === createdId)).toBe(true)

    const deleted = cp.handleHttpRequest('DELETE', `/api/v1/artifacts/${createdId}`)
    expect(deleted.status).toBe(200)
    expect((deleted.body as { deleted: boolean }).deleted).toBe(true)
    expect(cp.handleHttpRequest('GET', `/api/v1/artifacts/${createdId}`).status).toBe(404)
  })

  it('validates typed Block schemas, masks secret_fields on list/upsert, and decrypts on GET', () => {
    const cp = new VirtualControlPlane(() => 70_000)

    const types = cp.handleHttpRequest('GET', '/api/v1/block-types')
    expect(types.status).toBe(200)
    expect((types.body as { block_types: unknown[] }).block_types).toHaveLength(6)

    const invalid = cp.handleHttpRequest('POST', '/api/v1/blocks', {
      block_type_slug: 'postgres-connector',
      name: 'bad-pg',
      data: { host: 'db.local', port: 99999 }, // missing required fields & invalid port
    })
    expect(invalid.status).toBe(400)
    expect((invalid.body as { error: string }).error).toContain('schema validation failed')

    const saved = cp.handleHttpRequest('POST', '/api/v1/blocks', {
      block_type_slug: 'postgres-connector',
      name: 'prod-pg',
      data: {
        host: 'pg.prod',
        port: 5432,
        database: 'analytics',
        username: 'etl',
        password: 'top-secret-password',
      },
    })
    expect(saved.status).toBe(200)
    expect((saved.body as { block: { data: { password: string } } }).block.data.password).toBe('********')

    const listed = cp.handleHttpRequest('GET', '/api/v1/blocks?block_type_slug=postgres-connector')
    const prodSummary = (listed.body as { blocks: Array<{ name: string; data: { password: string } }> }).blocks.find(
      (b) => b.name === 'prod-pg',
    )
    expect(prodSummary?.data.password).toBe('********')

    const decrypted = cp.handleHttpRequest('GET', '/api/v1/blocks/postgres-connector/prod-pg')
    expect(decrypted.status).toBe(200)
    expect((decrypted.body as { block: { data: { password: string } } }).block.data.password).toBe('top-secret-password')

    const removed = cp.handleHttpRequest('DELETE', '/api/v1/blocks/postgres-connector/prod-pg')
    expect(removed.status).toBe(200)
    expect((removed.body as { deleted: boolean }).deleted).toBe(true)
  })

  it('enforces M7 RBAC roles, protects default workspace, manages rf_* keys, and records audit logs', () => {
    const cp = new VirtualControlPlane(() => 80_000)
    cp.setRbacEnforced(true)

    // Viewer can read non-admin routes, cannot write or access admin governance routes.
    cp.setPrincipal('viewer', 'default')
    expect(cp.handleHttpRequest('GET', '/api/v1/flows').status).toBe(200)
    expect(cp.handleHttpRequest('POST', '/api/v1/logs', { flow_run_id: 'run-seed-etl', message: 'nope' }).status).toBe(403)
    expect(cp.handleHttpRequest('GET', '/api/v1/audit-logs').status).toBe(403)
    expect(cp.handleHttpRequest('GET', '/api/v1/auth/keys').status).toBe(403)

    // Operator can perform operational writes, cannot access admin endpoints.
    cp.setPrincipal('operator', 'default')
    const postLog = cp.handleHttpRequest('POST', '/api/v1/logs', {
      flow_run_id: 'run-seed-etl',
      level: 'WARN',
      logger: 'ops-cli',
      message: 'operator probe',
    })
    expect(postLog.status).toBe(201)
    expect(cp.handleHttpRequest('POST', '/api/v1/workspaces', { name: 'forbidden-ws' }).status).toBe(403)
    expect(cp.handleHttpRequest('POST', '/api/v1/auth/keys', { name: 'nope' }).status).toBe(403)

    // Admin has full access; default workspace cannot be deleted.
    cp.setPrincipal('admin', 'default')
    expect(cp.handleHttpRequest('DELETE', '/api/v1/workspaces/default').status).toBe(400)
    expect(cp.handleHttpRequest('POST', '/api/v1/workspaces', { name: 'staging', description: 'test' }).status).toBe(200)
    expect(cp.handleHttpRequest('DELETE', '/api/v1/workspaces/staging').status).toBe(200)

    const issued = cp.handleHttpRequest('POST', '/api/v1/auth/keys', {
      name: 'ci-bot',
      role: 'operator',
      workspace: 'default',
    })
    expect(issued.status).toBe(201)
    const issuedBody = issued.body as { record: { id: string }; api_key: string }
    expect(issuedBody.api_key.startsWith('rf_')).toBe(true)
    expect(cp.handleHttpRequest('DELETE', `/api/v1/auth/keys/${issuedBody.record.id}`).status).toBe(200)

    // Audit logs recorded both denied (403) and succeeded mutations.
    const auditResp = cp.handleHttpRequest('GET', '/api/v1/audit-logs?limit=20')
    expect(auditResp.status).toBe(200)
    const entries = (auditResp.body as { audit_logs: Array<{ status: number }> }).audit_logs
    expect(entries.some((e) => e.status === 403)).toBe(true)
    expect(entries.some((e) => e.status === 201)).toBe(true)

    // Global log search & automation delete
    const filteredLogs = cp.handleHttpRequest('GET', '/api/v1/logs?level=WARN&q=operator')
    expect(filteredLogs.status).toBe(200)
    expect((filteredLogs.body as { logs: Array<{ message: string }> }).logs).toHaveLength(1)

    const delAuto = cp.handleHttpRequest('DELETE', '/api/v1/automations/auto-sla-watchdog')
    expect(delAuto.status).toBe(200)
    expect((delAuto.body as { deleted: boolean }).deleted).toBe(true)
  })

  it('uses parallel lane 0 for ml-feature-pipeline, logger_name contract, and operator RBAC on secret block reveal', () => {
    const mlScenario = SCENARIO_PRESETS.find((s) => s.key === 'ml-feature-pipeline')!
    expect(mlScenario.tasks).toHaveLength(4)
    expect(mlScenario.tasks.every((t) => t.lane === 0)).toBe(true)

    const logEndpoint = REST_ENDPOINTS.find((e) => e.method === 'POST' && e.path === '/api/v1/logs')!
    expect((logEndpoint.sampleBody as Record<string, unknown>).logger_name).toBe('sandbox-cli')
    expect((logEndpoint.sampleBody as Record<string, unknown>).logger).toBeUndefined()

    const cp = new VirtualControlPlane(() => 90_000)
    cp.setRbacEnforced(true)

    // Viewer cannot reveal decrypted secret blocks (403 + audit log).
    cp.setPrincipal('viewer', 'default')
    const denied = cp.handleHttpRequest('GET', '/api/v1/blocks/postgres-connector/analytics-dw')
    expect(denied.status).toBe(403)
    expect(cp.auditLogs[0]).toMatchObject({
      actor: 'ci-viewer',
      method: 'GET',
      path: '/api/v1/blocks/postgres-connector/analytics-dw',
      status: 403,
    })

    // Operator can reveal decrypted secret block and records audit log.
    cp.setPrincipal('operator', 'default')
    const allowed = cp.handleHttpRequest('GET', '/api/v1/blocks/postgres-connector/analytics-dw')
    expect(allowed.status).toBe(200)
    expect((allowed.body as { block: { data: { password: string } } }).block.data.password).toBe('super-secret-pg-password')
    expect(cp.auditLogs[0]).toMatchObject({
      actor: 'ops-user',
      method: 'GET',
      path: '/api/v1/blocks/postgres-connector/analytics-dw',
      status: 200,
    })

    // POST /api/v1/logs honors logger_name.
    const postRes = cp.handleHttpRequest('POST', '/api/v1/logs', {
      flow_run_id: 'run-seed-etl',
      level: 'INFO',
      logger_name: 'custom-logger',
      message: 'hello logger_name',
    })
    expect(postRes.status).toBe(201)
    const queried = cp.handleHttpRequest('GET', '/api/v1/logs?q=custom-logger')
    expect((queried.body as { logs: Array<{ logger: string; message: string }> }).logs).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ logger: 'custom-logger', message: 'hello logger_name' }),
      ]),
    )
  })
})
