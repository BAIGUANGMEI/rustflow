import { describe, expect, it } from 'vitest'
import { clients, compare, format, metrics } from '../.vitepress/theme/benchmarks'

describe('v0.6.6 order workflow comparison', () => {
  it('counts matching service runs and keeps the single-process reference separate', () => {
    const totals = new Map<string, number>()
    for (const n of clients) {
      const rows = compare(n, 'throughput')
      expect(rows.map(row => row.engine).sort()).toEqual(['airflow', 'dagster', 'prefect', 'rustflow', 'windmill'])
      expect(new Set(rows.map(row => row.runs)).size).toBe(1)
      for (const row of rows) {
        totals.set(row.engine, (totals.get(row.engine) || 0) + row.runs)
        expect(row.low).toBeLessThanOrEqual(row.throughput)
        expect(row.throughput).toBeLessThanOrEqual(row.high)
        expect(row.p50).toBeLessThanOrEqual(row.p95)
        expect(row.p95).toBeLessThanOrEqual(row.p99)
      }
    }
    expect([...totals.values()]).toEqual([1008, 1008, 1008, 1008, 1008])
  })

  it('orders each comparison by the selected unit', () => {
    for (const n of clients) {
      for (const key of metrics) {
        const values = compare(n, key).map(row => row[key])
        expect(values.every(v => v > 0 && Number.isFinite(v))).toBe(true)
        expect(values).toEqual([...values].sort((a, b) => key === 'throughput' ? b - a : a - b))
      }
    }
  })

  it('displays the same 16-client rates and pooled p95 values as the README', () => {
    const rows = compare(16, 'throughput')
    expect(rows.map(r => [r.name, format(r.throughput, 2), format(r.p95, 1)])).toEqual([
      ['Windmill', '41.36', '438.9'],
      ['rustflow', '39.32', '533.6'],
      ['Apache Airflow', '3.90', '5,053.5'],
      ['Dagster', '3.84', '5,392.5'],
      ['Prefect', '3.83', '4,964.7'],
    ])
  })
})
