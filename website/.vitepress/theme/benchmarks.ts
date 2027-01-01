import csv from '../../../docs/performance/0.6.6-scale/summary.csv?raw'

export const clients = [1, 4, 16] as const
export type Clients = typeof clients[number]
export const metrics = ['throughput', 'p50', 'p95', 'p99'] as const
export type Metric = typeof metrics[number]
const names = new Map([
  ['windmill', 'Windmill'], ['rustflow', 'rustflow'], ['airflow', 'Apache Airflow'],
  ['dagster', 'Dagster'], ['prefect', 'Prefect'],
])

// The checked-in summary contains plain numeric fields and one unquoted version per row.
const [header, ...rows] = csv.trim().split(/\r?\n/)
const fields = header.split(',')
const samples = rows.map(line => {
  const cells = line.split(',')
  return Object.fromEntries(fields.map((name, i) => [name, cells[i]]))
})

export function compare(count: Clients, metric: Metric) {
  // Exclude the serial Python reference. It runs without an orchestration service.
  const results = samples.filter(row => +row.clients === count && names.has(row.engine))
    .map(row => ({
      engine: row.engine, name: names.get(row.engine)!, version: row.version,
      runs: +row.workflows, low: +row.min_flows_s, high: +row.max_flows_s,
      throughput: +row.median_flows_s, p50: +row.p50_ms, p95: +row.p95_ms, p99: +row.p99_ms,
    }))

  const order = metric === 'throughput' ? -1 : 1
  return results.sort((a, b) => order * (a[metric] - b[metric]))
}

export const format = (value: number, decimals: number) =>
  value.toLocaleString('en-US', { minimumFractionDigits: decimals, maximumFractionDigits: decimals })
