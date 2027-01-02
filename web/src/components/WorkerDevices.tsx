import { Cpu } from 'lucide-react';
import type { GpuDevice, GpuLease, GpuReport, Worker } from '../types/api';
import { useWorkbench } from '../context/WorkbenchContext';
import { useI18n } from '../i18n';
import { formatIsoWithOffset } from '../lib/format';

const counts = ['eligible', 'leased', 'model_mismatch', 'insufficient_capacity', 'insufficient_free'] as const;
const mib = (bytes: number) => Math.floor(bytes / 1048576).toLocaleString();

function LeaseLink({ lease }: { lease: GpuLease }) {
  const { t } = useI18n();
  const { openRunDrawer } = useWorkbench();
  return (
    <button type="button" className="rf-btn rf-btn-xs rf-btn-ghost" title={lease.run_id}
      onClick={() => openRunDrawer(lease.run_id)}>
      {t(lease.active ? 'gpu.active' : 'gpu.reserved')} · {lease.run_id.slice(-8)}
    </button>
  );
}

export function WorkerDevices({ worker, gpu }: { worker: Worker; gpu: GpuReport }) {
  const { t } = useI18n();
  const { resolvedTimeZone } = useWorkbench();
  const report = gpu.workers[worker.id];
  if (!report) return null;
  const sample = worker.metadata?.gpu_inventory as { sampled_at: string; devices: GpuDevice[] } | undefined;
  const devices = sample?.devices ?? [];
  const missing = gpu.leases.filter(l => l.worker_id === worker.id && !devices.some(d => d.uuid === l.device_uuid));
  if (!sample && !gpu.request && !missing.length) return null;

  const { reason, placement } = report;
  const tone = reason === 'fits' ? 'var(--ok)' : reason === 'monitor' ? 'var(--text-secondary)' : 'var(--warn)';
  return (
    <div className="min-w-0 basis-full space-y-3 border-t border-[var(--border)] pt-3">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-caption">
        <span className="inline-flex items-center gap-2 font-semibold" style={{ color: tone }}>
          <Cpu aria-hidden className="h-4 w-4" />
          {t(`gpu.${reason}`, { count: String(gpu.request?.count ?? 1) })}
        </span>
        {sample && <time className="text-[var(--text-secondary)]" dateTime={sample.sampled_at}>
          {t('gpu.sample', { time: formatIsoWithOffset(sample.sampled_at, resolvedTimeZone) })}
        </time>}
      </div>
      {reason === 'waiting' && placement && <p className="text-caption text-[var(--text-secondary)]">
        {counts.filter(key => key === 'eligible' || placement[key] > 0)
          .map(key => t(`gpu.${key}`, { n: String(placement[key]) })).join(' · ')}
      </p>}
      {devices.map(d => {
        const lease = gpu.leases.find(l => l.device_uuid === d.uuid);
        const used = d.total_bytes - d.free_bytes;
        return (
          <div key={d.uuid} className="space-y-2 text-caption tabular-nums">
            <div className="flex flex-wrap items-center justify-between gap-1">
              <span className="wrap-anywhere font-semibold">{d.name}</span>
              {lease ? <LeaseLink lease={lease} /> : <span className="text-[var(--text-secondary)]">{t('gpu.unleased')}</span>}
            </div>
            <div className="flex flex-wrap justify-between gap-x-3 text-[var(--text-secondary)]">
              <span>{t('gpu.used')}</span>
              <span>{mib(used)} / {mib(d.total_bytes)} MiB</span>
            </div>
            <div role="meter" aria-label={t('gpu.used')} aria-valuemin={0} aria-valuemax={d.total_bytes}
              aria-valuenow={used} aria-valuetext={mib(used) + ' MiB'} className="h-2 overflow-hidden rounded-full bg-[var(--border-strong)]">
              <div className="h-full rounded-full bg-[var(--info)]" style={{ width: (100 * used / d.total_bytes) + '%' }} />
            </div>
            <div className="flex flex-wrap gap-x-4 gap-y-1">
              <span>{t('gpu.load')} {d.utilization_pct == null ? '—' : d.utilization_pct + '%'}</span>
              {d.temperature_c != null && <span>{d.temperature_c} °C</span>}
              {d.power_mw != null && <span>{(d.power_mw / 1000).toFixed(1)} W</span>}
            </div>
            <details className="font-mono-code text-xs text-[var(--text-secondary)]">
              <summary className="cursor-pointer py-1">UUID · {d.uuid.slice(0, 12)}…{d.uuid.slice(-8)}</summary>
              <div className="wrap-anywhere select-all py-1">{d.uuid}</div>
            </details>
          </div>
        );
      })}
      {missing.map(l => (
        <div key={l.device_uuid} className="break-all text-caption">
          <p>{t('gpu.held')}</p>{l.device_uuid} <LeaseLink lease={l} />
        </div>
      ))}
    </div>
  );
}

function isObject(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

// The JSON template remains the single source of truth, including custom fields.
export function GpuFields({ template, setTemplate }: { template: string; setTemplate: (text: string) => void }) {
  const { t } = useI18n();
  let parsed: unknown;
  try { parsed = JSON.parse(template); } catch { return null; }
  if (!isObject(parsed)) return null;
  const { gpu, ...rest } = parsed;
  const update = (next?: Record<string, unknown>) =>
    setTemplate(JSON.stringify(next ? { ...rest, gpu: next } : rest, null, 2));
  if (gpu === undefined) return (
    <button type="button" className="rf-btn rf-btn-sm rf-btn-ghost mb-2" onClick={() => update({ count: 1 })}>
      <Cpu className="h-4 w-4" /> {t('gpu.add')}
    </button>
  );
  if (!isObject(gpu)) return null;
  return (
    <div className="mb-4 space-y-3 border-y border-[var(--border)] py-3">
      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
        {(['count', 'min_memory_mib', 'min_free_mib', 'model'] as const).map(field => (
          <label key={field} className="space-y-1 text-caption">
            <span>{t(`gpu.${field}`)}</span>
            <input className="rf-input" type={field === 'model' ? 'text' : 'number'}
              min={field === 'count' ? 1 : 0} max={field === 'count' ? 128 : undefined}
              placeholder={field.startsWith('min_') ? '0' : undefined}
              value={String(gpu[field] ?? '')}
              onChange={e => {
                const raw = e.target.value;
                update({ ...gpu, [field]: !raw ? undefined : field === 'model' ? raw : Number(raw) });
              }} />
          </label>
        ))}
      </div>
      <div className="flex flex-wrap items-center justify-between gap-2 text-caption text-[var(--text-secondary)]">
        <span>{t('gpu.note')}</span>
        <button className="rf-btn rf-btn-sm rf-btn-ghost" type="button" onClick={() => update()}>{t('gpu.remove')}</button>
      </div>
    </div>
  );
}
