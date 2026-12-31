import { useEffect, useId, useRef, useState } from 'react';
import { ArrowDown, ArrowUp, Folder, GitBranch, Globe, HardDriveDownload, Plus, Trash2 } from 'lucide-react';
import type { BlockDocument, PullStep } from '../../types/api';
import { useI18n } from '../../i18n';
import { SegmentedControl } from '../ui/Primitives';

const STEP_KINDS: PullStep['kind'][] = [
  'git_clone',
  's3_pull',
  'http_archive',
  'set_working_directory',
];

const DOWNLOAD_LIMITS = { max_bytes: 100 * 1024 * 1024, max_files: 10_000 };

const STEP_FIELDS: Record<PullStep['kind'], string[]> = {
  git_clone: ['repository', 'branch', 'commit', 'credentials_block', 'directory'],
  s3_pull: ['bucket', 'prefix', 's3_bucket_block', 'credentials_block', 'directory'],
  http_archive: ['url', 'credentials_block', 'directory'],
  set_working_directory: ['directory'],
};

function pullStepsError(steps: unknown, t: ReturnType<typeof useI18n>['t']): string {
  if (!Array.isArray(steps)) return t('pull.invalidArray');
  for (const [index, step] of steps.entries()) {
    const row = String(index + 1);
    if (!step || !STEP_KINDS.includes(step.kind)) return t('pull.invalidKind', { row });
    const kind: PullStep['kind'] = step.kind;
    for (const [field, value] of Object.entries(step)) {
      if (field === 'kind') continue;
      if ((field === 'max_bytes' || field === 'max_files') && (kind === 'http_archive' || kind === 's3_pull')) {
        const limit = DOWNLOAD_LIMITS[field];
        if (value !== null && (typeof value !== 'number' || !Number.isInteger(value) || value < 1 || value > limit)) {
          return t('pull.invalidLimit', { row, field, limit: String(limit) });
        }
        continue;
      }
      if (!STEP_FIELDS[kind].includes(field) ||
        (typeof value !== 'string' && (value !== null || field === 'prefix'))) {
        return t('pull.invalidField', { row, field });
      }
    }
    if (kind === 's3_pull') {
      if (!step.bucket?.trim() && !step.s3_bucket_block?.trim()) return t('pull.bucketRequired', { row });
    } else if (kind === 'http_archive') {
      try {
        const url = new URL(step.url);
        if (!/^https?:\/\//i.test(step.url.trim()) || !url.hostname || url.port === '0') {
          return t('pull.invalidUrl', { row });
        }
      } catch {
        return t('pull.invalidUrl', { row });
      }
    } else {
      const field = kind === 'git_clone' ? 'repository' : 'directory';
      if (!step[field]?.trim()) return t('pull.invalidField', { row, field });
    }
  }
  return '';
}

function defaultStep(kind: PullStep['kind']): PullStep {
  if (kind === 'git_clone') {
    return { kind: 'git_clone', repository: '', branch: 'main', commit: null, directory: null, credentials_block: null };
  }
  if (kind === 's3_pull') {
    return { kind: 's3_pull', bucket: '', prefix: '', s3_bucket_block: null, credentials_block: null, directory: null };
  }
  if (kind === 'http_archive') {
    return { kind: 'http_archive', url: '', credentials_block: null, directory: null };
  }
  return { kind: 'set_working_directory', directory: '.' };
}

function stepMeta(kind: PullStep['kind'], t: (k: 'pull.gitClone' | 'pull.s3Pull' | 'pull.httpArchive' | 'pull.setCwd') => string) {
  if (kind === 'git_clone') return { label: t('pull.gitClone'), icon: GitBranch, color: 'var(--accent)' };
  if (kind === 's3_pull') return { label: t('pull.s3Pull'), icon: HardDriveDownload, color: 'var(--info)' };
  if (kind === 'http_archive') return { label: t('pull.httpArchive'), icon: Globe, color: 'var(--violet)' };
  return { label: t('pull.setCwd'), icon: Folder, color: 'var(--ok)' };
}

function PullTextField({ label, value, placeholder, list, wide, onChange }: {
  label: string;
  value?: string | null;
  placeholder?: string;
  list?: string;
  wide?: boolean;
  onChange: (value: string) => void;
}) {
  return (
    <label className={`block text-[11px] text-[var(--text-muted)]${wide ? ' sm:col-span-2' : ''}`}>
      {label}
      <input
        className="rf-input font-mono-code"
        list={list}
        value={value ?? ''}
        placeholder={placeholder}
        onChange={(e) => onChange(e.target.value)}
      />
    </label>
  );
}

export function PullStepsBuilder({
  steps,
  onChange,
  onErrorChange,
  blocks = [],
}: {
  steps: PullStep[];
  onChange: (next: PullStep[]) => void;
  onErrorChange?: (err: string) => void;
  blocks?: BlockDocument[];
}) {
  const { t } = useI18n();
  const [mode, setMode] = useState<'visual' | 'json'>('visual');
  const [rawJson, setRawJson] = useState(() => JSON.stringify(steps, null, 2));
  const [jsonErr, setJsonErr] = useState('');
  const skipNextSync = useRef(false);

  useEffect(() => {
    if (skipNextSync.current) {
      skipNextSync.current = false;
      return;
    }
    setRawJson(JSON.stringify(steps, null, 2));
    setJsonErr('');
  }, [mode, steps]);

  const error = jsonErr || pullStepsError(steps, t);
  useEffect(() => {
    onErrorChange?.(error);
  }, [error, onErrorChange]);

  const blockList = useId();

  const updateStep = (idx: number, patch: Partial<PullStep>) => {
    onChange(steps.map((s, i) => (i === idx ? ({ ...s, ...patch } as PullStep) : s)));
  };

  const moveStep = (idx: number, delta: number) => {
    const target = idx + delta;
    if (target < 0 || target >= steps.length) return;
    const copy = [...steps];
    const [item] = copy.splice(idx, 1);
    copy.splice(target, 0, item);
    onChange(copy);
  };

  const removeStep = (idx: number) => {
    onChange(steps.filter((_, i) => i !== idx));
  };

  const addStep = (kind: PullStep['kind']) => {
    onChange([...steps, defaultStep(kind)]);
  };

  const handleJsonChange = (txt: string) => {
    setRawJson(txt);
    try {
      const parsed: unknown = JSON.parse(txt);
      const issue = pullStepsError(parsed, t);
      if (issue) {
        setJsonErr(issue);
        return;
      }
      setJsonErr('');
      skipNextSync.current = true;
      onChange(parsed as PullStep[]);
    } catch {
      setJsonErr(t('label.invalidJson'));
    }
  };

  return (
    <div className="flex flex-col gap-2.5 rounded-xl border border-[var(--border)] bg-[var(--surface-2)] p-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-1.5">
          {STEP_KINDS.map((kind) => {
            const meta = stepMeta(kind, t);
            const Icon = meta.icon;
            return (
              <button
                key={kind}
                type="button"
                disabled={Boolean(jsonErr)}
                onClick={() => addStep(kind)}
                className="rf-btn rf-btn-ghost rf-btn-xs bg-[var(--surface)]"
              >
                <Plus className="h-3 w-3" />
                <Icon className="h-3 w-3" style={{ color: meta.color }} />
                <span>{meta.label}</span>
              </button>
            );
          })}
        </div>
        <SegmentedControl
          size="xs"
          ariaLabel={t('pull.editorMode')}
          value={mode}
          onChange={(next) => {
            if (next === 'visual' && jsonErr) return;
            setMode(next);
          }}
          options={[
            { value: 'visual', label: t('btn.visualMode') },
            { value: 'json', label: t('btn.jsonMode') },
          ]}
        />
      </div>

      {mode === 'json' ? (
        <div className="flex flex-col gap-1.5">
          <textarea
            rows={6}
            value={rawJson}
            onChange={(e) => handleJsonChange(e.target.value)}
            className="rf-input font-mono-code text-[11.5px]"
            aria-label={t('pull.rawJson')}
          />
          {jsonErr && (
            <button type="button" className="rf-btn rf-btn-ghost rf-btn-xs self-start" onClick={() => {
              setRawJson(JSON.stringify(steps, null, 2));
              setJsonErr('');
            }}>
              {t('pull.restore')}
            </button>
          )}
        </div>
      ) : steps.length === 0 ? (
        <p className="m-0 rounded-lg border border-dashed border-[var(--border-strong)] px-3 py-4 text-center text-[11.5px] text-[var(--text-muted)]">
          {t('pull.empty')}
        </p>
      ) : (
        <div className="flex flex-col gap-2">
          {steps.map((step, idx) => {
            const meta = stepMeta(step.kind, t);
            const Icon = meta.icon;
            return (
              <div
                key={idx}
                className="rounded-lg border border-[var(--border)] bg-[var(--surface)] p-3"
              >
                <div className="mb-2 flex items-center justify-between">
                  <div className="flex items-center gap-2 text-[12px] font-semibold text-[var(--text)]">
                    <span className="rounded bg-[var(--surface-3)] px-1.5 py-0.5 font-mono-code text-[10px] text-[var(--text-muted)]">
                      #{idx + 1}
                    </span>
                    <Icon className="h-3.5 w-3.5" style={{ color: meta.color }} />
                    <span>{meta.label}</span>
                  </div>
                  <div className="flex items-center gap-1">
                    <button
                      type="button"
                      disabled={idx === 0}
                      onClick={() => moveStep(idx, -1)}
                      aria-label={t('pull.up')}
                      title={t('pull.up')}
                      className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                    >
                      <ArrowUp className="h-3 w-3" />
                    </button>
                    <button
                      type="button"
                      disabled={idx === steps.length - 1}
                      onClick={() => moveStep(idx, 1)}
                      aria-label={t('pull.down')}
                      title={t('pull.down')}
                      className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                    >
                      <ArrowDown className="h-3 w-3" />
                    </button>
                    <button
                      type="button"
                      onClick={() => removeStep(idx)}
                      aria-label={t('pull.remove')}
                      title={t('pull.remove')}
                      className="rf-btn rf-btn-danger rf-btn-xs rf-btn-icon"
                    >
                      <Trash2 className="h-3 w-3" />
                    </button>
                  </div>
                </div>

                <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                  {step.kind === 'git_clone' && (
                    <>
                      <PullTextField wide label={t('pull.repository')} value={step.repository}
                        placeholder="https://github.com/org/repo.git"
                        onChange={(repository) => updateStep(idx, { repository })} />
                      <PullTextField label={t('pull.branch')} value={step.branch} placeholder="main"
                        onChange={(value) => updateStep(idx, { branch: value || null })} />
                      <PullTextField label={t('pull.commit')} value={step.commit} placeholder={t('pull.optionalSha')}
                        onChange={(value) => updateStep(idx, { commit: value || null })} />
                    </>
                  )}
                  {step.kind === 's3_pull' && (
                    <>
                      <PullTextField label={t('pull.bucket')} value={step.bucket} placeholder="my-flows-bucket"
                        onChange={(value) => updateStep(idx, { bucket: value || null })} />
                      <PullTextField label={t('pull.prefix')} value={step.prefix} placeholder="releases/v1/"
                        onChange={(prefix) => updateStep(idx, { prefix })} />
                      <PullTextField label={t('pull.s3Block')} value={step.s3_bucket_block}
                        list={`${blockList}-s3-bucket`} placeholder="flows"
                        onChange={(value) => updateStep(idx, { s3_bucket_block: value || null })} />
                    </>
                  )}
                  {step.kind === 'http_archive' && (
                    <PullTextField wide label={t('pull.url')} value={step.url}
                      placeholder="https://example.com/flows.zip"
                      onChange={(url) => updateStep(idx, { url })} />
                  )}
                  {step.kind !== 'set_working_directory' && (
                    <PullTextField label={t('pull.credentialsBlock')} value={step.credentials_block}
                      list={`${blockList}-${step.kind === 's3_pull' ? 'aws-credentials' : 'secret-credential'}`}
                      placeholder={step.kind === 's3_pull' ? 'aws' : step.kind === 'git_clone' ? 'git-token' : 'archive-token'}
                      onChange={(value) => updateStep(idx, { credentials_block: value || null })} />
                  )}
                  <PullTextField
                    wide={step.kind === 's3_pull' || step.kind === 'set_working_directory'}
                    label={t('pull.directory')} value={step.directory}
                    placeholder={step.kind === 'set_working_directory' ? 'src/flows' : t('pull.optionalDir')}
                    onChange={(value) => updateStep(idx, {
                      directory: step.kind === 'set_working_directory' ? value : value || null,
                    })}
                  />
                </div>

                {(step.kind === 's3_pull' || step.kind === 'http_archive') && (
                  <div className="mt-2 grid grid-cols-1 gap-2 sm:grid-cols-2">
                    {(['max_bytes', 'max_files'] as const).map((field) => (
                      <label key={field} className="text-[11px] text-[var(--text-muted)]">
                        {t(field === 'max_bytes' ? 'pull.maxBytes' : 'pull.maxFiles')}
                        <input
                          type="number"
                          min={1}
                          max={DOWNLOAD_LIMITS[field]}
                          step={1}
                          className="rf-input font-mono-code"
                          placeholder={String(DOWNLOAD_LIMITS[field])}
                          value={step[field] ?? ''}
                          onChange={(e) => {
                            const input = e.currentTarget;
                            const value = input.validity.badInput ? 0 : input.value === '' ? null : input.valueAsNumber;
                            updateStep(idx, { [field]: value });
                          }}
                        />
                      </label>
                    ))}
                    <p className="m-0 text-[11px] text-[var(--text-muted)] sm:col-span-2">{t('pull.limitsHint')}</p>
                  </div>
                )}
              </div>
            );
          })}
        </div>
      )}

      {error && <div role="alert" className="break-words text-[11.5px] text-[var(--bad)]">{error}</div>}
      {['secret-credential', 's3-bucket', 'aws-credentials'].map((slug) => (
        <datalist key={slug} id={`${blockList}-${slug}`}>
          {blocks.filter((block) => block.block_type_slug === slug).map((block) => (
            <option key={block.id} value={block.name} />
          ))}
        </datalist>
      ))}
    </div>
  );
}
