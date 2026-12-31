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

  useEffect(() => {
    onErrorChange?.(jsonErr);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [jsonErr]);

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
      const parsed = JSON.parse(txt || '[]');
      if (!Array.isArray(parsed)) {
        setJsonErr('Pull steps must be a JSON array');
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
          ariaLabel="Pull steps editor mode"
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
            aria-label="Pull steps JSON"
          />
          {jsonErr && <div className="text-[11.5px] text-[var(--bad)]">{jsonErr}</div>}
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
                      aria-label="Move up"
                      title="Move up"
                      className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                    >
                      <ArrowUp className="h-3 w-3" />
                    </button>
                    <button
                      type="button"
                      disabled={idx === steps.length - 1}
                      onClick={() => moveStep(idx, 1)}
                      aria-label="Move down"
                      title="Move down"
                      className="rf-btn rf-btn-ghost rf-btn-xs rf-btn-icon"
                    >
                      <ArrowDown className="h-3 w-3" />
                    </button>
                    <button
                      type="button"
                      onClick={() => removeStep(idx)}
                      aria-label="Remove step"
                      title="Remove step"
                      className="rf-btn rf-btn-danger rf-btn-xs rf-btn-icon"
                    >
                      <Trash2 className="h-3 w-3" />
                    </button>
                  </div>
                </div>

                {step.kind === 'git_clone' && (
                  <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                    <div className="sm:col-span-2">
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.repository')}</label>
                      <input
                        className="rf-input font-mono-code"
                        value={step.repository}
                        placeholder="https://github.com/org/repo.git"
                        onChange={(e) => updateStep(idx, { repository: e.target.value })}
                      />
                    </div>
                    <div>
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.branch')}</label>
                      <input
                        className="rf-input font-mono-code"
                        value={step.branch ?? ''}
                        placeholder="main"
                        onChange={(e) => updateStep(idx, { branch: e.target.value || null })}
                      />
                    </div>
                    <div>
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.commit')}</label>
                      <input
                        className="rf-input font-mono-code"
                        value={step.commit ?? ''}
                        placeholder="optional sha"
                        onChange={(e) => updateStep(idx, { commit: e.target.value || null })}
                      />
                    </div>
                    <div>
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.directory')}</label>
                      <input
                        className="rf-input font-mono-code"
                        value={step.directory ?? ''}
                        placeholder="optional subdir"
                        onChange={(e) => updateStep(idx, { directory: e.target.value || null })}
                      />
                    </div>
                    <div>
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.credentialsBlock')}</label>
                      <input
                        list={`${blockList}-secret-credential`}
                        aria-label={t('pull.credentialsBlock')}
                        className="rf-input font-mono-code"
                        value={step.credentials_block ?? ''}
                        placeholder="git-token"
                        onChange={(e) => updateStep(idx, { credentials_block: e.target.value || null })}
                      />
                    </div>
                  </div>
                )}

                {step.kind === 's3_pull' && (
                  <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                    <div>
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.bucket')}</label>
                      <input
                        className="rf-input font-mono-code"
                        value={step.bucket ?? ''}
                        placeholder="my-flows-bucket"
                        onChange={(e) => updateStep(idx, { bucket: e.target.value || null })}
                      />
                    </div>
                    <div>
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.prefix')}</label>
                      <input
                        className="rf-input font-mono-code"
                        value={step.prefix}
                        placeholder="releases/v1/"
                        onChange={(e) => updateStep(idx, { prefix: e.target.value })}
                      />
                    </div>
                    <div>
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.s3Block')}</label>
                      <input
                        list={`${blockList}-s3-bucket`}
                        aria-label={t('pull.s3Block')}
                        className="rf-input font-mono-code"
                        value={step.s3_bucket_block ?? ''}
                        placeholder="flows"
                        onChange={(e) => updateStep(idx, { s3_bucket_block: e.target.value || null })}
                      />
                    </div>
                    <div>
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.credentialsBlock')}</label>
                      <input
                        list={`${blockList}-aws-credentials`}
                        aria-label={t('pull.credentialsBlock')}
                        className="rf-input font-mono-code"
                        value={step.credentials_block ?? ''}
                        placeholder="aws"
                        onChange={(e) => updateStep(idx, { credentials_block: e.target.value || null })}
                      />
                    </div>
                  </div>
                )}

                {step.kind === 'http_archive' && (
                  <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                    <div className="sm:col-span-2">
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.url')}</label>
                      <input
                        className="rf-input font-mono-code"
                        value={step.url}
                        placeholder="https://example.com/flows.zip"
                        onChange={(e) => updateStep(idx, { url: e.target.value })}
                      />
                    </div>
                    <div>
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.directory')}</label>
                      <input
                        className="rf-input font-mono-code"
                        value={step.directory ?? ''}
                        placeholder="optional subdir"
                        onChange={(e) => updateStep(idx, { directory: e.target.value || null })}
                      />
                    </div>
                    <div>
                      <label className="text-[11px] text-[var(--text-muted)]">{t('pull.credentialsBlock')}</label>
                      <input
                        list={`${blockList}-secret-credential`}
                        aria-label={t('pull.credentialsBlock')}
                        className="rf-input font-mono-code"
                        value={step.credentials_block ?? ''}
                        placeholder="archive-token"
                        onChange={(e) => updateStep(idx, { credentials_block: e.target.value || null })}
                      />
                    </div>
                  </div>
                )}

                {step.kind === 'set_working_directory' && (
                  <div>
                    <label className="text-[11px] text-[var(--text-muted)]">{t('pull.directory')}</label>
                    <input
                      className="rf-input font-mono-code"
                      value={step.directory}
                      placeholder="src/flows"
                      onChange={(e) => updateStep(idx, { directory: e.target.value })}
                    />
                  </div>
                )}
              </div>
            );
          })}
        </div>
      )}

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
