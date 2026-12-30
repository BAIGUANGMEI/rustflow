import { useEffect, useState } from 'react';
import { resolveSchemaProp, validateParamsAgainstSchema } from '../../lib/schemaForm';
import { useI18n } from '../../i18n';

export function SchemaParamForm({
  schema,
  value,
  onChange,
  onErrorsChange,
}: {
  schema: Record<string, unknown> | null | undefined;
  value: Record<string, unknown>;
  onChange: (next: Record<string, unknown>) => void;
  onErrorsChange?: (errors: string[]) => void;
}) {
  const { t } = useI18n();
  const props =
    schema && typeof schema === 'object' && schema.properties && typeof schema.properties === 'object'
      ? (schema.properties as Record<string, unknown>)
      : {};
  const entries = Object.entries(props);
  const required = new Set<string>(
    schema && Array.isArray(schema.required) ? (schema.required as string[]) : []
  );

  const [mode, setMode] = useState<'form' | 'json'>(entries.length > 0 ? 'form' : 'json');
  const [rawJson, setRawJson] = useState(() => JSON.stringify(value ?? {}, null, 2));
  const [jsonError, setJsonError] = useState('');

  useEffect(() => {
    if (mode === 'form') {
      setRawJson(JSON.stringify(value ?? {}, null, 2));
      setJsonError('');
    }
  }, [mode, value]);

  const validationErrors = validateParamsAgainstSchema(schema, value);
  useEffect(() => {
    onErrorsChange?.(jsonError ? [jsonError] : validationErrors);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [jsonError, JSON.stringify(validationErrors)]);

  const switchMode = (next: 'form' | 'json') => {
    if (next === 'form' && jsonError) return;
    setMode(next);
  };

  const updateField = (key: string, nextVal: unknown) => {
    const next = { ...value };
    if (nextVal === undefined) delete next[key];
    else next[key] = nextVal;
    onChange(next);
  };

  const handleJsonChange = (txt: string) => {
    setRawJson(txt);
    try {
      const parsed = JSON.parse(txt || '{}');
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        setJsonError('Parameters must be a JSON object');
        return;
      }
      setJsonError('');
      onChange(parsed as Record<string, unknown>);
    } catch {
      setJsonError(t('label.invalidJson'));
    }
  };

  return (
    <div className="flex flex-col gap-2.5">
      {entries.length > 0 && (
        <div className="flex items-center justify-end gap-1">
          <button
            type="button"
            onClick={() => switchMode('form')}
            className={`rf-btn rf-btn-xs ${mode === 'form' ? 'rf-btn-primary' : 'rf-btn-ghost'}`}
          >
            {t('btn.formMode')}
          </button>
          <button
            type="button"
            onClick={() => switchMode('json')}
            className={`rf-btn rf-btn-xs ${mode === 'json' ? 'rf-btn-primary' : 'rf-btn-ghost'}`}
          >
            {t('btn.jsonMode')}
          </button>
        </div>
      )}

      {entries.length === 0 && (
        <p className="m-0 text-[11.5px] text-[var(--text-muted)]">{t('dep.noSchemaHint')}</p>
      )}

      {mode === 'form' && entries.length > 0 ? (
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          {entries.map(([key, spec]) => {
            const info = resolveSchemaProp(spec);
            const cur = value[key] !== undefined ? value[key] : info.defaultValue;
            const isReq = required.has(key);

            if (info.enumValues) {
              return (
                <div key={key} className="flex flex-col gap-1">
                  <label className="text-[11.5px] font-medium text-[var(--text-secondary)]">
                    {key}
                    {isReq && <span className="text-[var(--bad)]"> *</span>}
                  </label>
                  <select
                    className="rf-select"
                    value={cur === undefined ? '' : JSON.stringify(cur)}
                    onChange={(e) => {
                      if (e.target.value === '') updateField(key, undefined);
                      else updateField(key, JSON.parse(e.target.value));
                    }}
                  >
                    {!isReq && <option value="">—</option>}
                    {info.enumValues.map((ev) => (
                      <option key={JSON.stringify(ev)} value={JSON.stringify(ev)}>
                        {String(ev)}
                      </option>
                    ))}
                  </select>
                </div>
              );
            }

            if (info.type === 'boolean') {
              return (
                <label
                  key={key}
                  className="flex cursor-pointer items-center gap-2 rounded-lg border border-[var(--border)] bg-[var(--surface-2)] px-3 py-2 text-[12px]"
                >
                  <input
                    type="checkbox"
                    checked={Boolean(cur)}
                    onChange={(e) => updateField(key, e.target.checked)}
                    className="h-3.5 w-3.5 accent-[var(--accent)]"
                  />
                  <span className="font-medium text-[var(--text)]">{key}</span>
                  {isReq && <span className="text-[var(--bad)]">*</span>}
                </label>
              );
            }

            if (info.type === 'integer' || info.type === 'number') {
              return (
                <div key={key} className="flex flex-col gap-1">
                  <label className="text-[11.5px] font-medium text-[var(--text-secondary)]">
                    {key}
                    {isReq && <span className="text-[var(--bad)]"> *</span>}
                  </label>
                  <input
                    type="number"
                    step={info.type === 'integer' ? 1 : 'any'}
                    min={info.minimum}
                    max={info.maximum}
                    className="rf-input font-mono-code"
                    value={cur === undefined || cur === null ? '' : String(cur)}
                    onChange={(e) =>
                      updateField(key, e.target.value === '' ? undefined : Number(e.target.value))
                    }
                  />
                </div>
              );
            }

            if (info.type === 'object' || info.type === 'array') {
              return (
                <div key={key} className="flex flex-col gap-1 sm:col-span-2">
                  <label className="text-[11.5px] font-medium text-[var(--text-secondary)]">
                    {key} ({info.type})
                    {isReq && <span className="text-[var(--bad)]"> *</span>}
                  </label>
                  <textarea
                    rows={3}
                    className="rf-input font-mono-code"
                    defaultValue={cur !== undefined ? JSON.stringify(cur, null, 2) : ''}
                    onBlur={(e) => {
                      const raw = e.target.value.trim();
                      if (!raw) {
                        updateField(key, undefined);
                        return;
                      }
                      try {
                        updateField(key, JSON.parse(raw));
                        setJsonError('');
                      } catch {
                        setJsonError(`${key}: ${t('label.invalidJson')}`);
                      }
                    }}
                  />
                </div>
              );
            }

            return (
              <div key={key} className="flex flex-col gap-1">
                <label className="text-[11.5px] font-medium text-[var(--text-secondary)]">
                  {key}
                  {isReq && <span className="text-[var(--bad)]"> *</span>}
                </label>
                <input
                  type="text"
                  className="rf-input font-mono-code"
                  value={cur === undefined || cur === null ? '' : String(cur)}
                  placeholder={info.description || ''}
                  onChange={(e) =>
                    updateField(key, e.target.value === '' && !isReq ? undefined : e.target.value)
                  }
                />
              </div>
            );
          })}
        </div>
      ) : (
        <textarea
          rows={5}
          value={rawJson}
          onChange={(e) => handleJsonChange(e.target.value)}
          className="rf-input font-mono-code text-[12px]"
          aria-label="Parameters JSON"
        />
      )}

      {(jsonError || validationErrors.length > 0) && (
        <div className="rounded-lg border border-[var(--bad)]/40 bg-[var(--bad-soft)] px-3 py-2 text-[11.5px] text-[var(--bad)]">
          {jsonError || validationErrors.join(' · ')}
        </div>
      )}
    </div>
  );
}
