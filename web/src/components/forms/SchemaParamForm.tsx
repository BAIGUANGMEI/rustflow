import { useEffect, useRef, useState } from 'react';
import { resolveSchemaProp, validateParamsAgainstSchema } from '../../lib/schemaForm';
import { useI18n } from '../../i18n';
import { SegmentedControl, Select } from '../ui/Primitives';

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
  const [fieldTexts, setFieldTexts] = useState<Record<string, string>>({});
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const beforeNull = useRef(new Map<string, unknown>());

  useEffect(() => {
    if (mode === 'form') {
      setRawJson(JSON.stringify(value ?? {}, null, 2));
      setJsonError('');
      setFieldTexts((prev) => {
        const next: Record<string, string> = Object.create(null);
        for (const [k, spec] of entries) {
          const info = resolveSchemaProp(spec, schema);
          if (info.type === 'object' || info.type === 'array' || info.type === 'any') {
            if (Object.hasOwn(fieldErrors, k)) {
              next[k] = prev[k] ?? '';
            } else {
              const cur = Object.hasOwn(value, k) ? value[k] : undefined;
              next[k] = cur !== undefined ? JSON.stringify(cur, null, 2) : '';
            }
          }
        }
        return next;
      });
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [mode, value, schema]);

  const validationErrors = validateParamsAgainstSchema(schema, value);
  const activeFieldErrors = Object.values(fieldErrors).filter(Boolean);
  const combinedErrors = jsonError
    ? [jsonError]
    : [...activeFieldErrors, ...validationErrors];

  useEffect(() => {
    onErrorsChange?.(combinedErrors);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [JSON.stringify(combinedErrors)]);

  const switchMode = (next: 'form' | 'json') => {
    if (next === 'form' && jsonError) return;
    if (next === 'json' && activeFieldErrors.length > 0) return;
    setMode(next);
  };

  const updateField = (key: string, nextVal: unknown) => {
    const next = { ...value, [key]: nextVal };
    if (nextVal === undefined) delete next[key];
    onChange(next);
  };

  const clearFieldError = (key: string) => {
    setFieldErrors((prev) => {
      if (!Object.hasOwn(prev, key)) return prev;
      const next = { ...prev };
      delete next[key];
      return next;
    });
  };

  const toggleNull = (key: string, current: unknown) => {
    clearFieldError(key);
    if (current === null) {
      updateField(key, beforeNull.current.get(key));
      beforeNull.current.delete(key);
    } else {
      beforeNull.current.set(key, current);
      updateField(key, null);
    }
  };

  const handleFieldJsonChange = (key: string, raw: string) => {
    setFieldTexts((prev) => ({ ...prev, [key]: raw }));
    const trimmed = raw.trim();
    if (!trimmed) {
      clearFieldError(key);
      updateField(key, undefined);
      return;
    }
    try {
      const parsed = JSON.parse(trimmed);
      clearFieldError(key);
      updateField(key, parsed);
    } catch {
      setFieldErrors((prev) => ({ ...prev, [key]: `${key}: ${t('label.invalidJson')}` }));
    }
  };

  const handleJsonChange = (txt: string) => {
    setRawJson(txt);
    try {
      const parsed = JSON.parse(txt || '{}');
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        setJsonError(t('label.paramsObject'));
        return;
      }
      setJsonError('');
      setFieldErrors({});
      beforeNull.current.clear();
      onChange(parsed as Record<string, unknown>);
    } catch {
      setJsonError(t('label.invalidJson'));
    }
  };

  return (
    <div className="flex flex-col gap-2.5">
      {entries.length > 0 && (
        <div className="flex items-center justify-end">
          <SegmentedControl
            size="xs"
            ariaLabel="Parameter editor mode"
            value={mode}
            onChange={switchMode}
            options={[
              { value: 'form', label: t('btn.formMode') },
              { value: 'json', label: t('btn.jsonMode') },
            ]}
          />
        </div>
      )}

      {entries.length === 0 && (
        <p className="m-0 text-[11.5px] text-[var(--text-muted)]">{t('dep.noSchemaHint')}</p>
      )}

      {mode === 'form' && entries.length > 0 ? (
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          {entries.map(([key, spec]) => {
            const info = resolveSchemaProp(spec, schema);
            const cur = Object.hasOwn(value, key) ? value[key] : undefined;
            const isReq = required.has(key);
            const choices = info.enumValues ?? (info.type === 'boolean' ? [true, false] : null);
            const numeric = info.type === 'integer' || info.type === 'number';
            const json = !choices && (info.type === 'object' || info.type === 'array' || info.type === 'any');
            const isNull = info.nullable && cur === null;
            const options = choices && info.nullable && !choices.includes(null) ? [...choices, null] : choices;

            return (
              <div key={key} className={`flex min-w-0 flex-col gap-1 ${json ? 'sm:col-span-2' : ''}`}>
                <div className="flex items-center justify-between gap-2 text-[11.5px] font-medium text-[var(--text-secondary)]">
                  <span className="break-all">
                    {key}{json && ` (${info.type === 'any' ? 'json' : info.type})`}
                    {isReq && <span className="text-[var(--bad)]"> *</span>}
                  </span>
                  {!choices && info.nullable && (
                    <label className="flex cursor-pointer items-center gap-1 font-mono-code">
                      <input
                        type="checkbox"
                        aria-label={`${key}: null`}
                        className="accent-[var(--accent)]"
                        checked={isNull}
                        onChange={() => toggleNull(key, cur)}
                      />
                      null
                    </label>
                  )}
                </div>
                {options ? (
                  <Select
                    ariaLabel={key}
                    className="w-full"
                    placeholder={isReq ? t('label.selectValue') : '—'}
                    value={cur === undefined ? '' : JSON.stringify(cur)}
                    onValueChange={(val) => updateField(key, val === '' ? undefined : JSON.parse(val))}
                    options={[
                      ...(!isReq ? [{ value: '', label: '—' }] : []),
                      ...options.map((item) => ({
                        value: JSON.stringify(item),
                        label: typeof item === 'string' && item !== 'null' && item !== ''
                          ? item : JSON.stringify(item),
                      })),
                    ]}
                  />
                ) : json ? (
                  <textarea
                    rows={3}
                    aria-label={key}
                    disabled={isNull}
                    className="rf-input font-mono-code disabled:opacity-60"
                    placeholder={info.description || (info.type === 'any' ? 'JSON value' : '')}
                    value={Object.hasOwn(fieldTexts, key) ? fieldTexts[key] : JSON.stringify(cur, null, 2) ?? ''}
                    onChange={(e) => handleFieldJsonChange(key, e.target.value)}
                  />
                ) : (
                  <input
                    type={numeric ? 'number' : 'text'}
                    aria-label={key}
                    disabled={isNull}
                    step={numeric ? (info.type === 'integer' ? 1 : 'any') : undefined}
                    min={info.minimum}
                    max={info.maximum}
                    className={`rf-input disabled:opacity-60 ${numeric ? 'font-mono-code' : ''}`}
                    value={cur == null ? '' : String(cur)}
                    placeholder={isNull ? 'null' : info.description || ''}
                    onChange={(e) => {
                      const raw = e.target.value;
                      if (raw === '' && (numeric || !isReq)) updateField(key, undefined);
                      else updateField(key, numeric ? Number(raw) : raw);
                    }}
                  />
                )}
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

      {combinedErrors.length > 0 && (
        <div className="rounded-lg border border-[var(--bad)]/40 bg-[var(--bad-soft)] px-3 py-2 text-[11.5px] text-[var(--bad)]">
          {combinedErrors.join(' · ')}
        </div>
      )}
    </div>
  );
}
