import { describe, expect, it } from 'vitest';
import { resolveSchemaProp, validateParamsAgainstSchema } from '../lib/schemaForm';

describe('schemaForm', () => {
  it('resolves nullable anyOf and enum metadata', () => {
    const resolved = resolveSchemaProp({
      anyOf: [{ type: 'integer', minimum: 1, maximum: 10 }, { type: 'null' }],
      default: 3,
      description: 'retry count',
    });
    expect(resolved.type).toBe('integer');
    expect(resolved.nullable).toBe(true);
    expect(resolved.minimum).toBe(1);
    expect(resolved.maximum).toBe(10);
    expect(resolved.defaultValue).toBe(3);
  });

  it('validates required fields, types, enums, nullability, and numeric bounds', () => {
    const schema = {
      type: 'object',
      required: ['env', 'limit'],
      properties: {
        env: { type: 'string', enum: ['dev', 'prod'] },
        limit: { type: 'integer', minimum: 1, maximum: 100 },
        note: { anyOf: [{ type: 'string' }, { type: 'null' }] },
        dry_run: { type: 'boolean' },
      },
    };

    expect(validateParamsAgainstSchema(schema, { env: 'prod', limit: 10, note: null, dry_run: true })).toEqual([]);

    const errs = validateParamsAgainstSchema(schema, {
      env: 'staging',
      limit: 150,
      dry_run: 'nope',
    });
    expect(errs.some((e) => e.includes('env'))).toBe(true);
    expect(errs.some((e) => e.includes('limit'))).toBe(true);
    expect(errs.some((e) => e.includes('dry_run'))).toBe(true);

    const missing = validateParamsAgainstSchema(schema, { env: 'dev' });
    expect(missing).toEqual(['limit: is required']);
  });
});
