import { describe, expect, it } from 'vitest';
import {
  resolveSchemaProp,
  seedParamsFromSchema,
  validateParamsAgainstSchema,
} from '../lib/schemaForm';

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

  it('resolves $ref, guards cycles, handles untyped & multi-branch anyOf, and seeds defaults', () => {
    const schema = {
      type: 'object',
      $defs: {
        Mode: { type: 'string', enum: ['fast', 'safe'], default: 'fast', description: 'mode desc' },
        Node: { $ref: '#/$defs/Node' },
      },
      properties: {
        mode: { $ref: '#/$defs/Mode', default: 'safe' },
        dynamic: { anyOf: [{ type: 'string' }, { type: 'integer' }, { type: 'null' }] },
        anything: {},
        cyclic: { $ref: '#/$defs/Node' },
        retries: { type: 'integer', default: 2 },
      },
      required: ['mode'],
    };

    const modeInfo = resolveSchemaProp(schema.properties.mode, schema);
    expect(modeInfo.type).toBe('string');
    expect(modeInfo.enumValues).toEqual(['fast', 'safe']);
    expect(modeInfo.defaultValue).toBe('safe');
    expect(modeInfo.description).toBe('mode desc');

    const dynInfo = resolveSchemaProp(schema.properties.dynamic, schema);
    expect(dynInfo.type).toBe('any');
    expect(dynInfo.nullable).toBe(true);

    expect(resolveSchemaProp(schema.properties.anything, schema).type).toBe('any');
    expect(resolveSchemaProp(schema.properties.cyclic, schema).type).toBe('any');

    expect(seedParamsFromSchema(schema)).toEqual({ mode: 'safe', retries: 2 });
    expect(validateParamsAgainstSchema(schema, { mode: 'fast', dynamic: 42, anything: { a: 1 } })).toEqual([]);
    expect(validateParamsAgainstSchema(schema, { mode: 'bad' }).some((e) => e.includes('mode'))).toBe(true);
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
