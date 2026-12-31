import { describe, expect, it } from 'vitest';
import cases from '../../../crates/rustflow-core/tests/fixtures/parameters.json';
import {
  resolveSchemaProp,
  seedParamsFromSchema,
  validateParamsAgainstSchema,
} from '../lib/schemaForm';

describe('schemaForm', () => {
  it.each(cases)('matches the server for $name', ({ schema, params, valid }) => {
    expect(validateParamsAgainstSchema(schema, params).length === 0).toBe(valid);
  });

  it('resolves a chain of references once per link and keeps sibling defaults', () => {
    let lookups = 0;
    const defs: Record<string, unknown> = {};
    for (let i = 0; i < 10; i++) {
      Object.defineProperty(defs, `t${i}`, {
        get() {
          lookups += 1;
          return i === 9
            ? { type: 'integer', minimum: 5, description: 'amount' }
            : { $ref: `#/$defs/t${i + 1}` };
        },
      });
    }
    const info = resolveSchemaProp({ $ref: '#/$defs/t0', default: 7 }, { $defs: defs });
    expect(info).toMatchObject({ type: 'integer', minimum: 5, defaultValue: 7, description: 'amount' });
    expect(lookups).toBe(10);
  });

  it('supports local pointers to arrays, escaped keys and the root schema', () => {
    const root = { type: 'string', allOf: [{ type: 'integer' }], $defs: { 'a/b~c': { type: 'boolean' } } };
    expect(resolveSchemaProp({ $ref: '#/allOf/0' }, root).type).toBe('integer');
    expect(resolveSchemaProp({ $ref: '#/$defs/a~1b~0c' }, root).type).toBe('boolean');
    expect(resolveSchemaProp({ $ref: '#' }, root).type).toBe('string');
  });

  it('resolves nullable anyOf and enum metadata', () => {
    expect(resolveSchemaProp({ type: ['integer', 'string', 'null'] })).toMatchObject({
      type: 'any', nullable: true,
    });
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
