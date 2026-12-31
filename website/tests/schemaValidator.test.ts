import { describe, expect, it } from 'vitest'
import cases from '../../crates/rustflow-core/tests/fixtures/parameters.json'
import { mergeParameters, validateParameters } from '../.vitepress/theme/demo/schemaValidator'

describe('schemaValidator', () => {
  it.each(cases)('matches the server for $name', ({ schema, params, valid }) => {
    expect(validateParameters(schema, params).valid).toBe(valid)
  })

  it('shares the server validation budget across alternatives and array elements', () => {
    const choices = Array.from({ length: 9998 }, () => ({ type: 'integer' }))
    const schema = { anyOf: [...choices, { type: 'boolean' }] }
    expect(validateParameters(schema, true).valid).toBe(true)
    schema.anyOf.unshift({ type: 'string' })
    const exhausted = validateParameters(schema, true)
    expect(exhausted.valid).toBe(false)
    expect(exhausted.errors).toEqual(['$: schema validation complexity limit exceeded'])
    const many = validateParameters({ items: {} }, Array(10100).fill(null))
    expect(many.errors).toEqual(['$[9999]: schema validation complexity limit exceeded'])
  })

  it('merges plain objects shallowly and handles non-object overrides', () => {
    expect(mergeParameters({ a: 1, b: 'old' }, { b: 'new', c: true })).toEqual({
      a: 1,
      b: 'new',
      c: true,
    })
    expect(mergeParameters({ a: 1 }, undefined)).toEqual({ a: 1 })
    expect(mergeParameters({ a: 1 }, [1, 2])).toEqual([1, 2])
  })

  it('allows any value for empty or null schemas and rejects non-object schema', () => {
    expect(validateParameters({}, { anything: 1 }).valid).toBe(true)
    expect(validateParameters(null, 'str').valid).toBe(true)
    const badSchema = validateParameters('not-an-object', {})
    expect(badSchema.valid).toBe(false)
    expect(badSchema.errors[0]).toContain('JSON object')
  })

  it('validates primitive types, bounds, lengths, enums, const, required, and additionalProperties', () => {
    const schema = {
      type: 'object',
      additionalProperties: false,
      required: ['region', 'batch_size'],
      properties: {
        region: { type: 'string', enum: ['us-east-1', 'eu-west-1'] },
        batch_size: { type: 'integer', minimum: 10, maximum: 5000 },
        label: { type: 'string', minLength: 2, maxLength: 8 },
        version: { const: 2 },
        tags: { type: 'array', items: { type: 'string' } },
        note: { type: ['string', 'null'] },
      },
    }

    expect(
      validateParameters(schema, {
        region: 'us-east-1',
        batch_size: 100,
        label: 'prod',
        version: 2,
        tags: ['etl'],
        note: null,
      }).valid,
    ).toBe(true)

    const invalid = validateParameters(schema, {
      region: 'ap-south-1',
      batch_size: 12.5,
      label: 'a',
      version: 3,
      tags: ['ok', 99],
      extra: true,
    })
    expect(invalid.valid).toBe(false)
    expect(invalid.errors.some((e) => e.includes('enum'))).toBe(true)
    expect(invalid.errors.some((e) => e.includes('integer'))).toBe(true)
    expect(invalid.errors.some((e) => e.includes('minLength'))).toBe(true)
    expect(invalid.errors.some((e) => e.includes('constant'))).toBe(true)
    expect(invalid.errors.some((e) => e.includes('tags[1]'))).toBe(true)
    expect(invalid.errors.some((e) => e.includes('additional property'))).toBe(true)
  })

  it('resolves $defs/$ref, reports unresolved refs, and guards against cycles', () => {
    const schema = {
      type: 'object',
      $defs: {
        Node: {
          type: 'object',
          properties: {
            value: { type: 'integer' },
            next: { $ref: '#/$defs/Node' },
          },
        },
      },
      properties: {
        head: { $ref: '#/$defs/Node' },
      },
    }

    expect(
      validateParameters(schema, { head: { value: 1, next: { value: 2 } } }).valid,
    ).toBe(true)
    expect(
      validateParameters(schema, { head: { value: 'oops' } }).valid,
    ).toBe(false)

    const unresolved = validateParameters({ $ref: '#/$defs/Missing' }, {})
    expect(unresolved.valid).toBe(false)
    expect(unresolved.errors[0]).toContain('unresolved schema $ref')

    // Self-referential root cycle must terminate cleanly.
    const selfRef = { $ref: '#' }
    expect(validateParameters(selfRef, {}).valid).toBe(true)
    expect(validateParameters(schema, { head: { value: 1, next: { value: 'wrong' } } }).valid).toBe(false)
    const cycleDef = { $defs: { A: { $ref: '#/$defs/A' } }, $ref: '#/$defs/A' }
    expect(validateParameters(cycleDef, {}).valid).toBe(true)
  })

  it('validates anyOf, oneOf (rejecting 0 and 2+ matches), and allOf', () => {
    const anyOfSchema = {
      anyOf: [{ type: 'string' }, { type: 'integer' }],
    }
    expect(validateParameters(anyOfSchema, 'abc').valid).toBe(true)
    expect(validateParameters(anyOfSchema, 7).valid).toBe(true)
    expect(validateParameters(anyOfSchema, false).valid).toBe(false)

    const oneOfSchema = {
      oneOf: [
        { type: 'integer', minimum: 0 },
        { type: 'integer', maximum: 10 },
      ],
    }
    expect(validateParameters(oneOfSchema, 5).valid).toBe(false) // matches both
    expect(validateParameters(oneOfSchema, 20).valid).toBe(true) // matches only first
    expect(validateParameters(oneOfSchema, 'x').valid).toBe(false) // matches none

    const allOfSchema = {
      allOf: [
        { type: 'integer', minimum: 5 },
        { type: 'integer', maximum: 10 },
      ],
    }
    expect(validateParameters(allOfSchema, 7).valid).toBe(true)
    expect(validateParameters(allOfSchema, 3).valid).toBe(false)
  })
})
