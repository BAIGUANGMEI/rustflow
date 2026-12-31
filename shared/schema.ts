/**
 * Lightweight, zero-dependency TypeScript port of `rustflow_core::schema`
 * (`merge_parameters` and `validate_parameters`).
 */

export const MAX_VALIDATION_DEPTH = 32
export const MAX_VALIDATION_STEPS = 10_000

interface ValidationContext {
  root: Record<string, unknown>
  remaining: number
  activeRefs: Set<string>
}

class ValidationLimit extends Error {}

export interface SchemaValidationResult {
  valid: boolean
  errors: string[]
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function jsonDeepEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true
  if (typeof a !== typeof b || a === null || b === null) return false
  if (Array.isArray(a) && Array.isArray(b)) {
    if (a.length !== b.length) return false
    return a.every((item, idx) => jsonDeepEqual(item, b[idx]))
  }
  if (isPlainObject(a) && isPlainObject(b)) {
    const keysA = Object.keys(a)
    const keysB = Object.keys(b)
    if (keysA.length !== keysB.length) return false
    return keysA.every((key) => Object.prototype.hasOwnProperty.call(b, key) && jsonDeepEqual(a[key], b[key]))
  }
  return false
}

function jsonTypeName(value: unknown): string {
  if (value === null) return 'null'
  if (Array.isArray(value)) return 'array'
  if (typeof value === 'number') return Number.isInteger(value) ? 'integer' : 'number'
  return typeof value
}

function matchesSingleType(typeName: string, instance: unknown): boolean {
  switch (typeName) {
    case 'null':
      return instance === null
    case 'boolean':
      return typeof instance === 'boolean'
    case 'string':
      return typeof instance === 'string'
    case 'integer':
      return typeof instance === 'number' && Number.isInteger(instance)
    case 'number':
      return typeof instance === 'number' && Number.isFinite(instance)
    case 'array':
      return Array.isArray(instance)
    case 'object':
      return isPlainObject(instance)
    default:
      return false
  }
}

function matchesType(typeKeyword: unknown, instance: unknown): boolean {
  if (typeof typeKeyword === 'string') {
    return matchesSingleType(typeKeyword, instance)
  }
  if (Array.isArray(typeKeyword)) {
    return typeKeyword.some((entry) => typeof entry === 'string' && matchesSingleType(entry, instance))
  }
  return true
}

export function resolveLocalRef(root: Record<string, unknown>, ref: string): Record<string, unknown> | null {
  if (ref === '#') return root
  if (!ref.startsWith('#/')) return null
  const segments = ref
    .slice(2)
    .split('/')
    .map((seg) => seg.replace(/~1/g, '/').replace(/~0/g, '~'))
  let cursor: unknown = root
  for (const segment of segments) {
    if (!cursor || typeof cursor !== 'object' || !Object.hasOwn(cursor, segment)) return null
    if (Array.isArray(cursor) && !/^(0|[1-9]\d*)$/.test(segment)) return null
    cursor = (cursor as Record<string, unknown>)[segment]
  }
  return isPlainObject(cursor) ? cursor : null
}

/** Merges partial parameter overrides into default parameters when both are plain objects. */
export function mergeParameters(defaults: unknown, overrides?: unknown): unknown {
  if (overrides === undefined) {
    return isPlainObject(defaults) ? { ...defaults } : defaults
  }
  if (isPlainObject(defaults) && isPlainObject(overrides)) {
    return { ...defaults, ...overrides }
  }
  return overrides
}

// JSON objects compare by their entries regardless of the order in the input.
function equalityKey(value: unknown): string {
  return JSON.stringify(value, (_, item) => {
    if (!isPlainObject(item)) return item
    return Object.fromEntries(Object.keys(item).sort().map((key) => [key, item[key]]))
  })
}

function validateNode(
  ctx: ValidationContext,
  schema: Record<string, unknown>,
  instance: unknown,
  path: string,
  depth: number,
  errors: string[],
): void {
  // All alternatives spend the same budget. Exhaustion must escape a branch
  // even if a later alternative would otherwise accept the input.
  if (ctx.remaining-- <= 0) {
    throw new ValidationLimit(`${path}: schema validation complexity limit exceeded`)
  }
  if (depth > MAX_VALIDATION_DEPTH) {
    errors.push(`${path}: schema validation max depth exceeded`)
    return
  }

  if (typeof schema.$ref === 'string') {
    const refStr = schema.$ref
    const refKey = JSON.stringify([refStr, path])
    if (ctx.activeRefs.has(refKey)) {
      return
    }
    const target = resolveLocalRef(ctx.root, refStr)
    if (!target) {
      errors.push(`${path}: unresolved schema $ref \`${refStr}\``)
    } else {
      ctx.activeRefs.add(refKey)
      validateNode(ctx, target, instance, path, depth + 1, errors)
      ctx.activeRefs.delete(refKey)
    }
  }

  if (Object.prototype.hasOwnProperty.call(schema, 'const')) {
    if (!jsonDeepEqual(instance, schema.const)) {
      errors.push(`${path}: expected constant value ${JSON.stringify(schema.const)}`)
    }
  }

  if (Array.isArray(schema.enum)) {
    if (!schema.enum.some((candidate) => jsonDeepEqual(candidate, instance))) {
      errors.push(`${path}: value ${JSON.stringify(instance)} is not one of allowed enum values`)
    }
  }

  if (Object.prototype.hasOwnProperty.call(schema, 'type')) {
    if (!matchesType(schema.type, instance)) {
      errors.push(`${path}: expected type ${JSON.stringify(schema.type)}, got ${jsonTypeName(instance)}`)
      return
    }
  }

  if (typeof instance === 'number') {
    if (typeof schema.exclusiveMinimum === 'number' && instance <= schema.exclusiveMinimum) {
      errors.push(`${path}: value must be greater than ${schema.exclusiveMinimum}`)
    }
    if (typeof schema.exclusiveMaximum === 'number' && instance >= schema.exclusiveMaximum) {
      errors.push(`${path}: value must be less than ${schema.exclusiveMaximum}`)
    }
    if (typeof schema.multipleOf === 'number' && schema.multipleOf > 0) {
      const ratio = instance / schema.multipleOf
      if (!Number.isFinite(ratio) || Math.abs(ratio - Math.round(ratio)) > 1e-9) {
        errors.push(`${path}: value must be a multiple of ${schema.multipleOf}`)
      }
    }
    if (typeof schema.minimum === 'number' && instance < schema.minimum) {
      errors.push(`${path}: value ${instance} is less than minimum ${schema.minimum}`)
    }
    if (typeof schema.maximum === 'number' && instance > schema.maximum) {
      errors.push(`${path}: value ${instance} exceeds maximum ${schema.maximum}`)
    }
  }

  if (typeof instance === 'string') {
    // Rust counts Unicode scalar values, including astral characters as one.
    const length = Array.from(instance).length
    if (typeof schema.minLength === 'number' && length < schema.minLength) {
      errors.push(`${path}: string length ${length} is less than minLength ${schema.minLength}`)
    }
    if (typeof schema.maxLength === 'number' && length > schema.maxLength) {
      errors.push(`${path}: string length ${length} exceeds maxLength ${schema.maxLength}`)
    }
  }

  if (Array.isArray(instance)) {
    if (typeof schema.minItems === 'number' && instance.length < schema.minItems) {
      errors.push(`${path}: array length ${instance.length} is less than minItems ${schema.minItems}`)
    }
    if (typeof schema.maxItems === 'number' && instance.length > schema.maxItems) {
      errors.push(`${path}: array length ${instance.length} exceeds maxItems ${schema.maxItems}`)
    }
    if (schema.uniqueItems === true) {
      const seen = new Set<string>()
      for (const item of instance) {
        const key = equalityKey(item)
        if (seen.has(key)) {
          errors.push(`${path}: array items must be unique`)
          break
        }
        seen.add(key)
      }
    }
  }

  if (Array.isArray(instance) && isPlainObject(schema.items)) {
    const itemSchema = schema.items
    instance.forEach((item, idx) => {
      validateNode(ctx, itemSchema, item, `${path}[${idx}]`, depth + 1, errors)
    })
  }

  if (isPlainObject(instance)) {
    if (Array.isArray(schema.required)) {
      for (const reqKey of schema.required) {
        if (typeof reqKey === 'string' && !Object.prototype.hasOwnProperty.call(instance, reqKey)) {
          errors.push(`${path}.${reqKey}: missing required property`)
        }
      }
    }

    const props = isPlainObject(schema.properties) ? schema.properties : undefined
    if (props) {
      for (const [key, propSchema] of Object.entries(props)) {
        if (Object.prototype.hasOwnProperty.call(instance, key) && isPlainObject(propSchema)) {
          validateNode(ctx, propSchema, instance[key], `${path}.${key}`, depth + 1, errors)
        }
      }
    }

    const additional = schema.additionalProperties
    if (additional === false || isPlainObject(additional)) {
      for (const key of Object.keys(instance)) {
        if (props && Object.hasOwn(props, key)) continue
        if (additional === false) {
          errors.push(`${path}.${key}: additional property is not allowed`)
        } else {
          validateNode(ctx, additional, instance[key], `${path}.${key}`, depth + 1, errors)
        }
      }
    }
  }

  if (Array.isArray(schema.allOf)) {
    for (const branch of schema.allOf) {
      if (isPlainObject(branch)) {
        validateNode(ctx, branch, instance, path, depth + 1, errors)
      }
    }
  }

  if (Array.isArray(schema.anyOf) && schema.anyOf.length > 0) {
    const matched = schema.anyOf.some((branch) => {
      if (!isPlainObject(branch)) return false
      const subErrors: string[] = []
      validateNode(ctx, branch, instance, path, depth + 1, subErrors)
      return subErrors.length === 0
    })
    if (!matched) {
      errors.push(`${path}: value does not match any schema in anyOf`)
    }
  }

  if (Array.isArray(schema.oneOf) && schema.oneOf.length > 0) {
    let matches = 0
    for (const branch of schema.oneOf) {
      if (!isPlainObject(branch)) continue
      const subErrors: string[] = []
      validateNode(ctx, branch, instance, path, depth + 1, subErrors)
      if (subErrors.length === 0) matches += 1
    }
    if (matches !== 1) {
      errors.push(`${path}: value must match exactly one schema in oneOf (matched ${matches})`)
    }
  }
}

/**
 * Validates `instance` against a JSON Schema document (`parameter_schema`).
 * Empty `{}` or `null` / `undefined` permits any value.
 */
export function validateParameters(schema: unknown, instance: unknown): SchemaValidationResult {
  if (schema === null || schema === undefined) {
    return { valid: true, errors: [] }
  }
  if (!isPlainObject(schema)) {
    return { valid: false, errors: ['parameter_schema must be a JSON object'] }
  }
  if (Object.keys(schema).length === 0) {
    return { valid: true, errors: [] }
  }

  const errors: string[] = []
  const ctx: ValidationContext = { root: schema, activeRefs: new Set(), remaining: MAX_VALIDATION_STEPS }
  try {
    validateNode(ctx, schema, instance, '$', 0, errors)
  } catch (err) {
    if (!(err instanceof ValidationLimit)) throw err
    return { valid: false, errors: [err.message] }
  }
  return { valid: errors.length === 0, errors }
}
