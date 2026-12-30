/**
 * Lightweight, zero-dependency TypeScript port of `rustflow_core::schema`
 * (`merge_parameters` and `validate_parameters`).
 */

const MAX_VALIDATION_DEPTH = 32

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
      return true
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

function resolveLocalRef(root: Record<string, unknown>, ref: string): Record<string, unknown> | null {
  if (!ref.startsWith('#/')) return null
  const segments = ref
    .slice(2)
    .split('/')
    .map((seg) => seg.replace(/~1/g, '/').replace(/~0/g, '~'))
  let cursor: unknown = root
  for (const segment of segments) {
    if (!isPlainObject(cursor) || !Object.prototype.hasOwnProperty.call(cursor, segment)) {
      return null
    }
    cursor = cursor[segment]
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

function validateNode(
  root: Record<string, unknown>,
  schema: Record<string, unknown>,
  instance: unknown,
  path: string,
  depth: number,
  activeRefs: Set<string>,
  errors: string[],
): void {
  if (depth > MAX_VALIDATION_DEPTH) {
    errors.push(`${path}: schema validation max depth exceeded`)
    return
  }

  if (typeof schema.$ref === 'string') {
    const refStr = schema.$ref
    if (activeRefs.has(refStr)) {
      return
    }
    const target = resolveLocalRef(root, refStr)
    if (!target) {
      errors.push(`${path}: unresolved schema $ref \`${refStr}\``)
    } else {
      activeRefs.add(refStr)
      validateNode(root, target, instance, path, depth + 1, activeRefs, errors)
      activeRefs.delete(refStr)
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
    if (typeof schema.minimum === 'number' && instance < schema.minimum) {
      errors.push(`${path}: value ${instance} is less than minimum ${schema.minimum}`)
    }
    if (typeof schema.maximum === 'number' && instance > schema.maximum) {
      errors.push(`${path}: value ${instance} exceeds maximum ${schema.maximum}`)
    }
  }

  if (typeof instance === 'string') {
    if (typeof schema.minLength === 'number' && instance.length < schema.minLength) {
      errors.push(`${path}: string length ${instance.length} is less than minLength ${schema.minLength}`)
    }
    if (typeof schema.maxLength === 'number' && instance.length > schema.maxLength) {
      errors.push(`${path}: string length ${instance.length} exceeds maxLength ${schema.maxLength}`)
    }
  }

  if (Array.isArray(instance) && isPlainObject(schema.items)) {
    const itemSchema = schema.items
    instance.forEach((item, idx) => {
      validateNode(root, itemSchema, item, `${path}[${idx}]`, depth + 1, activeRefs, errors)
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
          validateNode(root, propSchema, instance[key], `${path}.${key}`, depth + 1, activeRefs, errors)
        }
      }
    }

    if (schema.additionalProperties === false && props) {
      for (const key of Object.keys(instance)) {
        if (!Object.prototype.hasOwnProperty.call(props, key)) {
          errors.push(`${path}.${key}: additional property is not allowed`)
        }
      }
    }
  }

  if (Array.isArray(schema.allOf)) {
    for (const branch of schema.allOf) {
      if (isPlainObject(branch)) {
        validateNode(root, branch, instance, path, depth + 1, activeRefs, errors)
      }
    }
  }

  if (Array.isArray(schema.anyOf)) {
    const matched = schema.anyOf.some((branch) => {
      if (!isPlainObject(branch)) return false
      const subErrors: string[] = []
      validateNode(root, branch, instance, path, depth + 1, new Set(activeRefs), subErrors)
      return subErrors.length === 0
    })
    if (!matched) {
      errors.push(`${path}: value does not match any schema in anyOf`)
    }
  }

  if (Array.isArray(schema.oneOf)) {
    let matches = 0
    for (const branch of schema.oneOf) {
      if (!isPlainObject(branch)) continue
      const subErrors: string[] = []
      validateNode(root, branch, instance, path, depth + 1, new Set(activeRefs), subErrors)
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
  validateNode(schema, schema, instance, '$', 0, new Set(), errors)
  return { valid: errors.length === 0, errors }
}
