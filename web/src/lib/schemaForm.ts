export interface ResolvedSchemaProp {
  type: 'string' | 'integer' | 'number' | 'boolean' | 'object' | 'array' | 'any';
  nullable: boolean;
  enumValues: unknown[] | null;
  defaultValue: unknown;
  description?: string;
  minimum?: number;
  maximum?: number;
  minLength?: number;
  maxLength?: number;
}

function lookupJsonPointer(ref: string, rootSchema?: Record<string, unknown> | null): unknown {
  if (ref === '#') return rootSchema;
  if (!rootSchema || !ref.startsWith('#/')) return undefined;
  const parts = ref
    .slice(2)
    .split('/')
    .map((p) => p.replace(/~1/g, '/').replace(/~0/g, '~'));
  let cur: unknown = rootSchema;
  for (const part of parts) {
    if (!cur || typeof cur !== 'object' || !Object.hasOwn(cur, part)) return undefined;
    if (Array.isArray(cur) && !/^(0|[1-9]\d*)$/.test(part)) return undefined;
    cur = (cur as Record<string, unknown>)[part];
  }
  return cur;
}

export function resolveSchemaProp(
  rawSpec: unknown,
  rootSchema?: Record<string, unknown> | null,
): ResolvedSchemaProp {
  return resolveProp(rawSpec, rootSchema, new Set(), { remaining: 10_000 }, 0);
}

function resolveProp(
  rawSpec: unknown,
  rootSchema: Record<string, unknown> | null | undefined,
  visited: Set<string>,
  budget: { remaining: number },
  depth: number
): ResolvedSchemaProp {
  if (!rawSpec || typeof rawSpec !== 'object' || depth > 32 || budget.remaining-- <= 0) {
    return { type: 'any', nullable: false, enumValues: null, defaultValue: undefined };
  }
  const obj = rawSpec as Record<string, unknown>;

  if (typeof obj.$ref === 'string') {
    const ref = obj.$ref;
    if (!visited.has(ref)) {
      const target = lookupJsonPointer(ref, rootSchema);
      if (target && typeof target === 'object') {
        const nextVisited = new Set(visited);
        nextVisited.add(ref);
        const { $ref: _ignored, ...siblings } = obj;
        // Resolve the merged node once. Recursing separately into both the
        // target and the merged node doubled the work at every reference.
        return resolveProp({ ...target, ...siblings }, rootSchema, nextVisited, budget, depth + 1);
      }
    }
    return {
      type: 'any',
      nullable: false,
      enumValues: null,
      defaultValue: obj.default,
      description: typeof obj.description === 'string' ? obj.description : undefined,
    };
  }

  let nullable = false;
  const spec = obj;

  if (Array.isArray(obj.anyOf)) {
    if (obj.anyOf.length > budget.remaining) {
      return { type: 'any', nullable: false, enumValues: null, defaultValue: obj.default };
    }
    nullable = obj.anyOf.some(
      (v) => v && typeof v === 'object' && (v as Record<string, unknown>).type === 'null'
    );
    const nonNullBranches = obj.anyOf.filter(
      (v) => v && typeof v === 'object' && (v as Record<string, unknown>).type !== 'null'
    );
    if (nonNullBranches.length === 1) {
      const inner = resolveProp(nonNullBranches[0], rootSchema, visited, budget, depth + 1);
      return {
        ...inner,
        nullable: nullable || inner.nullable,
        defaultValue: obj.default !== undefined ? obj.default : inner.defaultValue,
        description:
          typeof obj.description === 'string' ? obj.description : inner.description,
      };
    }
    if (nonNullBranches.length > 1) {
      const resolvedBranches = nonNullBranches.map((b) =>
        resolveProp(b, rootSchema, visited, budget, depth + 1)
      );
      const distinctTypes = new Set(resolvedBranches.map((b) => b.type));
      return {
        type: distinctTypes.size === 1 ? resolvedBranches[0].type : 'any',
        nullable,
        enumValues: Array.isArray(obj.enum) ? obj.enum : null,
        defaultValue: obj.default,
        description: typeof obj.description === 'string' ? obj.description : undefined,
      };
    }
  }

  const rawType = spec.type;
  let typeStr: string | null = null;
  if (Array.isArray(rawType)) {
    if (rawType.includes('null')) nullable = true;
    const found = rawType.find((x) => x !== 'null');
    if (typeof found === 'string') typeStr = found;
  } else if (typeof rawType === 'string') {
    if (rawType === 'null') {
      nullable = true;
    } else {
      typeStr = rawType;
    }
  }

  const normalizedType: ResolvedSchemaProp['type'] =
    typeStr === 'string' ||
    typeStr === 'integer' ||
    typeStr === 'number' ||
    typeStr === 'boolean' ||
    typeStr === 'object' ||
    typeStr === 'array'
      ? typeStr
      : 'any';

  return {
    type: normalizedType,
    nullable,
    enumValues: Array.isArray(spec.enum) ? spec.enum : null,
    defaultValue: spec.default !== undefined ? spec.default : obj.default,
    description: typeof obj.description === 'string' ? obj.description : undefined,
    minimum: typeof spec.minimum === 'number' ? spec.minimum : undefined,
    maximum: typeof spec.maximum === 'number' ? spec.maximum : undefined,
    minLength: typeof spec.minLength === 'number' ? spec.minLength : undefined,
    maxLength: typeof spec.maxLength === 'number' ? spec.maxLength : undefined,
  };
}

export function seedParamsFromSchema(
  schema: Record<string, unknown> | null | undefined
): Record<string, unknown> {
  if (!schema || typeof schema !== 'object') return {};
  const props = schema.properties;
  if (!props || typeof props !== 'object') return {};
  const seeded: Record<string, unknown> = {};
  for (const [key, rawSpec] of Object.entries(props as Record<string, unknown>)) {
    const info = resolveSchemaProp(rawSpec, schema);
    if (info.defaultValue !== undefined) {
      seeded[key] = info.defaultValue;
    }
  }
  return seeded;
}

export function validateParamsAgainstSchema(
  schema: Record<string, unknown> | null | undefined,
  params: Record<string, unknown>
): string[] {
  if (!schema || typeof schema !== 'object') return [];
  const props = schema.properties as Record<string, unknown> | undefined;
  const required = Array.isArray(schema.required) ? (schema.required as string[]) : [];
  const errors: string[] = [];

  for (const key of required) {
    const val = params[key];
    if (val === undefined) {
      errors.push(`${key}: is required`);
    } else if (val === null) {
      const info = resolveSchemaProp(props?.[key], schema);
      if (!info.nullable) errors.push(`${key}: must not be null`);
    }
  }

  if (!props || typeof props !== 'object') return errors;

  for (const [key, rawSpec] of Object.entries(props)) {
    if (!(key in params) || params[key] === undefined) continue;
    const val = params[key];
    const info = resolveSchemaProp(rawSpec, schema);
    if (val === null) {
      if (!info.nullable) errors.push(`${key}: must not be null`);
      continue;
    }

    if (info.enumValues && !info.enumValues.some((e) => JSON.stringify(e) === JSON.stringify(val))) {
      errors.push(`${key}: must be one of ${info.enumValues.map((e) => JSON.stringify(e)).join(', ')}`);
      continue;
    }

    if (info.type === 'any') {
      continue;
    }

    if (info.type === 'string') {
      if (typeof val !== 'string') {
        errors.push(`${key}: expected string`);
      } else {
        if (info.minLength !== undefined && val.length < info.minLength) {
          errors.push(`${key}: length must be >= ${info.minLength}`);
        }
        if (info.maxLength !== undefined && val.length > info.maxLength) {
          errors.push(`${key}: length must be <= ${info.maxLength}`);
        }
      }
    } else if (info.type === 'integer') {
      if (typeof val !== 'number' || !Number.isInteger(val)) {
        errors.push(`${key}: expected integer`);
      } else {
        if (info.minimum !== undefined && val < info.minimum) errors.push(`${key}: must be >= ${info.minimum}`);
        if (info.maximum !== undefined && val > info.maximum) errors.push(`${key}: must be <= ${info.maximum}`);
      }
    } else if (info.type === 'number') {
      if (typeof val !== 'number' || !Number.isFinite(val)) {
        errors.push(`${key}: expected number`);
      } else {
        if (info.minimum !== undefined && val < info.minimum) errors.push(`${key}: must be >= ${info.minimum}`);
        if (info.maximum !== undefined && val > info.maximum) errors.push(`${key}: must be <= ${info.maximum}`);
      }
    } else if (info.type === 'boolean') {
      if (typeof val !== 'boolean') errors.push(`${key}: expected boolean`);
    } else if (info.type === 'array') {
      if (!Array.isArray(val)) errors.push(`${key}: expected array`);
    } else if (info.type === 'object') {
      if (typeof val !== 'object' || Array.isArray(val)) errors.push(`${key}: expected object`);
    }
  }

  return errors;
}
