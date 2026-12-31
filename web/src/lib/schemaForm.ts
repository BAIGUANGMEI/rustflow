import { MAX_VALIDATION_DEPTH, MAX_VALIDATION_STEPS, resolveLocalRef, validateParameters } from '../../../shared/schema';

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

export function resolveSchemaProp(
  rawSpec: unknown,
  rootSchema?: Record<string, unknown> | null,
): ResolvedSchemaProp {
  return resolveProp(rawSpec, rootSchema, new Set(), { remaining: MAX_VALIDATION_STEPS }, 0);
}

function resolveProp(
  rawSpec: unknown,
  rootSchema: Record<string, unknown> | null | undefined,
  visited: Set<string>,
  budget: { remaining: number },
  depth: number
): ResolvedSchemaProp {
  if (!rawSpec || typeof rawSpec !== 'object' || depth > MAX_VALIDATION_DEPTH || budget.remaining-- <= 0) {
    return { type: 'any', nullable: false, enumValues: null, defaultValue: undefined };
  }
  const obj = rawSpec as Record<string, unknown>;

  if (typeof obj.$ref === 'string') {
    const ref = obj.$ref;
    if (!visited.has(ref)) {
      const target = rootSchema && resolveLocalRef(rootSchema, ref);
      if (target) {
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
    const types = rawType.filter((x) => x !== 'null');
    if (types.length === 1 && typeof types[0] === 'string') typeStr = types[0];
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
  const seeded: Record<string, unknown> = Object.create(null);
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
  return validateParameters(schema, params).errors.map((message) =>
    message.replace(/^\$\./, '').replace(/: missing required property$/, ': is required')
  );
}
