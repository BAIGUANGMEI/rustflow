export interface ResolvedSchemaProp {
  type: 'string' | 'integer' | 'number' | 'boolean' | 'object' | 'array';
  nullable: boolean;
  enumValues: unknown[] | null;
  defaultValue: unknown;
  description?: string;
  minimum?: number;
  maximum?: number;
  minLength?: number;
  maxLength?: number;
}

export function resolveSchemaProp(rawSpec: unknown): ResolvedSchemaProp {
  if (!rawSpec || typeof rawSpec !== 'object') {
    return { type: 'string', nullable: false, enumValues: null, defaultValue: undefined };
  }
  const obj = rawSpec as Record<string, unknown>;
  let nullable = false;
  let spec: Record<string, unknown> = obj;

  if (Array.isArray(obj.anyOf)) {
    nullable = obj.anyOf.some(
      (v) => v && typeof v === 'object' && (v as Record<string, unknown>).type === 'null'
    );
    const nonNull = obj.anyOf.find(
      (v) => v && typeof v === 'object' && (v as Record<string, unknown>).type !== 'null'
    ) as Record<string, unknown> | undefined;
    if (nonNull) {
      spec = { ...obj, ...nonNull };
    }
  }

  const rawType = spec.type;
  let typeStr = 'string';
  if (Array.isArray(rawType)) {
    if (rawType.includes('null')) nullable = true;
    const found = rawType.find((x) => x !== 'null');
    if (typeof found === 'string') typeStr = found;
  } else if (typeof rawType === 'string') {
    typeStr = rawType;
  }

  const normalizedType: ResolvedSchemaProp['type'] =
    typeStr === 'integer' ||
    typeStr === 'number' ||
    typeStr === 'boolean' ||
    typeStr === 'object' ||
    typeStr === 'array'
      ? typeStr
      : 'string';

  return {
    type: normalizedType,
    nullable,
    enumValues: Array.isArray(spec.enum) ? spec.enum : null,
    defaultValue: spec.default ?? obj.default,
    description: typeof obj.description === 'string' ? obj.description : undefined,
    minimum: typeof spec.minimum === 'number' ? spec.minimum : undefined,
    maximum: typeof spec.maximum === 'number' ? spec.maximum : undefined,
    minLength: typeof spec.minLength === 'number' ? spec.minLength : undefined,
    maxLength: typeof spec.maxLength === 'number' ? spec.maxLength : undefined,
  };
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
      const info = resolveSchemaProp(props?.[key]);
      if (!info.nullable) errors.push(`${key}: must not be null`);
    }
  }

  if (!props || typeof props !== 'object') return errors;

  for (const [key, rawSpec] of Object.entries(props)) {
    if (!(key in params) || params[key] === undefined) continue;
    const val = params[key];
    const info = resolveSchemaProp(rawSpec);
    if (val === null) {
      if (!info.nullable) errors.push(`${key}: must not be null`);
      continue;
    }

    if (info.enumValues && !info.enumValues.some((e) => JSON.stringify(e) === JSON.stringify(val))) {
      errors.push(`${key}: must be one of ${info.enumValues.map((e) => JSON.stringify(e)).join(', ')}`);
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
