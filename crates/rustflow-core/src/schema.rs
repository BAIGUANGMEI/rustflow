//! Lightweight, zero-dependency JSON Schema validator (Draft-07 / 2020-12 subset)
//! for deployment parameters and dynamic trigger forms.

use std::collections::HashSet;

use serde_json::{Map, Value};

use crate::error::{Result, RustflowError};

const MAX_VALIDATION_DEPTH: usize = 32;
const MAX_VALIDATION_STEPS: usize = 10_000;

/// Merges partial parameter overrides into default parameters when both are JSON objects.
#[must_use]
pub fn merge_parameters(defaults: &Value, overrides: Option<&Value>) -> Value {
    match (defaults, overrides) {
        (Value::Object(base), Some(Value::Object(patch))) => {
            let mut merged = base.clone();
            for (k, v) in patch {
                merged.insert(k.clone(), v.clone());
            }
            Value::Object(merged)
        }
        (_, Some(v)) => v.clone(),
        (_, None) => defaults.clone(),
    }
}

/// Validates `instance` against a JSON Schema document (`parameter_schema`).
///
/// An empty object `{}` or `null` schema permits any value.
pub fn validate_parameters(schema: &Value, instance: &Value) -> Result<()> {
    if schema.is_null() {
        return Ok(());
    }
    let Some(obj) = schema.as_object() else {
        return Err(RustflowError::InvalidInput(
            "parameter_schema must be a JSON object".to_string(),
        ));
    };
    if obj.is_empty() {
        return Ok(());
    }

    let mut errors = Vec::new();
    let mut visited_refs = HashSet::new();
    let mut remaining_steps = MAX_VALIDATION_STEPS;
    validate_node(
        schema,
        schema,
        instance,
        "$",
        0,
        &mut remaining_steps,
        &mut visited_refs,
        &mut errors,
    );

    if errors.is_empty() {
        Ok(())
    } else {
        Err(RustflowError::InvalidInput(format!(
            "parameter validation failed: {}",
            errors.join("; ")
        )))
    }
}

fn validate_node(
    root: &Value,
    schema: &Value,
    instance: &Value,
    path: &str,
    depth: usize,
    remaining_steps: &mut usize,
    active_refs: &mut HashSet<(String, String)>,
    errors: &mut Vec<String>,
) {
    if depth > MAX_VALIDATION_DEPTH {
        errors.push(format!("{path}: schema validation max depth exceeded"));
        return;
    }
    if *remaining_steps == 0 {
        errors.push(format!("{path}: schema validation complexity limit exceeded"));
        return;
    }
    *remaining_steps -= 1;
    let Some(obj) = schema.as_object() else {
        return;
    };

    if let Some(ref_str) = obj.get("$ref").and_then(Value::as_str) {
        let ref_key = (ref_str.to_string(), path.to_string());
        if active_refs.contains(&ref_key) {
            return;
        }
        if let Some(target) = resolve_local_ref(root, ref_str) {
            active_refs.insert(ref_key.clone());
            validate_node(
                root,
                target,
                instance,
                path,
                depth + 1,
                remaining_steps,
                active_refs,
                errors,
            );
            active_refs.remove(&ref_key);
        } else {
            errors.push(format!("{path}: unresolved schema $ref `{ref_str}`"));
        }
        // Still allow sibling keywords in Draft 2020-12.
    }

    if let Some(const_val) = obj.get("const")
        && instance != const_val
    {
        errors.push(format!("{path}: expected constant value {const_val}"));
    }

    if let Some(enum_vals) = obj.get("enum").and_then(Value::as_array)
        && !enum_vals.iter().any(|candidate| candidate == instance)
    {
        errors.push(format!(
            "{path}: value {instance} is not one of allowed enum values"
        ));
    }

    if let Some(type_val) = obj.get("type")
        && !matches_type(type_val, instance)
    {
        errors.push(format!(
            "{path}: expected type {type_val}, got {}",
            json_type_name(instance)
        ));
        // Skip type-specific checks when the base type already mismatches.
        return;
    }

    match instance {
        Value::String(s) => validate_string(obj, s, path, errors),
        Value::Number(n) => validate_number(obj, n, path, errors),
        Value::Array(items) => {
            validate_array(root, obj, items, path, depth, remaining_steps, active_refs, errors)
        }
        Value::Object(map) => {
            validate_object(root, obj, map, path, depth, remaining_steps, active_refs, errors)
        }
        _ => {}
    }

    if let Some(all_of) = obj.get("allOf").and_then(Value::as_array) {
        for sub in all_of {
            validate_node(
                root,
                sub,
                instance,
                path,
                depth + 1,
                remaining_steps,
                active_refs,
                errors,
            );
        }
    }

    if let Some(any_of) = obj.get("anyOf").and_then(Value::as_array)
        && !any_of.is_empty()
    {
        let matched = any_of.iter().any(|sub| {
            let mut sub_errors = Vec::new();
            validate_node(
                root,
                sub,
                instance,
                path,
                depth + 1,
                remaining_steps,
                active_refs,
                &mut sub_errors,
            );
            sub_errors.is_empty()
        });
        if *remaining_steps == 0 {
            errors.push(format!(
                "{path}: schema validation complexity limit exceeded"
            ));
            return;
        }
        if !matched {
            errors.push(format!("{path}: value does not match any schema in anyOf"));
        }
    }

    if let Some(one_of) = obj.get("oneOf").and_then(Value::as_array)
        && !one_of.is_empty()
    {
        let match_count = one_of
            .iter()
            .filter(|sub| {
                let mut sub_errors = Vec::new();
                validate_node(
                    root,
                    sub,
                    instance,
                    path,
                    depth + 1,
                    remaining_steps,
                    active_refs,
                    &mut sub_errors,
                );
                sub_errors.is_empty()
            })
            .count();
        if *remaining_steps == 0 {
            errors.push(format!(
                "{path}: schema validation complexity limit exceeded"
            ));
            return;
        }
        if match_count != 1 {
            errors.push(format!(
                "{path}: value must match exactly one schema in oneOf (matched {match_count})"
            ));
        }
    }
}

fn validate_string(obj: &Map<String, Value>, s: &str, path: &str, errors: &mut Vec<String>) {
    let len = s.chars().count() as u64;
    if let Some(min_len) = obj.get("minLength").and_then(Value::as_u64)
        && len < min_len
    {
        errors.push(format!(
            "{path}: string length {len} is less than minLength {min_len}"
        ));
    }
    if let Some(max_len) = obj.get("maxLength").and_then(Value::as_u64)
        && len > max_len
    {
        errors.push(format!(
            "{path}: string length {len} exceeds maxLength {max_len}"
        ));
    }
}

fn validate_number(
    obj: &Map<String, Value>,
    n: &serde_json::Number,
    path: &str,
    errors: &mut Vec<String>,
) {
    let Some(val) = n.as_f64() else {
        return;
    };
    if let Some(min) = obj.get("minimum").and_then(Value::as_f64)
        && val < min
    {
        errors.push(format!("{path}: value {val} is less than minimum {min}"));
    }
    if let Some(max) = obj.get("maximum").and_then(Value::as_f64)
        && val > max
    {
        errors.push(format!("{path}: value {val} exceeds maximum {max}"));
    }
    if let Some(ex_min) = obj.get("exclusiveMinimum").and_then(Value::as_f64)
        && val <= ex_min
    {
        errors.push(format!(
            "{path}: value {val} must be strictly greater than exclusiveMinimum {ex_min}"
        ));
    }
    if let Some(ex_max) = obj.get("exclusiveMaximum").and_then(Value::as_f64)
        && val >= ex_max
    {
        errors.push(format!(
            "{path}: value {val} must be strictly less than exclusiveMaximum {ex_max}"
        ));
    }
    if let Some(mult) = obj.get("multipleOf").and_then(Value::as_f64)
        && mult > 0.0
    {
        let ratio = val / mult;
        if !ratio.is_finite() || (ratio - ratio.round()).abs() > 1e-9 {
            errors.push(format!("{path}: value {val} is not a multipleOf {mult}"));
        }
    }
}

fn validate_array(
    root: &Value,
    obj: &Map<String, Value>,
    items: &[Value],
    path: &str,
    depth: usize,
    remaining_steps: &mut usize,
    active_refs: &mut HashSet<(String, String)>,
    errors: &mut Vec<String>,
) {
    let len = items.len() as u64;
    if let Some(min_items) = obj.get("minItems").and_then(Value::as_u64)
        && len < min_items
    {
        errors.push(format!(
            "{path}: array length {len} is less than minItems {min_items}"
        ));
    }
    if let Some(max_items) = obj.get("maxItems").and_then(Value::as_u64)
        && len > max_items
    {
        errors.push(format!(
            "{path}: array length {len} exceeds maxItems {max_items}"
        ));
    }
    if obj.get("uniqueItems").and_then(Value::as_bool) == Some(true) {
        let mut seen = Vec::with_capacity(items.len());
        for item in items {
            if seen.contains(&item) {
                errors.push(format!("{path}: array items must be unique"));
                break;
            }
            seen.push(item);
        }
    }
    if let Some(item_schema) = obj.get("items") {
        for (idx, item) in items.iter().enumerate() {
            let child_path = format!("{path}[{idx}]");
            validate_node(
                root,
                item_schema,
                item,
                &child_path,
                depth + 1,
                remaining_steps,
                active_refs,
                errors,
            );
        }
    }
}

fn validate_object(
    root: &Value,
    obj: &Map<String, Value>,
    map: &Map<String, Value>,
    path: &str,
    depth: usize,
    remaining_steps: &mut usize,
    active_refs: &mut HashSet<(String, String)>,
    errors: &mut Vec<String>,
) {
    if let Some(required) = obj.get("required").and_then(Value::as_array) {
        for req_key in required.iter().filter_map(Value::as_str) {
            if !map.contains_key(req_key) {
                errors.push(format!("{path}: missing required property `{req_key}`"));
            }
        }
    }

    let props = obj.get("properties").and_then(Value::as_object);
    if let Some(props_map) = props {
        for (k, prop_schema) in props_map {
            if let Some(val) = map.get(k) {
                let child_path = format!("{path}.{k}");
                validate_node(
                    root,
                    prop_schema,
                    val,
                    &child_path,
                    depth + 1,
                    remaining_steps,
                    active_refs,
                    errors,
                );
            }
        }
    }

    if let Some(additional) = obj.get("additionalProperties") {
        for (k, val) in map {
            if props.is_some_and(|p| p.contains_key(k)) {
                continue;
            }
            match additional {
                Value::Bool(false) => {
                    errors.push(format!("{path}: additional property `{k}` is not allowed"));
                }
                Value::Bool(true) => {}
                sub_schema @ Value::Object(_) => {
                    let child_path = format!("{path}.{k}");
                    validate_node(
                        root,
                        sub_schema,
                        val,
                        &child_path,
                        depth + 1,
                        remaining_steps,
                        active_refs,
                        errors,
                    );
                }
                _ => {}
            }
        }
    }
}

fn resolve_local_ref<'a>(root: &'a Value, ref_str: &str) -> Option<&'a Value> {
    if ref_str == "#" {
        return Some(root);
    }
    let pointer = ref_str.strip_prefix("#/")?;
    let mut current = root;
    for segment in pointer.split('/') {
        let key = segment.replace("~1", "/").replace("~0", "~");
        current = match current {
            Value::Object(map) => map.get(&key)?,
            Value::Array(items) => {
                let idx = key.parse::<usize>().ok()?;
                items.get(idx)?
            }
            _ => return None,
        };
    }
    Some(current)
}

fn matches_type(type_val: &Value, instance: &Value) -> bool {
    match type_val {
        Value::String(name) => matches_single_type(name, instance),
        Value::Array(names) => names
            .iter()
            .filter_map(Value::as_str)
            .any(|name| matches_single_type(name, instance)),
        _ => true,
    }
}

fn matches_single_type(name: &str, instance: &Value) -> bool {
    match name {
        "null" => instance.is_null(),
        "boolean" => instance.is_boolean(),
        "integer" => instance.is_i64() || instance.is_u64(),
        "number" => instance.is_number(),
        "string" => instance.is_string(),
        "array" => instance.is_array(),
        "object" => instance.is_object(),
        _ => false,
    }
}

fn json_type_name(instance: &Value) -> &'static str {
    match instance {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) if n.is_i64() || n.is_u64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn empty_and_null_schema_allow_anything() {
        assert!(validate_parameters(&json!({}), &json!({"a": 1})).is_ok());
        assert!(validate_parameters(&Value::Null, &json!("hello")).is_ok());
    }

    #[test]
    fn merge_parameters_overrides_object_keys() {
        let defaults = json!({"a": 1, "b": "keep"});
        let merged = merge_parameters(&defaults, Some(&json!({"a": 2, "c": true})));
        assert_eq!(merged, json!({"a": 2, "b": "keep", "c": true}));
        assert_eq!(merge_parameters(&defaults, None), defaults);
    }

    #[test]
    fn required_integer_vs_float_and_enum_checks() {
        let schema = json!({
            "type": "object",
            "properties": {
                "batch_size": {"type": "integer", "minimum": 1, "maximum": 1000},
                "mode": {"type": "string", "enum": ["fast", "safe"]},
                "tag": {"type": "string", "minLength": 2, "maxLength": 8}
            },
            "required": ["batch_size", "mode"],
            "additionalProperties": false
        });

        assert!(validate_parameters(&schema, &json!({"batch_size": 10, "mode": "fast"})).is_ok());

        let err = validate_parameters(
            &schema,
            &json!({"batch_size": 10.5, "tag": "x", "extra": 1}),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("missing required property `mode`"), "{err}");
        assert!(err.contains("expected type \"integer\""), "{err}");
        assert!(err.contains("minLength 2"), "{err}");
        assert!(err.contains("additional property `extra`"), "{err}");

        let bound_err = validate_parameters(&schema, &json!({"batch_size": 0, "mode": "invalid"}))
            .unwrap_err()
            .to_string();
        assert!(bound_err.contains("minimum 1"), "{bound_err}");
        assert!(bound_err.contains("allowed enum"), "{bound_err}");
    }

    #[test]
    fn nullable_any_of_and_pydantic_defs_ref() {
        let schema = json!({
            "type": "object",
            "$defs": {
                "Retry": {
                    "type": "object",
                    "properties": {
                        "attempts": {"type": "integer", "minimum": 0}
                    },
                    "required": ["attempts"]
                }
            },
            "properties": {
                "note": {"anyOf": [{"type": "string"}, {"type": "null"}]},
                "retry": {"$ref": "#/$defs/Retry"},
                "tags": {"type": "array", "items": {"type": "string"}, "uniqueItems": true, "minItems": 1}
            },
            "required": ["retry"]
        });

        assert!(
            validate_parameters(
                &schema,
                &json!({"note": null, "retry": {"attempts": 3}, "tags": ["a", "b"]})
            )
            .is_ok()
        );
        assert!(
            validate_parameters(
                &schema,
                &json!({"note": 123, "retry": {"attempts": -1}, "tags": ["a", "a"]})
            )
            .is_err()
        );
    }

    #[test]
    fn cyclic_ref_terminates_cleanly() {
        let schema = json!({
            "$defs": {
                "Node": {
                    "type": "object",
                    "properties": {
                        "name": {"type": "string"},
                        "next": {"$ref": "#/$defs/Node"}
                    }
                },
                "Loop": {
                    "$ref": "#/$defs/Loop"
                }
            },
            "$ref": "#/$defs/Node"
        });
        assert!(validate_parameters(&schema, &json!({"name": "root"})).is_ok());
        assert!(
            validate_parameters(&schema, &json!({"name": "root", "next": {"name": "child"}}))
                .is_ok()
        );
        let nested_err =
            validate_parameters(&schema, &json!({"name": "root", "next": {"name": 123}}))
                .unwrap_err()
                .to_string();
        assert!(nested_err.contains("$.next.name"), "{nested_err}");

        let direct_cycle = json!({
            "$defs": { "Loop": { "$ref": "#/$defs/Loop" } },
            "$ref": "#/$defs/Loop"
        });
        assert!(validate_parameters(&direct_cycle, &json!({})).is_ok());
    }

    #[test]
    fn dag_ref_budget_multiple_of_overflow_and_root_array_refs() {
        // Exponential DAG via $ref + anyOf (depth 24 <= 32, 3^12 > 10_000) must abort via step budget.
        let mut defs = serde_json::Map::new();
        for i in 0..12 {
            let next = if i == 11 {
                json!({ "type": "string" })
            } else {
                let target = format!("#/$defs/n{}", i + 1);
                json!({ "anyOf": [{ "$ref": target }, { "$ref": target }, { "$ref": target }] })
            };
            defs.insert(format!("n{i}"), next);
        }
        let dag_schema = json!({ "$defs": defs, "$ref": "#/$defs/n0" });
        let err = validate_parameters(&dag_schema, &json!(123))
            .unwrap_err()
            .to_string();
        assert!(err.contains("complexity limit exceeded"), "{err}");

        // multipleOf overflow to infinity must fail instead of passing via NaN.
        let mult_schema = json!({ "type": "number", "multipleOf": 1e-308 });
        assert!(validate_parameters(&mult_schema, &json!(1e308)).is_err());

        // Root self-reference "#" and array index pointer "#/allOf/0".
        let root_ref = json!({
            "type": "object",
            "properties": { "self": { "$ref": "#" } }
        });
        assert!(validate_parameters(&root_ref, &json!({ "self": {} })).is_ok());
        let array_ref = json!({
            "allOf": [{ "type": "integer", "minimum": 1 }],
            "$ref": "#/allOf/0"
        });
        assert!(validate_parameters(&array_ref, &json!(2)).is_ok());
        assert!(validate_parameters(&array_ref, &json!(0)).is_err());
    }
}
