//! Converts protobuf Struct values into JSON without losing integer types.

use prost_types::value::Kind;
use serde_json::{Number, Value};

const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

pub(crate) fn struct_to_json(value: &prost_types::Struct) -> Value {
    Value::Object(
        value
            .fields
            .iter()
            .map(|(key, value)| (key.clone(), value_to_json(value)))
            .collect(),
    )
}

pub(crate) fn value_to_json(value: &prost_types::Value) -> Value {
    match value.kind.as_ref() {
        None | Some(Kind::NullValue(_)) => Value::Null,
        Some(Kind::NumberValue(value)) => number_to_json(*value),
        Some(Kind::StringValue(value)) => Value::String(value.clone()),
        Some(Kind::BoolValue(value)) => Value::Bool(*value),
        Some(Kind::StructValue(value)) => struct_to_json(value),
        Some(Kind::ListValue(value)) => {
            Value::Array(value.values.iter().map(value_to_json).collect())
        }
    }
}

fn number_to_json(value: f64) -> Value {
    if !value.is_finite() {
        return Value::Null;
    }

    // Protobuf represents every JSON number as f64. Strict schema validators
    // reject integer keywords such as minItems when they are emitted as 2.0.
    if value.fract() == 0.0 && value.abs() <= MAX_SAFE_INTEGER {
        Value::from(value as i64)
    } else {
        Number::from_f64(value)
            .map(Value::Number)
            .unwrap_or(Value::Null)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use prost_types::{Struct, Value as ProstValue};

    use super::*;

    fn number(value: f64) -> ProstValue {
        ProstValue {
            kind: Some(Kind::NumberValue(value)),
        }
    }

    #[test]
    fn integer_valued_numbers_serialize_as_integers() {
        let value = struct_to_json(&Struct {
            fields: BTreeMap::from([
                ("maxItems".into(), number(10.0)),
                ("minItems".into(), number(2.0)),
                ("ratio".into(), number(0.5)),
            ]),
        });

        assert_eq!(
            value.to_string(),
            r#"{"maxItems":10,"minItems":2,"ratio":0.5}"#
        );
    }

    #[test]
    fn nested_array_constraints_keep_integer_types() {
        let todos = struct_to_json(&Struct {
            fields: BTreeMap::from([(
                "properties".into(),
                ProstValue {
                    kind: Some(Kind::StructValue(Struct {
                        fields: BTreeMap::from([("minItems".into(), number(2.0))]),
                    })),
                },
            )]),
        });

        assert_eq!(todos["properties"]["minItems"].as_u64(), Some(2));
    }

    #[test]
    fn non_finite_numbers_still_map_to_null() {
        assert_eq!(value_to_json(&number(f64::INFINITY)), Value::Null);
        assert_eq!(value_to_json(&number(f64::NAN)), Value::Null);
    }
}
