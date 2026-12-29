use super::Result;
use monty_types::{MontyObject as Object, ObjectRef};
use owlagent_protocol::worker::Failure::Script;
use serde_json::{Number, Value};

pub fn python(v: Value) -> Result<Object> {
    Ok(match v {
        Value::Null => Object::none(),
        Value::Bool(b) => Object::bool(b),
        Value::String(s) => Object::string(s),
        Value::Number(n) if n.is_f64() => Object::float(n.as_f64().ok_or(Script)?),
        Value::Number(n) => Object::int(n.as_i64().ok_or(Script)?),
        Value::Array(a) => Object::list(a.into_iter().map(python).collect::<Result<Vec<_>>>()?),
        Value::Object(o) => Object::dict(
            o.into_iter()
                .map(|(k, v)| Ok((Object::string(k), python(v)?)))
                .collect::<Result<Vec<_>>>()?,
        ),
    })
}

// Reject cyclic, excessively deep, non-finite and non-JSON results at the interpreter boundary.
pub fn json(v: ObjectRef<'_>, depth: u8) -> Result<Value> {
    let next = depth.checked_sub(1).ok_or(Script)?;
    Ok(match v.type_name() {
        "NoneType" => Value::Null,
        "bool" => Value::Bool(v.as_bool().ok_or(Script)?),
        "str" => Value::from(v.as_str().ok_or(Script)?),
        "int" => Value::from(v.as_int().ok_or(Script)?),
        "float" => Value::Number(Number::from_f64(v.as_float().ok_or(Script)?).ok_or(Script)?),
        "tuple" | "list" => Value::Array(
            v.items()
                .ok_or(Script)?
                .into_iter()
                .map(|x| json(x, next))
                .collect::<Result<_>>()?,
        ),
        "dict" => Value::Object(
            v.pairs()
                .ok_or(Script)?
                .into_iter()
                .map(|(k, x)| Ok((k.as_str().ok_or(Script)?.into(), json(x, next)?)))
                .collect::<Result<_>>()?,
        ),
        _ => return Err(Script),
    })
}
