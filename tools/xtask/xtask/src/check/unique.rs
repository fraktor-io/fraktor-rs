// SPDX-License-Identifier: Apache-2.0
use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use serde_json::{Deserializer as JsonDeserializer, Result as JsonResult};
use serde_json::{Map, Value};
use std::fmt::{Formatter, Result as FmtResult};

/// serde_json::Value normally keeps only the last occurrence of each test name.
struct Unique;

impl<'de> DeserializeSeed<'de> for Unique {
  type Value = Value;
  fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
    d.deserialize_any(self)
  }
}
impl<'de> Visitor<'de> for Unique {
  type Value = Value;
  fn expecting(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("unique JSON keys")
  }
  fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Value, M::Error> {
    let mut out = Map::new();
    while let Some(key) = map.next_key::<String>()? {
      if out.insert(key, map.next_value_seed(Unique)?).is_some() {
        return Err(M::Error::custom("duplicate key"));
      }
    }
    Ok(Value::Object(out))
  }
  fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Value, S::Error> {
    let mut out = vec![];
    while let Some(v) = seq.next_element_seed(Unique)? {
      out.push(v)
    }
    Ok(Value::Array(out))
  }
  fn visit_str<E: Error>(self, v: &str) -> Result<Value, E> {
    Ok(v.into())
  }
  fn visit_bool<E: Error>(self, v: bool) -> Result<Value, E> {
    Ok(v.into())
  }
  fn visit_unit<E: Error>(self) -> Result<Value, E> {
    Ok(Value::Null)
  }
  fn visit_u64<E: Error>(self, v: u64) -> Result<Value, E> {
    Ok(v.into())
  }
  fn visit_i64<E: Error>(self, v: i64) -> Result<Value, E> {
    Ok(v.into())
  }
  fn visit_f64<E: Error>(self, v: f64) -> Result<Value, E> {
    Ok(v.into())
  }
}
pub(super) fn parse(text: &str) -> JsonResult<Value> {
  let mut json = JsonDeserializer::from_str(text);
  let value = Unique.deserialize(&mut json)?;
  json.end()?;
  Ok(value)
}
