// SPDX-License-Identifier: Apache-2.0
//! Strict ledger YAML value representation and parser mirroring `excluded_approvals.ledger_loader`.

use std::{fmt, fs, path::Path};

use serde::de::{Deserialize, Deserializer, EnumAccess, IgnoredAny, MapAccess, SeqAccess, VariantAccess, Visitor};
use serde_saphyr::{options::DuplicateKeyPolicy, MergeKeyPolicy};

/// Dynamically typed YAML node matching Python's `SafeLoader` + string timestamps.
#[derive(Clone, Debug, PartialEq)]
pub enum YamlValue {
  Null,
  Bool(bool),
  Int(i64),
  Float(f64),
  Str(String),
  Seq(Vec<YamlValue>),
  Map(Vec<(YamlValue, YamlValue)>),
}

impl YamlValue {
  pub fn get(&self, key: &str) -> Option<&YamlValue> {
    match self {
      | YamlValue::Map(entries) => {
        entries.iter().find(|(k, _)| matches!(k, YamlValue::Str(name) if name == key)).map(|(_, v)| v)
      },
      | _ => None,
    }
  }

  pub fn as_str(&self) -> Option<&str> {
    match self {
      | YamlValue::Str(s) => Some(s.as_str()),
      | _ => None,
    }
  }

  pub fn as_int(&self) -> Option<i64> {
    match self {
      | YamlValue::Int(n) => Some(*n),
      | _ => None,
    }
  }

  pub fn as_bool(&self) -> Option<bool> {
    match self {
      | YamlValue::Bool(b) => Some(*b),
      | _ => None,
    }
  }

  pub fn as_seq(&self) -> Option<&[YamlValue]> {
    match self {
      | YamlValue::Seq(items) => Some(items.as_slice()),
      | _ => None,
    }
  }

  pub fn is_map(&self) -> bool {
    matches!(self, YamlValue::Map(_))
  }

  pub fn is_null(&self) -> bool {
    matches!(self, YamlValue::Null)
  }

  pub fn is_text(&self) -> bool {
    matches!(self, YamlValue::Str(s) if !s.trim().is_empty())
  }

  pub fn is_case_name(&self) -> bool {
    matches!(self, YamlValue::Str(s) if !s.trim().is_empty() && s == s.trim())
  }

  /// Python truthiness (`bool(value)`).
  pub fn is_truthy(&self) -> bool {
    match self {
      | YamlValue::Null => false,
      | YamlValue::Bool(b) => *b,
      | YamlValue::Int(n) => *n != 0,
      | YamlValue::Float(f) => *f != 0.0,
      | YamlValue::Str(s) => !s.is_empty(),
      | YamlValue::Seq(items) => !items.is_empty(),
      | YamlValue::Map(entries) => !entries.is_empty(),
    }
  }

  pub fn repr_short(&self) -> String {
    match self {
      | YamlValue::Null => "None".to_owned(),
      | YamlValue::Bool(true) => "True".to_owned(),
      | YamlValue::Bool(false) => "False".to_owned(),
      | YamlValue::Int(n) => n.to_string(),
      | YamlValue::Float(f) => f.to_string(),
      | YamlValue::Str(s) => format!("{s:?}"),
      | YamlValue::Seq(_) => "[...]".to_owned(),
      | YamlValue::Map(_) => "{...}".to_owned(),
    }
  }
}

impl<'de> Deserialize<'de> for YamlValue {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_any(YamlValueVisitor)
  }
}

struct YamlValueVisitor;

impl<'de> Visitor<'de> for YamlValueVisitor {
  type Value = YamlValue;

  fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
    formatter.write_str("a YAML value")
  }

  fn visit_bool<E>(self, value: bool) -> Result<YamlValue, E> {
    Ok(YamlValue::Bool(value))
  }

  fn visit_i64<E>(self, value: i64) -> Result<YamlValue, E> {
    Ok(YamlValue::Int(value))
  }

  fn visit_u64<E>(self, value: u64) -> Result<YamlValue, E> {
    match i64::try_from(value) {
      | Ok(n) => Ok(YamlValue::Int(n)),
      | Err(_) => Ok(YamlValue::Float(value as f64)),
    }
  }

  fn visit_f64<E>(self, value: f64) -> Result<YamlValue, E> {
    Ok(YamlValue::Float(value))
  }

  fn visit_str<E>(self, value: &str) -> Result<YamlValue, E> {
    Ok(YamlValue::Str(value.to_owned()))
  }

  fn visit_string<E>(self, value: String) -> Result<YamlValue, E> {
    Ok(YamlValue::Str(value))
  }

  fn visit_unit<E>(self) -> Result<YamlValue, E> {
    Ok(YamlValue::Null)
  }

  fn visit_none<E>(self) -> Result<YamlValue, E> {
    Ok(YamlValue::Null)
  }

  fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<YamlValue, D::Error> {
    YamlValue::deserialize(deserializer)
  }

  fn visit_newtype_struct<D: Deserializer<'de>>(self, deserializer: D) -> Result<YamlValue, D::Error> {
    YamlValue::deserialize(deserializer)
  }

  fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<YamlValue, A::Error> {
    let mut items = Vec::new();
    while let Some(item) = seq.next_element()? {
      items.push(item);
    }
    Ok(YamlValue::Seq(items))
  }

  fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<YamlValue, A::Error> {
    let mut entries = Vec::new();
    while let Some(entry) = map.next_entry()? {
      entries.push(entry);
    }
    Ok(YamlValue::Map(entries))
  }

  fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<YamlValue, A::Error> {
    let (IgnoredAny, variant) = data.variant()?;
    variant.newtype_variant()
  }
}

/// Parse a YAML document using the strict ledger rules:
/// - Rejects duplicate mapping keys (`DuplicateKeyPolicy::Error`)
/// - Rejects YAML merge keys `<<` (`MergeKeyPolicy::Error`)
/// - Rejects YAML aliases `*anchor` (zero alias expansion budget)
/// - Decodes unquoted YAML 1.1 boolean words (`yes`/`no`/`on`/`off`/`y`/`n`/`true`/`false`) to
///   `YamlValue::Bool` to match PyYAML `SafeLoader`, while quoted strings remain `YamlValue::Str`
///   and dates/timestamps remain strings without crashing on invalid calendar days
pub fn parse_ledger_yaml(text: &str) -> Result<YamlValue, String> {
  if text.trim().is_empty() {
    return Ok(YamlValue::Map(Vec::new()));
  }
  let options = serde_saphyr::options! {
    budget: None,
    strict_booleans: false,
    duplicate_keys: DuplicateKeyPolicy::Error,
    merge_keys: MergeKeyPolicy::Error,
    leading_zero_numbers_as_strings: true,
    alias_limits: serde_saphyr::alias_limits! {
      max_total_replayed_events: 0,
      max_replay_stack_depth: 0,
      max_alias_expansions_per_anchor: 0,
    },
  };
  let value: YamlValue = serde_saphyr::from_str_with_options(text, options).map_err(|err| err.to_string())?;
  if value.is_null() {
    Ok(YamlValue::Map(Vec::new()))
  } else {
    Ok(value)
  }
}

/// Load a YAML file from disk with strict ledger rules, requiring a top-level mapping.
pub fn load_ledger_doc(path: &Path) -> Result<YamlValue, String> {
  if !path.is_file() {
    return Err(format!("台帳が無い: {}", path.display()));
  }
  let raw = fs::read_to_string(path).map_err(|err| format!("台帳を読めない ({}): {err}", path.display()))?;
  let doc = parse_ledger_yaml(&raw).map_err(|err| format!("台帳を読めない ({}): {err}", path.display()))?;
  if !doc.is_map() {
    return Err(format!("台帳のトップレベルがマッピングではない: {}", path.display()));
  }
  Ok(doc)
}
