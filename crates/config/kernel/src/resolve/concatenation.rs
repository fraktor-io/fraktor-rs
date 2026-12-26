// SPDX-License-Identifier: Apache-2.0

//! Concatenation of resolved values.

use alloc::{
  string::{String, ToString},
  vec::Vec,
};

use fraktor_config_domain::concat::{ConcatDecision, ConcatKind, IndexKey};

use crate::{
  config_error::ConfigError,
  value::{indexed_values, ConfigPath, ConfigValue, Origin},
};

/// Joins the present parts of a concatenation, or returns `None` when it has no value.
///
/// The whitespace next to an omitted substitution counts beside a simple value only, because the
/// substitution stands for an empty string there and for an empty list or object otherwise.
pub(crate) fn concatenate(
  path: &ConfigPath,
  parts: Vec<(&str, Option<ConfigValue>)>,
  origin: &Origin,
) -> Result<Option<ConfigValue>, ConfigError> {
  let mut joined: Option<ConfigValue> = None;
  let mut gap = String::new();
  for (part_gap, value) in parts {
    gap.push_str(part_gap);
    let Some(next) = value else {
      continue;
    };
    joined = Some(match joined {
      | Some(left) => join_values(path, left, &gap, next)?,
      | None => join_gap(&gap, next, true),
    });
    gap.clear();
  }
  Ok(match joined {
    | Some(value) => Some(join_gap(&gap, value, false)),
    | None if gap.is_empty() => None,
    | None => Some(ConfigValue::String(gap, origin.clone())),
  })
}

fn join_gap(gap: &str, value: ConfigValue, leading: bool) -> ConfigValue {
  if gap.is_empty() || matches!(value, ConfigValue::List(..) | ConfigValue::Object(_)) {
    return value;
  }
  let text = simple_text(&value);
  let joined = if leading { [gap, &text].concat() } else { [&text, gap].concat() };
  ConfigValue::String(joined, value.origin().clone())
}

fn join_values(
  path: &ConfigPath,
  left: ConfigValue,
  gap: &str,
  right: ConfigValue,
) -> Result<ConfigValue, ConfigError> {
  let left_kind = concat_kind(&left, &right);
  let right_kind = concat_kind(&right, &left);
  match (ConcatDecision::decide(left_kind, right_kind), left, right) {
    | (ConcatDecision::JoinStrings, l, r) => {
      let mut text = simple_text(&l);
      text.push_str(gap);
      text.push_str(&simple_text(&r));
      Ok(ConfigValue::String(text, l.origin().clone()))
    },
    | (ConcatDecision::AppendLists, ConfigValue::List(mut a, origin), ConfigValue::List(b, _)) => {
      a.extend(b);
      Ok(ConfigValue::List(a, origin))
    },
    | (ConcatDecision::AppendLists, ConfigValue::List(mut a, origin), ConfigValue::Object(b)) => {
      a.extend(indexed_values(b.entries().iter().map(|(k, v)| (k.as_str(), v.clone()))));
      Ok(ConfigValue::List(a, origin))
    },
    | (ConcatDecision::AppendLists, ConfigValue::Object(a), ConfigValue::List(b, _)) => {
      let mut items = indexed_values(a.entries().iter().map(|(k, v)| (k.as_str(), v.clone())));
      items.extend(b);
      Ok(ConfigValue::List(items, a.origin().clone()))
    },
    | (ConcatDecision::MergeObjects, ConfigValue::Object(a), ConfigValue::Object(b)) => {
      Ok(ConfigValue::Object(b.with_fallback(&a)))
    },
    | _ => Err(ConfigError::WrongType {
      path: path.render(),
      expected: kind_label(left_kind),
      actual: kind_label(right_kind),
    }),
  }
}

fn concat_kind(value: &ConfigValue, other: &ConfigValue) -> ConcatKind {
  match value {
    | ConfigValue::List(..) => ConcatKind::List,
    | ConfigValue::Object(obj)
      if matches!(other, ConfigValue::List(..))
        && obj.entries().keys().any(|k| IndexKey::parse(k.as_bytes()).is_some()) =>
    {
      ConcatKind::IndexedObject
    },
    | ConfigValue::Object(_) => ConcatKind::Object,
    | _ => ConcatKind::Simple,
  }
}

fn simple_text(value: &ConfigValue) -> String {
  match value {
    | ConfigValue::String(s, _) => s.clone(),
    | ConfigValue::Null(_) => "null".to_string(),
    | ConfigValue::Bool(b, _) => if *b { "true" } else { "false" }.to_string(),
    | ConfigValue::Int(n, _) => n.to_string(),
    | ConfigValue::BigInt(n, _) => n.as_str().to_string(),
    | ConfigValue::Double(d, _) => d.format_json(),
    | _ => String::new(),
  }
}

fn kind_label(kind: ConcatKind) -> &'static str {
  match kind {
    | ConcatKind::Simple => "string",
    | ConcatKind::List => "list",
    | ConcatKind::Object | ConcatKind::IndexedObject => "object",
  }
}
