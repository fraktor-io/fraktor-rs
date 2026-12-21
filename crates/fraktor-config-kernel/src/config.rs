// SPDX-License-Identifier: Apache-2.0

//! Configuration query surface over a parsed [`ConfigObject`] root.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
};
use core::fmt::{Display, Formatter, Result as FmtResult};

use fraktor_config_domain::{literal::NumberShape, text::NestingBudget};

use crate::{
  config_error::ConfigError,
  parse::parse_json_object,
  value::{format_double, ConfigObject, ConfigPath, ConfigValue, Origin},
};

/// Parsed configuration tree exposing typed path-based reads (HOCON analogue: `Config`).
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
  root: ConfigObject,
}

impl Config {
  /// Creates an empty configuration.
  pub fn empty() -> Self {
    Self { root: ConfigObject::new(BTreeMap::new(), Origin::new("empty config", 0)) }
  }

  /// Wraps a [`ConfigObject`] as a `Config`.
  pub fn from_object(root: ConfigObject) -> Self {
    Self { root }
  }

  /// Parses an RFC 8259 JSON object string into a `Config` with line-bearing [`Origin`]s.
  pub fn parse_str(input: &str) -> Result<Self, ConfigError> {
    Self::parse_str_with_budget(input, NestingBudget::new(128, 16 * 1024 * 1024, 1_000_000))
  }

  /// Parses an RFC 8259 JSON object string under an explicit [`NestingBudget`].
  pub fn parse_str_with_budget(input: &str, budget: NestingBudget) -> Result<Self, ConfigError> {
    parse_json_object(input, "string", budget).map(Self::from_object)
  }

  /// Returns a reference to the root [`ConfigObject`].
  pub fn root(&self) -> &ConfigObject {
    &self.root
  }

  /// Returns `true` when `path` exists and its value is not `null`.
  pub fn has_path(&self, path: &str) -> Result<bool, ConfigError> {
    self.has_path_inner(path, false)
  }

  /// Returns `true` when `path` exists in the tree, even if its value is `null`.
  pub fn has_path_or_null(&self, path: &str) -> Result<bool, ConfigError> {
    self.has_path_inner(path, true)
  }

  /// Returns `true` when `path` exists and is `null`, or `Missing` when absent.
  pub fn get_is_null(&self, path: &str) -> Result<bool, ConfigError> {
    Ok(matches!(self.lookup_value(path)?, ConfigValue::Null(_)))
  }

  /// Returns the [`ConfigValue`] at `path`, including `Null` when explicitly null.
  pub fn get_value(&self, path: &str) -> Result<ConfigValue, ConfigError> {
    self.lookup_value(path).cloned()
  }

  /// Reads `path` as a string, converting numbers and booleans per `HOCON.md`.
  pub fn get_string(&self, path: &str) -> Result<String, ConfigError> {
    match self.lookup_non_null(path)? {
      | ConfigValue::String(s, _) => Ok(s.clone()),
      | ConfigValue::Int(n, _) => Ok(n.to_string()),
      | ConfigValue::Double(d, _) => Ok(format_double(*d)),
      | ConfigValue::Bool(b, _) => Ok(if *b { "true" } else { "false" }.to_string()),
      | other => Err(wrong_type(path, "string", other.type_name())),
    }
  }

  /// Reads `path` as a boolean, accepting `true`/`yes`/`on` and `false`/`no`/`off` strings.
  pub fn get_bool(&self, path: &str) -> Result<bool, ConfigError> {
    match self.lookup_non_null(path)? {
      | ConfigValue::Bool(b, _) => Ok(*b),
      | ConfigValue::String(s, _) => match s.as_str() {
        | "true" | "yes" | "on" => Ok(true),
        | "false" | "no" | "off" => Ok(false),
        | _ => Err(wrong_type(path, "boolean", "string")),
      },
      | other => Err(wrong_type(path, "boolean", other.type_name())),
    }
  }

  /// Reads `path` as a signed 32-bit integer with range checking.
  pub fn get_int(&self, path: &str) -> Result<i32, ConfigError> {
    i32::try_from(self.get_long(path)?).map_err(|_| bad_value(path, "integer value out of 32-bit range"))
  }

  /// Reads `path` as a signed 64-bit integer with range checking.
  pub fn get_long(&self, path: &str) -> Result<i64, ConfigError> {
    match self.lookup_non_null(path)? {
      | ConfigValue::Int(n, _) => Ok(*n),
      | ConfigValue::Double(d, _) => f64_to_i64(path, *d),
      | ConfigValue::String(s, _) => match NumberShape::scan(s.as_bytes()) {
        | NumberShape::Integer(n) if n == s.len() => s.parse().map_err(|_| bad_value(path, "out of 64-bit range")),
        | NumberShape::Decimal(n) if n == s.len() => f64_to_i64(path, parse_str_f64(path, s)?),
        | _ => Err(wrong_type(path, "number", "string")),
      },
      | other => Err(wrong_type(path, "number", other.type_name())),
    }
  }

  /// Reads `path` as an IEEE 754 `f64`.
  pub fn get_double(&self, path: &str) -> Result<f64, ConfigError> {
    match self.lookup_non_null(path)? {
      | ConfigValue::Double(d, _) => Ok(*d),
      | ConfigValue::Int(n, _) => Ok(*n as f64),
      | ConfigValue::String(s, _) => parse_str_f64(path, s),
      | other => Err(wrong_type(path, "number", other.type_name())),
    }
  }

  /// Reads `path` as a nested sub-[`Config`].
  pub fn get_config(&self, path: &str) -> Result<Self, ConfigError> {
    match self.lookup_non_null(path)? {
      | ConfigValue::Object(obj) => Ok(Self::from_object(obj.clone())),
      | other => Err(wrong_type(path, "object", other.type_name())),
    }
  }

  fn has_path_inner(&self, path: &str, allow_null: bool) -> Result<bool, ConfigError> {
    match self.lookup_value(path) {
      | Ok(v) => Ok(allow_null || !matches!(v, ConfigValue::Null(_))),
      | Err(ConfigError::Missing { .. } | ConfigError::WrongType { .. }) => Ok(false),
      | Err(err) => Err(err),
    }
  }

  fn lookup_value(&self, path_str: &str) -> Result<&ConfigValue, ConfigError> {
    let path = ConfigPath::parse(path_str)?;
    let (segs, mut cur) = (path.segments(), &self.root);
    for (idx, seg) in segs[..segs.len().saturating_sub(1)].iter().enumerate() {
      match cur.get(seg) {
        | Some(ConfigValue::Object(child)) => cur = child,
        | Some(ConfigValue::Null(_)) | None => return Err(ConfigError::Missing { path: path_str.to_string() }),
        | Some(other) => {
          let prefix = ConfigPath::from_segments(segs[..=idx].to_vec()).map_or_else(|_| seg.clone(), |p| p.render());
          return Err(wrong_type(&prefix, "object", other.type_name()));
        },
      }
    }
    cur.get(path.last()).ok_or_else(|| ConfigError::Missing { path: path_str.to_string() })
  }

  fn lookup_non_null(&self, path_str: &str) -> Result<&ConfigValue, ConfigError> {
    match self.lookup_value(path_str)? {
      | ConfigValue::Null(_) => Err(ConfigError::Null { path: path_str.to_string() }),
      | val => Ok(val),
    }
  }
}

impl Display for Config {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    Display::fmt(&self.root, f)
  }
}

fn wrong_type(path: &str, expected: &'static str, actual: &'static str) -> ConfigError {
  ConfigError::WrongType { path: path.to_string(), expected, actual }
}

fn bad_value(path: &str, reason: &str) -> ConfigError {
  ConfigError::BadValue { path: path.to_string(), reason: reason.to_string() }
}

fn f64_to_i64(path: &str, value: f64) -> Result<i64, ConfigError> {
  if !value.is_finite() || !(-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&value) {
    return Err(bad_value(path, "number out of 64-bit integer range"));
  }
  Ok(value as i64)
}

fn parse_str_f64(path: &str, text: &str) -> Result<f64, ConfigError> {
  match NumberShape::scan(text.as_bytes()) {
    | NumberShape::Integer(n) | NumberShape::Decimal(n) if n == text.len() => {
      let v = text.parse::<f64>().map_err(|_| wrong_type(path, "number", "string"))?;
      if v.is_finite() {
        Ok(v)
      } else {
        Err(bad_value(path, "number out of finite f64 range"))
      }
    },
    | _ => Err(wrong_type(path, "number", "string")),
  }
}
