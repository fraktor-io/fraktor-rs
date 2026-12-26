// SPDX-License-Identifier: Apache-2.0

//! Tagged configuration value tree with source origins and JSON rendering.

use alloc::{
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::fmt::{Display, Formatter, Result as FmtResult};

use fraktor_config_domain::{
  literal::EscapeDecoding,
  merge::{MergeDecision, ValueKind},
  text::NestingBudget,
};

use crate::{
  config_error::ConfigError,
  parse::parse_hocon_value,
  value::{BigInt, ConfigObject, FiniteF64, Origin, Unresolved},
};

/// Configuration value carrying its source [`Origin`] (HOCON analogue: `ConfigValue`).
#[derive(Debug, Clone)]
pub enum ConfigValue {
  /// Explicit JSON/HOCON `null`.
  Null(Origin),
  /// Boolean literal.
  Bool(bool, Origin),
  /// Signed 64-bit integer number.
  Int(i64, Origin),
  /// Arbitrary-precision exact integer outside `i64` range.
  BigInt(BigInt, Origin),
  /// Finite IEEE 754 double-precision floating-point number.
  Double(FiniteF64, Origin),
  /// UTF-8 string value.
  String(String, Origin),
  /// Ordered list of values.
  List(Vec<ConfigValue>, Origin),
  /// Nested key-value object.
  Object(ConfigObject),
  /// Unresolved substitution, concatenation, or delayed merge node.
  Unresolved(Unresolved),
}

impl ConfigValue {
  /// Parses a HOCON or JSON root value (`{...}`, `[...]`, or omitted-braces object).
  pub fn parse_str(input: &str) -> Result<Self, ConfigError> {
    Self::parse_str_with_budget(input, NestingBudget::new(128, 16 * 1024 * 1024, 1_000_000))
  }

  /// Parses a HOCON or JSON root value under an explicit [`NestingBudget`].
  pub fn parse_str_with_budget(input: &str, budget: NestingBudget) -> Result<Self, ConfigError> {
    parse_hocon_value(input, "string", budget)
  }

  /// Returns the source [`Origin`] attached to this value.
  pub fn origin(&self) -> &Origin {
    match self {
      | Self::Null(o)
      | Self::Bool(_, o)
      | Self::Int(_, o)
      | Self::BigInt(_, o)
      | Self::Double(_, o)
      | Self::String(_, o)
      | Self::List(_, o) => o,
      | Self::Object(obj) => obj.origin(),
      | Self::Unresolved(u) => u.origin(),
    }
  }

  /// Returns `true` when this value and all nested values contain no unresolved nodes.
  pub fn is_resolved(&self) -> bool {
    let mut stack = vec![self];
    while let Some(cur) = stack.pop() {
      match cur {
        | Self::Unresolved(_) => return false,
        | Self::List(items, _) => stack.extend(items.iter()),
        | Self::Object(obj) => stack.extend(obj.entries().values()),
        | _ => {},
      }
    }
    true
  }

  /// Returns the human-readable value kind name.
  pub fn type_name(&self) -> &'static str {
    match self {
      | Self::Null(_) => "null",
      | Self::Bool(_, _) => "boolean",
      | Self::Int(_, _) | Self::BigInt(_, _) | Self::Double(_, _) => "number",
      | Self::String(_, _) => "string",
      | Self::List(_, _) => "list",
      | Self::Object(_) => "object",
      | Self::Unresolved(_) => "unresolved",
    }
  }

  /// Renders this value as a compact RFC 8259 JSON string.
  pub fn render_json(&self) -> String {
    let mut out = String::new();
    self.write_json(&mut out);
    out
  }

  /// Merges this value with `fallback` according to [`MergeDecision`].
  ///
  /// Two objects merge recursively with `self` winning. Non-object values and lists ignore their
  /// fallback, and an object that hides a non-object fallback ignores any subsequent fallbacks.
  /// A merge whose outcome depends on an unresolved side is kept for resolution.
  pub fn with_fallback(&self, fallback: &Self) -> Self {
    match MergeDecision::decide(self.value_kind(), fallback.value_kind()) {
      | MergeDecision::MergeObjects => match (self, fallback) {
        | (Self::Object(winner), Self::Object(fb)) => Self::Object(winner.with_fallback(fb)),
        | _ => self.clone(),
      },
      | MergeDecision::DelayMerge => delay_merge(self.clone(), fallback.clone()),
      | MergeDecision::CloseWinner => self.with_ignores_fallbacks(),
      | MergeDecision::KeepWinner | MergeDecision::KeepAbsent => self.clone(),
      | MergeDecision::TakeFallback => fallback.clone(),
    }
  }

  pub(crate) fn value_kind(&self) -> ValueKind {
    match self {
      | Self::Null(_)
      | Self::Bool(_, _)
      | Self::Int(_, _)
      | Self::BigInt(_, _)
      | Self::Double(_, _)
      | Self::String(_, _) => ValueKind::Scalar,
      | Self::List(_, _) => ValueKind::List,
      | Self::Object(obj) => obj.value_kind(),
      | Self::Unresolved(_) => ValueKind::Unresolved,
    }
  }

  /// Returns `true` when both values are equal and come from the same place in the source.
  pub(crate) fn is_same_occurrence(&self, other: &Self) -> bool {
    self.origin() == other.origin() && self == other
  }

  /// Estimates the size of the value for the expansion budget.
  pub(crate) fn estimated_bytes(&self) -> u64 {
    let mut total: u64 = 0;
    let mut stack = vec![self];
    while let Some(cur) = stack.pop() {
      match cur {
        | Self::String(s, _) => total = total.saturating_add(s.len().max(1) as u64),
        | Self::BigInt(n, _) => total = total.saturating_add(n.as_str().len() as u64),
        | Self::List(items, _) => {
          total = total.saturating_add(8);
          stack.extend(items.iter());
        },
        | Self::Object(obj) => {
          total = total.saturating_add(8);
          for (k, v) in obj.entries() {
            total = total.saturating_add(k.len() as u64);
            stack.push(v);
          }
        },
        | _ => total = total.saturating_add(8),
      }
    }
    total
  }

  pub(crate) fn with_ignores_fallbacks(&self) -> Self {
    match self {
      | Self::Object(obj) => Self::Object(obj.with_ignores_fallbacks()),
      | other => other.clone(),
    }
  }

  pub(crate) fn write_json(&self, out: &mut String) {
    match self {
      | Self::Null(_) => out.push_str("null"),
      | Self::Bool(b, _) => out.push_str(if *b { "true" } else { "false" }),
      | Self::Int(n, _) => out.push_str(&n.to_string()),
      | Self::BigInt(n, _) => out.push_str(n.as_str()),
      | Self::Double(d, _) => out.push_str(&d.format_json()),
      | Self::String(s, _) => write_json_string(s, out),
      | Self::Object(obj) => obj.write_json(out),
      | Self::List(items, _) => {
        out.push('[');
        for (i, item) in items.iter().enumerate() {
          if i > 0 {
            out.push(',');
          }
          item.write_json(out);
        }
        out.push(']');
      },
      | Self::Unresolved(_) => out.push_str("\"<unresolved>\""),
    }
  }
}

pub(crate) fn delay_merge(winner: ConfigValue, fallback: ConfigValue) -> ConfigValue {
  let origin = winner.origin().clone();
  let mut stack = Vec::new();
  push_merge_layer(&mut stack, winner);
  push_merge_layer(&mut stack, fallback);
  ConfigValue::Unresolved(Unresolved::DelayedMerge(stack, origin))
}

fn push_merge_layer(stack: &mut Vec<ConfigValue>, value: ConfigValue) {
  match value {
    | ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) => stack.extend(layers),
    | other => stack.push(other),
  }
}

impl PartialEq for ConfigValue {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Null(_), Self::Null(_)) => true,
      | (Self::Bool(a, _), Self::Bool(b, _)) => a == b,
      | (Self::Int(a, _), Self::Int(b, _)) => a == b,
      | (Self::BigInt(a, _), Self::BigInt(b, _)) => a == b,
      | (Self::BigInt(b, _), Self::Int(i, _)) | (Self::Int(i, _), Self::BigInt(b, _)) => {
        b.as_str().parse::<i64>().ok() == Some(*i)
      },
      | (Self::Double(a, _), Self::Double(b, _)) => a == b,
      | (Self::BigInt(b, _), Self::Double(d, _)) | (Self::Double(d, _), Self::BigInt(b, _)) => b.eq_f64(d.get()),
      | (Self::Int(i, _), Self::Double(d, _)) | (Self::Double(d, _), Self::Int(i, _)) => {
        let raw = d.get();
        (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&raw)
          && (raw as i64) == *i
          && ((raw as i64) as f64) == raw
      },
      | (Self::String(a, _), Self::String(b, _)) => a == b,
      | (Self::List(a, _), Self::List(b, _)) => a == b,
      | (Self::Object(a), Self::Object(b)) => a == b,
      | (Self::Unresolved(a), Self::Unresolved(b)) => a == b,
      | _ => false,
    }
  }
}

impl Display for ConfigValue {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(&self.render_json())
  }
}

pub(crate) fn decode_json_escape(bytes: &[u8]) -> Result<(char, usize), &'static str> {
  match EscapeDecoding::decode(bytes) {
    | EscapeDecoding::Decoded { code_point, consumed } => {
      char::from_u32(code_point).map(|c| (c, consumed)).ok_or("invalid scalar")
    },
    | EscapeDecoding::Incomplete => Err("incomplete escape"),
    | EscapeDecoding::UnknownEscape => Err("unknown escape"),
    | EscapeDecoding::InvalidHex => Err("invalid unicode hex"),
    | EscapeDecoding::LoneSurrogate => Err("lone UTF-16 surrogate"),
  }
}

pub(crate) fn write_json_string(value: &str, out: &mut String) {
  out.push('"');
  for ch in value.chars() {
    match ch {
      | '"' => out.push_str("\\\""),
      | '\\' => out.push_str("\\\\"),
      | '\x08' => out.push_str("\\b"),
      | '\x0C' => out.push_str("\\f"),
      | '\n' => out.push_str("\\n"),
      | '\r' => out.push_str("\\r"),
      | '\t' => out.push_str("\\t"),
      | c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
      | c => out.push(c),
    }
  }
  out.push('"');
}
