// SPDX-License-Identifier: Apache-2.0

//! Tagged configuration value tree with source origins and rendering.

use alloc::{
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::fmt::{Display, Formatter, Result as FmtResult};

use fraktor_config_domain::{
  literal::{EscapeDecoding, NumberShape},
  merge::{MergeDecision, ValueKind},
  text::NestingBudget,
};

use crate::{
  config_error::ConfigError,
  parse::{parse_hocon_value, IncludeHandling},
  render::{RenderOptions, Renderer},
  value::{BigInt, ConfigObject, NonNanF64, Origin, Unresolved},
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
  /// Arbitrary-precision exact integer outside `i64` range, or any integer with a spelling such as `007`.
  BigInt(BigInt, Origin),
  /// IEEE 754 double-precision floating-point number, which is infinite beyond the range of `f64`.
  Double(NonNanF64, Origin),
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
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::Parse`] when `input` is malformed or exceeds the default budget, and
  /// [`ConfigError::WrongType`] when it joins values that do not concatenate.
  pub fn parse_str(input: &str) -> Result<Self, ConfigError> {
    Self::parse_str_with_budget(input, NestingBudget::new(128, 16 * 1024 * 1024, 1_000_000))
  }

  /// Parses a HOCON or JSON root value under an explicit [`NestingBudget`].
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError::Parse`] when `input` is malformed or exceeds the budget, and
  /// [`ConfigError::WrongType`] when it joins values that do not concatenate.
  pub fn parse_str_with_budget(input: &str, budget: NestingBudget) -> Result<Self, ConfigError> {
    parse_hocon_value(input, &Origin::new("string", 1), budget, IncludeHandling::Refuse)
  }

  /// Reads all of `text` as a number, as the parser does, or returns `None` when it stands for none.
  pub fn from_number_text(text: &str, origin: Origin) -> Option<Self> {
    match NumberShape::scan(text.as_bytes()) {
      | NumberShape::Integer(len) if len == text.len() => match text.parse::<i64>() {
        | Ok(number) if number.to_string() == text => Some(Self::Int(number, origin)),
        | _ => BigInt::parse(text).map(|number| Self::BigInt(number, origin)),
      },
      | NumberShape::Decimal(len) if len == text.len() => {
        let value = text.parse::<f64>().ok()?;
        NonNanF64::with_source_text(value, text).map(|number| Self::Double(number, origin))
      },
      | _ => None,
    }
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

  /// Returns the text of a scalar, which has a number as it was written.
  pub(crate) fn scalar_text(&self) -> Option<String> {
    match self {
      | Self::Null(_) => Some("null".to_string()),
      | Self::Bool(flag, _) => Some(flag.to_string()),
      | Self::Int(number, _) => Some(number.to_string()),
      | Self::BigInt(number, _) => Some(number.source_text().to_string()),
      | Self::Double(number, _) => Some(number.source_text().map_or_else(|| number.to_string(), ToString::to_string)),
      | Self::String(text, _) => Some(text.clone()),
      | Self::List(..) | Self::Object(_) | Self::Unresolved(_) => None,
    }
  }

  /// Renders this value as `ConfigRenderOptions.concise` does.
  ///
  /// The text is compact JSON, except for an infinite number (`Infinity`) and for a value that is not resolved,
  /// such as `${path}` or `${?path}[1]`. A key whose layers wait for resolution stands once for each layer, and
  /// the last one wins. An integer outside `i64` range is a string.
  pub fn render_json(&self) -> String {
    let mut out = String::new();
    self.write_json(&mut out);
    out
  }

  /// Renders this value as text that parses back to an equal value.
  ///
  /// The text of an unresolved value keeps the substitutions, and what it parses to resolves to an equal value.
  /// No text expresses a merge that a partial resolution left inside a concatenation, nor that an object replaced
  /// another value and so ignores its fallbacks.
  pub fn render(&self, options: RenderOptions) -> String {
    Renderer::render_value(self, options)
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

  pub(crate) fn with_ignores_fallbacks(&self) -> Self {
    match self {
      | Self::Object(obj) => Self::Object(obj.with_ignores_fallbacks()),
      | other => other.clone(),
    }
  }

  /// Puts every value that waits for resolution into a merge stack of its own, so that a self-reference in it does not
  /// see a layer that is merged below.
  pub(crate) fn set_apart(self) -> Self {
    match self {
      | Self::Object(obj) if !obj.is_resolved() => {
        let entries = obj.entries().iter().map(|(key, value)| (key.clone(), value.clone().set_apart())).collect();
        Self::Object(obj.with_entries(entries))
      },
      | Self::Unresolved(_) => {
        let origin = self.origin().clone();
        let own = Self::Unresolved(Unresolved::DelayedMerge(vec![self], origin.clone()));
        Self::Unresolved(Unresolved::DelayedMerge(vec![own], origin))
      },
      | other => other,
    }
  }

  pub(crate) fn write_json(&self, out: &mut String) {
    match self {
      | Self::Null(_) => out.push_str("null"),
      | Self::Bool(b, _) => out.push_str(if *b { "true" } else { "false" }),
      | Self::Int(n, _) => out.push_str(&n.to_string()),
      | Self::BigInt(n, _) if n.as_str().parse::<i64>().is_ok() => out.push_str(n.as_str()),
      | Self::BigInt(n, _) => write_json_string(n.source_text(), out),
      | Self::Double(d, _) => out.push_str(&d.to_string()),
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
      | Self::Unresolved(unresolved) => unresolved.write_concise(out),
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
