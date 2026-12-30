// SPDX-License-Identifier: Apache-2.0

//! Tagged configuration value tree with source origins and rendering.

use alloc::{
  boxed::Box,
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  fmt::{Display, Formatter, Result as FmtResult},
  slice::from_ref,
};

use fraktor_config_domain::{
  concat::{ConcatKind, IndexKey},
  literal::{EscapeDecoding, NumberShape},
  merge::{MergeDecision, ValueKind},
  resolve::{cycle::CopiedReading, omission::ValueShape, CopyForm, NamedField},
  text::NestingBudget,
};

use crate::{
  config_error::ConfigError,
  parse::{parse_hocon_value, IncludeHandling},
  render::{RenderOptions, Renderer},
  value::{BigInt, ConfigObject, ConfigPath, NonNanF64, Origin, Unresolved},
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

  /// The line and the offset at which the document defines the field with this value first.
  pub(crate) fn first_position(&self) -> (usize, usize) {
    let nested = match self {
      | Self::Object(object) => object.entries().values().map(Self::first_position).min(),
      | Self::Unresolved(Unresolved::DelayedMerge(layers, _)) => layers.iter().map(Self::first_position).min(),
      | _ => None,
    };
    nested.unwrap_or_else(|| (self.origin().line(), self.origin().offset()))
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
  /// A value that a partial resolution copied from another field is written as a reference to that field where its own
  /// text would mean something else, such as a merge inside a concatenation. No text expresses that an object replaced
  /// another value and so ignores its fallbacks, nor every copy between fields that refer to each other.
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

  /// The merge stack of this value, the winning layer first. A value that merges with nothing is the only layer.
  pub(crate) fn merge_layers(&self) -> &[Self] {
    match self {
      | Self::Unresolved(Unresolved::DelayedMerge(layers, _)) => layers,
      | other => from_ref(other),
    }
  }

  /// How this value takes part in a concatenation with `other`.
  pub(crate) fn concat_kind_with(&self, other: &Self) -> ConcatKind {
    match self {
      | Self::List(..) => ConcatKind::List,
      | Self::Object(obj)
        if matches!(other, Self::List(..))
          && obj.entries().keys().any(|key| IndexKey::parse(key.as_bytes()).is_some()) =>
      {
        ConcatKind::IndexedObject
      },
      | Self::Object(_) => ConcatKind::Object,
      | _ => ConcatKind::Simple,
    }
  }

  /// What a copy of this value counts for the expansion budget.
  pub(crate) fn estimated_bytes(&self) -> u64 {
    let mut total: u64 = 0;
    let mut stack = vec![self];
    while let Some(value) = stack.pop() {
      match value {
        | Self::String(text, _) => total = total.saturating_add(text.len().max(1) as u64),
        | Self::BigInt(number, _) => total = total.saturating_add(number.as_str().len() as u64),
        | Self::List(items, _) => {
          total = total.saturating_add(8);
          stack.extend(items);
        },
        | Self::Object(obj) => {
          total = total.saturating_add(8);
          for (key, entry) in obj.entries() {
            total = total.saturating_add(key.len() as u64);
            stack.push(entry);
          }
        },
        | _ => total = total.saturating_add(8),
      }
    }
    total
  }

  /// Returns `true` when this value of the field at `path` means the same in every other field.
  pub(crate) fn is_free_of(&self, path: &[String]) -> bool {
    match self {
      | Self::Unresolved(Unresolved::Substitution { path: target, include_keys, .. }) => {
        // An included reference is looked up at both paths.
        let from_root = target.segments().get(*include_keys..).unwrap_or_default();
        [target.segments(), from_root]
          .into_iter()
          .all(|target| CopyForm::is_free_reference(path.starts_with(target), target.starts_with(path)))
      },
      | _ => self.is_resolved(),
    }
  }

  /// Classifies the tree from its leaves, in operand order and from the winning merge layer down.
  pub(crate) fn may_be_omitted(&self) -> bool {
    let shape = match self {
      | Self::Unresolved(Unresolved::Substitution { optional, .. }) => ValueShape::Substitution { optional: *optional },
      | Self::Unresolved(Unresolved::Concatenation(parts, _)) => {
        parts.iter().fold(ValueShape::Empty, |prefix, part| ValueShape::Part {
          before: prefix.may_be_omitted(),
          gap_bytes: part.gap().len(),
          value: part.value().may_be_omitted(),
        })
      },
      | Self::Unresolved(Unresolved::DelayedMerge(layers, _)) => {
        layers.iter().fold(ValueShape::Empty, |stack, layer| ValueShape::Layer {
          above: stack.may_be_omitted(),
          value: layer.may_be_omitted(),
        })
      },
      | Self::Unresolved(Unresolved::Copied { value, .. }) => ValueShape::Copy { value: value.may_be_omitted() },
      | _ => ValueShape::Concrete,
    };
    shape.may_be_omitted()
  }

  /// The field that this value names, seen from the field at `path`.
  pub(crate) fn named_field(&self, path: &[String]) -> NamedField {
    match self {
      | Self::Unresolved(Unresolved::Copied { field, .. }) if field.segments() == path => NamedField::Itself,
      | Self::Unresolved(Unresolved::Substitution { .. } | Unresolved::Copied { .. }) => NamedField::Another,
      | _ => NamedField::Nothing,
    }
  }

  /// Whether a reference in this value reads the field at `field`, a part of it, or an object around it.
  pub(crate) fn leads_to(&self, field: &[String]) -> bool {
    match self {
      | Self::Object(object) => object.entries().values().any(|entry| entry.leads_to(field)),
      | Self::List(items, _) => items.iter().any(|item| item.leads_to(field)),
      | Self::Unresolved(Unresolved::Concatenation(parts, _)) => parts.iter().any(|part| part.value().leads_to(field)),
      | Self::Unresolved(Unresolved::DelayedMerge(layers, _)) => layers.iter().any(|layer| layer.leads_to(field)),
      | Self::Unresolved(Unresolved::Copied { field: from, value, .. }) => {
        !CopyForm::is_free_reference(field.starts_with(from.segments()), from.segments().starts_with(field))
          || value.leads_to(field)
      },
      | Self::Unresolved(Unresolved::Substitution { .. }) => !self.is_free_of(field),
      | _ => false,
    }
  }

  /// Lets a copy remember that a reference has read it once more.
  pub(crate) fn read_by(self, by: CopiedReading) -> Self {
    match self {
      | Self::Unresolved(Unresolved::Copied { field, value, reading }) => {
        Self::Unresolved(Unresolved::Copied { field, value, reading: reading.read_again(by) })
      },
      | other => other,
    }
  }

  /// Copies this value of the field at `path`. What depends on its place there keeps the name of its field.
  pub(crate) fn copied_from(self, path: &mut Vec<String>) -> Result<Self, ConfigError> {
    if self.is_free_of(path) || self.named_field(path) == NamedField::Itself {
      return Ok(self);
    }
    let Self::Object(obj) = self else {
      let field = ConfigPath::from_segments(path.clone())?;
      return Ok(Self::Unresolved(Unresolved::Copied { field, value: Box::new(self), reading: CopiedReading::Entry }));
    };
    let mut entries = BTreeMap::new();
    for (key, value) in obj.entries() {
      path.push(key.clone());
      let copy = value.clone().copied_from(path)?;
      path.pop();
      entries.insert(key.clone(), copy);
    }
    Ok(Self::Object(obj.with_entries(entries)))
  }

  /// Makes this value a merge stack of its own. It merges with the layers of the field that it is copied to, and what is
  /// in it does not read them. A stack that is added to another one gives its layers to it, so this one is a layer.
  pub(crate) fn set_apart(self) -> Self {
    let origin = self.origin().clone();
    let own = Self::Unresolved(Unresolved::DelayedMerge(vec![self], origin.clone()));
    Self::Unresolved(Unresolved::DelayedMerge(vec![own], origin))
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
