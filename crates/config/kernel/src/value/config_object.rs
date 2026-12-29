// SPDX-License-Identifier: Apache-2.0

//! Ordered map of configuration key-value entries with an attached source origin.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::fmt::{Display, Formatter, Result as FmtResult};

use fraktor_config_domain::{
  concat::IndexKey,
  literal::RenderKey,
  merge::{MergeDecision, OriginDecision, ValueKind},
};

use crate::value::{config_value::write_json_string, delay_merge, ConfigValue, Origin, Unresolved};

/// Deterministically ordered configuration object (HOCON analogue: `ConfigObject`).
#[derive(Debug, Clone)]
pub struct ConfigObject {
  entries: BTreeMap<String, ConfigValue>,
  origin: Origin,
  ignores_fallbacks: bool,
}

impl ConfigObject {
  /// Creates an object from its entries map and source origin.
  pub fn new(entries: BTreeMap<String, ConfigValue>, origin: Origin) -> Self {
    Self { entries, origin, ignores_fallbacks: false }
  }

  pub(crate) fn from_parts(entries: BTreeMap<String, ConfigValue>, origin: Origin, ignores_fallbacks: bool) -> Self {
    Self { entries, origin, ignores_fallbacks }
  }

  pub(crate) fn value_kind(&self) -> ValueKind {
    if self.ignores_fallbacks {
      ValueKind::ClosedObject
    } else {
      ValueKind::Object
    }
  }

  /// Drops the marks left by values that were hidden where this object was defined, so that a copy
  /// of it merges with the fallbacks of the place it is copied to.
  pub(crate) fn reopened(self) -> Self {
    let entries = self
      .entries
      .into_iter()
      .map(|(key, value)| match value {
        | ConfigValue::Object(child) => (key, ConfigValue::Object(child.reopened())),
        | other => (key, other),
      })
      .collect();
    Self::new(entries, self.origin)
  }

  pub(crate) fn with_ignores_fallbacks(&self) -> Self {
    Self { entries: self.entries.clone(), origin: self.origin.clone(), ignores_fallbacks: true }
  }

  /// Replaces the entries and keeps the origin and whether this object ignores fallbacks.
  pub(crate) fn with_entries(&self, entries: BTreeMap<String, ConfigValue>) -> Self {
    Self { entries, origin: self.origin.clone(), ignores_fallbacks: self.ignores_fallbacks }
  }

  /// Merges this object with `fallback`, letting this object win on key conflicts.
  ///
  /// Nested objects merge recursively unless this object already ignores fallbacks (for example
  /// after hiding a non-object fallback). Non-object values and lists hide their fallbacks.
  pub fn with_fallback(&self, fallback: &Self) -> Self {
    match MergeDecision::decide(self.value_kind(), fallback.value_kind()) {
      | MergeDecision::MergeObjects => merge_objects_iter(self, fallback),
      | MergeDecision::CloseWinner => self.with_ignores_fallbacks(),
      | MergeDecision::KeepWinner | MergeDecision::KeepAbsent | MergeDecision::DelayMerge => self.clone(),
      | MergeDecision::TakeFallback => fallback.clone(),
    }
  }

  /// Drops the entries that no merge below `winner` can show, so that nobody evaluates them (`HOCON.md:778-788`).
  pub(crate) fn without_hidden_by(&self, winner: &Self) -> Self {
    let visible = self.entries.iter().filter_map(|(key, value)| {
      let above = winner.get(key);
      match (MergeDecision::decide(above.map_or(ValueKind::Absent, ConfigValue::value_kind), value.value_kind()), above)
      {
        | (MergeDecision::KeepWinner, _) => None,
        | (MergeDecision::MergeObjects, Some(ConfigValue::Object(above))) => match value {
          | ConfigValue::Object(below) => Some((key.clone(), ConfigValue::Object(below.without_hidden_by(above)))),
          | _ => Some((key.clone(), value.clone())),
        },
        | _ => Some((key.clone(), value.clone())),
      }
    });
    self.with_entries(visible.collect())
  }

  /// Returns the attached source [`Origin`].
  pub fn origin(&self) -> &Origin {
    &self.origin
  }

  /// Returns the ordered map of direct keys to values.
  pub fn entries(&self) -> &BTreeMap<String, ConfigValue> {
    &self.entries
  }

  /// Looks up a direct key without path splitting.
  pub fn get(&self, key: &str) -> Option<&ConfigValue> {
    self.entries.get(key)
  }

  /// Returns the number of direct entries.
  pub fn len(&self) -> usize {
    self.entries.len()
  }

  /// Returns `true` when this object has no entries.
  pub fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  /// Returns `true` when every entry in this object and all nested values are resolved.
  pub fn is_resolved(&self) -> bool {
    self.entries.values().all(ConfigValue::is_resolved)
  }

  /// Returns the entries in the order of rendered text: the keys that are numbers by their value, then the others.
  pub(crate) fn sorted_entries(&self) -> Vec<(&String, &ConfigValue)> {
    let mut entries: Vec<_> = self.entries.iter().collect();
    entries.sort_by(|(left, _), (right, _)| RenderKey::compare(left.as_bytes(), right.as_bytes()));
    entries
  }

  pub(crate) fn write_json(&self, out: &mut String) {
    out.push('{');
    for (idx, (key, value)) in self.sorted_entries().into_iter().enumerate() {
      if idx > 0 {
        out.push(',');
      }
      write_field(key, value, out);
    }
    out.push('}');
  }
}

/// Writes the key once for each layer that waits for resolution, the one that wins last.
fn write_field(key: &str, value: &ConfigValue, out: &mut String) {
  if let ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) = value {
    for (idx, layer) in layers.iter().rev().enumerate() {
      if idx > 0 {
        out.push(',');
      }
      write_field(key, layer, out);
    }
    return;
  }
  if let ConfigValue::Unresolved(Unresolved::Copied { value, .. }) = value {
    return write_field(key, value, out);
  }
  write_json_string(key, out);
  out.push(':');
  value.write_json(out);
}

impl PartialEq for ConfigObject {
  fn eq(&self, other: &Self) -> bool {
    self.entries == other.entries
  }
}

impl Display for ConfigObject {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    let mut out = String::new();
    self.write_json(&mut out);
    f.write_str(&out)
  }
}

/// Returns the values whose keys are list indexes, in numeric order, and drops the other entries.
pub(crate) fn indexed_values<K: AsRef<str>, V>(entries: impl IntoIterator<Item = (K, V)>) -> Vec<V> {
  let mut indexed: Vec<(u64, V)> = entries
    .into_iter()
    .filter_map(|(key, value)| IndexKey::parse(key.as_ref().as_bytes()).map(|index| (index.value(), value)))
    .collect();
  indexed.sort_by_key(|(index, _)| *index);
  indexed.into_iter().map(|(_, value)| value).collect()
}

fn merged_origin(winner: &ConfigObject, fallback: &ConfigObject) -> Origin {
  match OriginDecision::decide(winner.is_empty(), fallback.is_empty()) {
    | OriginDecision::Winner => winner.origin.clone(),
    | OriginDecision::Fallback => fallback.origin.clone(),
    | OriginDecision::Both => Origin::merged(&winner.origin, &fallback.origin),
  }
}

struct FallbackFrame<'a> {
  origin: Origin,
  ignores_fallbacks: bool,
  winner: &'a ConfigObject,
  fallback: &'a ConfigObject,
  keys: Vec<&'a str>,
  index: usize,
  out: BTreeMap<String, ConfigValue>,
  pending_key: Option<String>,
}

impl<'a> FallbackFrame<'a> {
  fn new(winner: &'a ConfigObject, fallback: &'a ConfigObject) -> Self {
    let mut keys: Vec<&'a str> = winner.entries.keys().map(String::as_str).collect();
    for key in fallback.entries.keys() {
      if !winner.entries.contains_key(key) {
        keys.push(key.as_str());
      }
    }
    Self {
      origin: merged_origin(winner, fallback),
      ignores_fallbacks: winner.ignores_fallbacks || fallback.ignores_fallbacks,
      winner,
      fallback,
      keys,
      index: 0,
      out: BTreeMap::new(),
      pending_key: None,
    }
  }
}

fn merge_objects_iter(winner: &ConfigObject, fallback: &ConfigObject) -> ConfigObject {
  let mut stack = vec![FallbackFrame::new(winner, fallback)];
  loop {
    let Some(frame) = stack.last_mut() else {
      return ConfigObject::new(BTreeMap::new(), Origin::new("merge", 0));
    };
    if frame.index < frame.keys.len() {
      let key = frame.keys[frame.index];
      frame.index += 1;
      let w_val = frame.winner.entries.get(key);
      let f_val = frame.fallback.entries.get(key);
      let w_kind = w_val.map_or(ValueKind::Absent, ConfigValue::value_kind);
      let f_kind = f_val.map_or(ValueKind::Absent, ConfigValue::value_kind);
      match MergeDecision::decide(w_kind, f_kind) {
        | MergeDecision::KeepAbsent => {},
        | MergeDecision::KeepWinner => {
          if let Some(val) = w_val {
            frame.out.insert(key.to_string(), val.clone());
          }
        },
        | MergeDecision::CloseWinner => {
          if let Some(val) = w_val {
            frame.out.insert(key.to_string(), val.with_ignores_fallbacks());
          }
        },
        | MergeDecision::TakeFallback => {
          if let Some(val) = f_val {
            frame.out.insert(key.to_string(), val.clone());
          }
        },
        | MergeDecision::MergeObjects => {
          if let (Some(ConfigValue::Object(w_obj)), Some(ConfigValue::Object(f_obj))) = (w_val, f_val) {
            frame.pending_key = Some(key.to_string());
            stack.push(FallbackFrame::new(w_obj, f_obj));
          }
        },
        | MergeDecision::DelayMerge => {
          if let (Some(w), Some(f)) = (w_val, f_val) {
            frame.out.insert(key.to_string(), delay_merge(w.clone(), f.clone()));
          }
        },
      }
      continue;
    }
    let Some(done) = stack.pop() else {
      continue;
    };
    let merged = ConfigObject::from_parts(done.out, done.origin, done.ignores_fallbacks);
    let Some(parent) = stack.last_mut() else {
      return merged;
    };
    if let Some(pk) = parent.pending_key.take() {
      parent.out.insert(pk, ConfigValue::Object(merged));
    }
  }
}
