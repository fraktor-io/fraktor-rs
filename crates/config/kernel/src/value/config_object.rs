// SPDX-License-Identifier: Apache-2.0

//! Ordered map of configuration key-value entries with an attached source origin.

use alloc::{collections::BTreeMap, string::String, vec::Vec};
use core::fmt::{Display, Formatter, Result as FmtResult};

use fraktor_config_domain::concat::IndexKey;

use crate::value::{config_value::write_json_string, ConfigValue, Origin};

/// Deterministically ordered configuration object (HOCON analogue: `ConfigObject`).
#[derive(Debug, Clone)]
pub struct ConfigObject {
  entries: BTreeMap<String, ConfigValue>,
  origin: Origin,
}

impl ConfigObject {
  /// Creates an object from its entries map and source origin.
  pub fn new(entries: BTreeMap<String, ConfigValue>, origin: Origin) -> Self {
    Self { entries, origin }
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

  pub(crate) fn write_json(&self, out: &mut String) {
    out.push('{');
    for (idx, (key, value)) in self.entries.iter().enumerate() {
      if idx > 0 {
        out.push(',');
      }
      write_json_string(key, out);
      out.push(':');
      value.write_json(out);
    }
    out.push('}');
  }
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
