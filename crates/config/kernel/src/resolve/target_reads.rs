// SPDX-License-Identifier: Apache-2.0

//! Paths that the evaluation of a substitution target reads (#1015).

use alloc::{
  collections::{BTreeMap, BTreeSet},
  string::String,
  vec,
  vec::Vec,
};

use fraktor_config_domain::resolve::WindowRelevance;

use crate::{
  resolve::SelfRefWindow,
  value::{ConfigObject, ConfigPath, ConfigValue, Unresolved},
};

/// The substitutions in the definitions of each path, as the document has them.
#[derive(Debug, Clone, Default)]
pub(crate) struct TargetReads(BTreeMap<ConfigPath, Vec<ConfigPath>>);

impl TargetReads {
  /// Returns whether one of `windows` can change the value of `target`, and the number of paths
  /// that were followed to find out. The first `container_floor` windows surround the array or the
  /// object that holds the substitution.
  pub(crate) fn look_into(
    &mut self,
    root: &ConfigObject,
    target: &ConfigPath,
    windows: &[SelfRefWindow],
    container_floor: usize,
  ) -> (bool, u64) {
    let mut seen = BTreeSet::new();
    let mut pending = vec![target.clone()];
    while let Some(read) = pending.pop() {
      if seen.contains(&read) {
        continue;
      }
      let is_relevant = windows.iter().enumerate().any(|(index, window)| {
        let (below, above) = (window.path().starts_with(&read), read.starts_with(window.path()));
        WindowRelevance::decide(below, above, index >= container_floor) == WindowRelevance::Relevant
      });
      if is_relevant {
        return (true, seen.len() as u64 + 1);
      }
      let references = self.0.entry(read.clone()).or_insert_with(|| {
        let mut found = Vec::new();
        collect_field(root, read.segments(), &mut found);
        found
      });
      pending.extend(references.iter().filter(|path| !seen.contains(*path)).cloned());
      seen.insert(read);
    }
    (false, seen.len() as u64)
  }
}

fn collect_field(object: &ConfigObject, segments: &[String], found: &mut Vec<ConfigPath>) {
  if let Some((value, rest)) = segments.split_first().and_then(|(key, rest)| Some((object.get(key)?, rest))) {
    collect(value, rest, found);
  }
}

/// Adds the substitutions that decide the field at `segments` below `value`. A substitution in
/// place of an object around that field counts as a whole.
fn collect(value: &ConfigValue, segments: &[String], found: &mut Vec<ConfigPath>) {
  match value {
    | ConfigValue::Object(object) if segments.is_empty() => {
      object.entries().values().for_each(|field| collect(field, segments, found));
    },
    | ConfigValue::Object(object) => collect_field(object, segments, found),
    | ConfigValue::List(items, _) if segments.is_empty() => {
      items.iter().for_each(|item| collect(item, segments, found));
    },
    | ConfigValue::Unresolved(Unresolved::Substitution { path, .. }) => found.push(path.clone()),
    | ConfigValue::Unresolved(Unresolved::Concatenation(parts, _)) => {
      parts.iter().for_each(|part| collect(part.value(), segments, found));
    },
    | ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) => {
      layers.iter().for_each(|layer| collect(layer, segments, found));
    },
    | _ => {},
  }
}
