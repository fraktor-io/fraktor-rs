// SPDX-License-Identifier: Apache-2.0

//! Values of the paths that are completely resolved (#1015).

use alloc::collections::BTreeMap;

use crate::{
  resolve::ResolvedSlot,
  value::{ConfigPath, ConfigValue},
};

/// The value that each completed path has everywhere in the resolved document.
#[derive(Debug, Clone, Default)]
pub(crate) struct RetainedTargets(BTreeMap<ConfigPath, ResolvedSlot>);

impl RetainedTargets {
  /// Returns the result of `path`. A completed object around it decides first, because the document
  /// shows the fields that this object has.
  pub(crate) fn get(&self, path: &ConfigPath) -> Option<ResolvedSlot> {
    let segments = path.segments();
    let within_parent = (1..segments.len()).find_map(|len| {
      let parent = ConfigPath::from_segments(segments[..len].to_vec()).ok()?;
      let ResolvedSlot::Value(value) = self.0.get(&parent)? else {
        return None;
      };
      let child = segments[len..].iter().try_fold(value, |outer, key| match outer {
        | ConfigValue::Object(object) => object.get(key),
        | _ => None,
      });
      Some(child.map_or(ResolvedSlot::Omitted, |found| ResolvedSlot::Value(found.clone())))
    });
    within_parent.or_else(|| self.0.get(path).cloned())
  }

  /// Retains `slot` as the result of `path`, unless `path` was completed while `slot` was resolved.
  /// Returns the result of `path`.
  pub(crate) fn complete(&mut self, path: &ConfigPath, slot: ResolvedSlot) -> ResolvedSlot {
    self.0.entry(path.clone()).or_insert(slot).clone()
  }
}
