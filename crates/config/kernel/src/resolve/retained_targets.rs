// SPDX-License-Identifier: Apache-2.0

//! Values of the paths that are completely resolved (#1015).

use alloc::collections::BTreeMap;

use crate::{
  resolve::{ResolvedSlot, SelfRefWindow, TargetReads},
  value::{ConfigObject, ConfigPath, ConfigValue},
};

/// The value that each completed path has everywhere in the resolved document.
#[derive(Debug, Clone, Default)]
pub(crate) struct RetainedTargets {
  slots: BTreeMap<ConfigPath, ResolvedSlot>,
  reads: TargetReads,
}

impl RetainedTargets {
  /// Returns the result of `path`. A completed object around it decides first, because the document
  /// shows the fields that this object has.
  pub(crate) fn get(&self, path: &ConfigPath) -> Option<ResolvedSlot> {
    let segments = path.segments();
    let within_parent = (1..segments.len()).find_map(|len| {
      let parent = ConfigPath::from_segments(segments[..len].to_vec()).ok()?;
      let ResolvedSlot::Value(value) = self.slots.get(&parent)? else {
        return None;
      };
      let child = segments[len..].iter().try_fold(value, |outer, key| match outer {
        | ConfigValue::Object(object) => object.get(key),
        | _ => None,
      });
      Some(child.map_or(ResolvedSlot::Omitted, |found| ResolvedSlot::Value(found.clone())))
    });
    within_parent.or_else(|| self.slots.get(path).cloned())
  }

  /// Returns the result of `path` for a substitution inside `windows`, unless one of them can
  /// change it, and the number of paths that were followed to find out. `HOCON.md` lines 847-848: a
  /// substitution has the final value of its path, whichever unrelated definition holds it.
  pub(crate) fn get_within(
    &mut self,
    path: &ConfigPath,
    root: &ConfigObject,
    windows: &[SelfRefWindow],
    container_floor: usize,
  ) -> (Option<ResolvedSlot>, u64) {
    let slot = self.get(path);
    if slot.is_none() || windows.is_empty() {
      return (slot, 0);
    }
    let (is_changed, steps) = self.reads.look_into(root, path, windows, container_floor);
    (slot.filter(|_| !is_changed), steps)
  }

  /// Retains `slot` as the result of `path`, unless `path` was completed while `slot` was resolved.
  /// Returns the result of `path`.
  pub(crate) fn complete(&mut self, path: &ConfigPath, slot: ResolvedSlot) -> ResolvedSlot {
    self.slots.entry(path.clone()).or_insert(slot).clone()
  }
}
