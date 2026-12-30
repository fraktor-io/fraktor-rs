// SPDX-License-Identifier: Apache-2.0

//! Fields without a value, and the variables of the environment that they no longer hide (#3527).

use alloc::{string::String, vec::Vec};
use core::mem::replace;

use fraktor_config_domain::{
  env::{EnvLookup, KnownOmission, OmissionMemory},
  merge::ValueKind,
};

use super::Resolver;
use crate::{
  resolve::{remembered::Remembered, resolved_slot::ResolvedSlot},
  value::{ConfigPath, ConfigValue},
};

impl Resolver<'_> {
  /// The final value of the field at `path`, when it is known here.
  pub(super) fn recall(&mut self, path: &ConfigPath) -> Option<Remembered> {
    let known = self.memo.get(path)?.clone();
    if matches!(known.slot, ResolvedSlot::Value(_)) || self.gone.contains(path) {
      return Some(known);
    }
    if !known.omission.holds(self.shares_omissions(), self.exposures, self.visit_stack.len()) {
      return None;
    }
    self.private_omissions += u64::from(known.omission.is_private());
    Some(known)
  }

  /// Keeps what the field at `path` gave for later readers. `is_final` tells it for an omission, and `private_before`
  /// is the number of [`Self::private_omissions`] before the field was evaluated.
  pub(super) fn remember(
    &mut self,
    path: &ConfigPath,
    slot: &ResolvedSlot,
    definition: &ConfigValue,
    is_final: bool,
    private_before: u64,
  ) {
    self.exposures += u64::from(matches!(slot, ResolvedSlot::Value(ConfigValue::Object(_))));
    let private_found = self.private_omissions - private_before;
    let omission = KnownOmission::found(self.shares_omissions(), private_found, self.exposures, self.visit_stack.len());
    if matches!(slot, ResolvedSlot::Omitted) {
      self.private_omissions += u64::from(omission.is_private());
    }
    if slot.is_memoized(is_final) {
      self.memo.insert(path.clone(), Remembered::new(slot.clone(), path, definition.clone(), omission));
    }
  }

  /// Without an environment, an omission is the same for every reader.
  pub(super) fn shares_omissions(&self) -> bool {
    self.env.is_none() || self.omissions.is_shared()
  }

  /// Runs `read` while omissions are shared as `omissions` says, and goes back to the current state after it.
  pub(super) fn with_omissions<T>(&mut self, omissions: OmissionMemory, read: impl FnOnce(&mut Self) -> T) -> T {
    let around = replace(&mut self.omissions, omissions);
    let result = read(self);
    self.omissions = around;
    result
  }

  /// Notes that the resolved object around each of `paths` lacks it.
  pub(super) fn lose(&mut self, paths: Vec<ConfigPath>) {
    let known = self.gone.len();
    self.gone.extend(paths.into_iter().filter(|path| EnvLookup::exposes_omission(path.len())));
    self.exposures += u64::from(self.gone.len() > known);
  }

  /// Whether a reference that stands here passes over the definition at `path`, which the object around it has lost.
  pub(super) fn reads_removed_child(&mut self, path: &ConfigPath) -> bool {
    if self.env.is_none() {
      return false;
    }
    let is_gone = self.is_gone(path);
    let passes_over = self.omissions.passes_over(is_gone, self.settled.get(path).copied());
    if self.omissions.is_shared() {
      self.settled.entry(path.clone()).or_insert(passes_over);
    }
    passes_over
  }

  /// Whether the resolved object around `path` lacks it. Only told with an environment.
  pub(super) fn is_gone(&self, path: &ConfigPath) -> bool {
    self.env.is_some() && (self.gone.contains(path) || self.is_missing_in_resolved_parent(path))
  }

  /// Whether a field around `path` has its final value, and that value has nothing at `path`.
  fn is_missing_in_resolved_parent(&self, path: &ConfigPath) -> bool {
    let segments = path.segments();
    (1..segments.len()).any(|depth| {
      let resolved = ConfigPath::from_segments(segments[..depth].to_vec()).ok().and_then(|field| self.memo.get(&field));
      let Some(ResolvedSlot::Value(value)) = resolved.map(|known| &known.slot) else {
        return false;
      };
      let found = segments[depth..].iter().try_fold(value, |value, key| match value {
        | ConfigValue::Object(object) => object.get(key),
        | _ => None,
      });
      found.is_none()
    })
  }

  /// Whether an object around `path` has replaced a value of another kind. Only told with an environment.
  pub(super) fn is_in_replacing_object(&self, path: &[String]) -> bool {
    if self.env.is_none() {
      return false;
    }
    let mut object = self.root;
    let mut has_replaced = false;
    for key in path {
      has_replaced |= object.value_kind() == ValueKind::ClosedObject;
      match object.get(key) {
        | Some(ConfigValue::Object(child)) => object = child,
        | value => return has_replaced && value.is_some(),
      }
    }
    has_replaced
  }
}
