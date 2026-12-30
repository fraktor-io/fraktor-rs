// SPDX-License-Identifier: Apache-2.0

use fraktor_config_domain::env::KnownOmission;

use crate::{
  resolve::resolved_slot::ResolvedSlot,
  value::{ConfigPath, ConfigValue, Unresolved},
};

/// The final value of a field, kept for the next reader.
#[derive(Debug, Clone)]
pub(super) struct Remembered {
  pub(super) slot: ResolvedSlot,
  /// The concatenation that the value was made of, when the field has nothing else.
  append: Option<ConfigValue>,
  /// Who finds the omission again, when the field has no value.
  pub(super) omission: KnownOmission,
}

impl Remembered {
  /// `definition` is all that the field at `path` is made of.
  pub(super) fn new(slot: ResolvedSlot, path: &ConfigPath, definition: ConfigValue, omission: KnownOmission) -> Self {
    let written = match definition {
      | ConfigValue::Unresolved(Unresolved::Copied { field, value, .. }) if field == *path => *value,
      | other => other,
    };
    let append = matches!(written, ConfigValue::Unresolved(Unresolved::Concatenation(..))).then_some(written);
    Self { slot, append, omission }
  }

  /// Whether the value was made of the concatenation `value` alone.
  pub(super) fn is_made_of(&self, value: &ConfigValue) -> bool {
    self.append.as_ref() == Some(value)
  }
}
