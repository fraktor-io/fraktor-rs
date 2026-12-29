// SPDX-License-Identifier: Apache-2.0

use fraktor_config_domain::resolve::FieldOutcome;

use crate::value::ConfigValue;

/// What the evaluation of a field or of a reference gives.
#[derive(Debug, Clone)]
pub(super) enum ResolvedSlot {
  Value(ConfigValue),
  Omitted,
}

impl ResolvedSlot {
  /// Whether every later evaluation of the field gives the same. `is_final` tells it for an omission.
  pub(super) fn is_memoized(&self, is_final: bool) -> bool {
    let outcome = match self {
      | Self::Omitted => FieldOutcome::Omitted,
      | Self::Value(value) if value.is_resolved() => FieldOutcome::Resolved,
      | Self::Value(_) => FieldOutcome::Unresolved,
    };
    outcome.is_memoized(is_final)
  }
}
