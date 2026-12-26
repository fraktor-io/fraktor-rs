// SPDX-License-Identifier: Apache-2.0

//! Outcome of resolving one field or substitution.

use crate::value::ConfigValue;

/// A resolved value, or a field that an undefined optional substitution leaves out.
#[derive(Debug, Clone)]
pub(crate) enum ResolvedSlot {
  Value(ConfigValue),
  Omitted,
}

impl ResolvedSlot {
  /// Returns `true` when the result contains no unresolved nodes, so that it can be kept.
  pub(crate) fn is_resolved(&self) -> bool {
    match self {
      | Self::Omitted => true,
      | Self::Value(value) => value.is_resolved(),
    }
  }
}
