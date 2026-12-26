// SPDX-License-Identifier: Apache-2.0

//! Resolved value of a field, or its absence.

use crate::value::ConfigValue;

/// Final result for one field.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ResolvedSlot {
  Value(ConfigValue),
  Omitted,
}
