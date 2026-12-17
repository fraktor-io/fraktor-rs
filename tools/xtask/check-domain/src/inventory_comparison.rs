// SPDX-License-Identifier: Apache-2.0
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InventoryComparison {
  Equal,
  Missing,
  Extra,
  IgnoredMismatch,
  Filtered,
  Duplicate,
}
