// SPDX-License-Identifier: Apache-2.0
use alloc::vec::Vec;

/// One row of the table of permanent package names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PinnedName {
  pub path: Vec<u8>,
  pub name: Vec<u8>,
}
