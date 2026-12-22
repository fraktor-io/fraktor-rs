// SPDX-License-Identifier: Apache-2.0
use super::Evidence;

/// What reading the records of one metric gave.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reading {
  /// The records could not be read.
  Unreadable,
  /// The records were read and counted.
  Read(Evidence),
}
