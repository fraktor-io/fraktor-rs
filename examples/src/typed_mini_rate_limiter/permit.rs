// SPDX-License-Identifier: Apache-2.0

//! Reply sent for a permit request.

/// Outcome of a request, carrying its ID.
#[derive(Debug, PartialEq, Eq)]
pub enum Permit {
  /// The caller received a permit.
  Granted(u32),
  /// The caller was rejected because the wait queue was full.
  QueueFull(u32),
}
