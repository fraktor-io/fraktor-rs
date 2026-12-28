// SPDX-License-Identifier: Apache-2.0

//! Persistence signals that the event-sourced shopping cart reports.

use super::Cart;

/// What a cart tells its observer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CartNotice {
  /// The recovery ended with this cart.
  Recovered(Cart),
  /// The snapshot store has the cart as it was after an event.
  SnapshotSaved {
    /// Sequence number of that event.
    sequence_nr: u64,
  },
}
