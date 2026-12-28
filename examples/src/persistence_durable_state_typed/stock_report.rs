// SPDX-License-Identifier: Apache-2.0

//! Report of the durable stock entry.

use super::Stock;

/// The state of a stock entry at a revision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StockReport {
  /// The state.
  pub stock: Stock,
  /// How many writes and deletions the store has confirmed.
  pub revision: u64,
}
