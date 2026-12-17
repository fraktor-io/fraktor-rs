// SPDX-License-Identifier: Apache-2.0

//! Commands accepted by the classic bank coordinator actor.

/// Commands handled by [`Bank`](super::Bank).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BankCommand {
  /// Opens a new child ledger actor under the bank coordinator.
  OpenAccount { ledger_id: String, initial_balance: u64 },
}
