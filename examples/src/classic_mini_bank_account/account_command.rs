// SPDX-License-Identifier: Apache-2.0

//! Commands accepted by a classic bank account actor.

/// Commands handled by a classic account actor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccountCommand {
  /// Adds `amount` to the balance unless it would overflow `u64::MAX`.
  Deposit {
    /// Amount to add.
    amount: u64,
  },
  /// Subtracts `amount` from the balance when funds are sufficient.
  Withdraw {
    /// Amount to subtract.
    amount: u64,
  },
  /// Queries the current balance.
  GetBalance,
  /// Replies with the final balance and stops the account actor.
  Close,
}
