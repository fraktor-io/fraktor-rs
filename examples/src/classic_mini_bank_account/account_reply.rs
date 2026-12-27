// SPDX-License-Identifier: Apache-2.0

//! Replies emitted by a classic bank account actor.

/// Replies sent by a classic account actor to `ctx.sender()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccountReply {
  /// Confirms a deposit and reports the updated balance.
  Deposited {
    /// Amount added.
    amount: u64,
    /// Balance after the deposit.
    balance: u64,
  },
  /// Rejects a deposit that would overflow `u64::MAX`.
  DepositExceedsLimit {
    /// Amount the rejected deposit asked for.
    requested: u64,
    /// Unchanged balance.
    balance: u64,
  },
  /// Confirms a withdrawal and reports the updated balance.
  Withdrawn {
    /// Amount subtracted.
    amount: u64,
    /// Balance after the withdrawal.
    balance: u64,
  },
  /// Rejects a withdrawal exceeding the available balance.
  InsufficientFunds {
    /// Amount the rejected withdrawal asked for.
    requested: u64,
    /// Balance available for a withdrawal.
    available: u64,
  },
  /// Reports the current account balance.
  Balance {
    /// Current balance.
    balance: u64,
  },
  /// Confirms account closure with its final balance before stopping.
  Closed {
    /// Identifier of the closed account.
    ledger_id: String,
    /// Balance at closure.
    final_balance: u64,
  },
}
