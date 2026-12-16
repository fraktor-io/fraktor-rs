// SPDX-License-Identifier: Apache-2.0

//! Replies emitted by a classic bank account actor.

/// Replies sent by a classic account actor to `ctx.sender()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccountReply {
  /// Confirms a deposit and reports the updated balance.
  Deposited { amount: u64, balance: u64 },
  /// Rejects a deposit that would overflow `u64::MAX`.
  DepositExceedsLimit { requested: u64, balance: u64 },
  /// Confirms a withdrawal and reports the updated balance.
  Withdrawn { amount: u64, balance: u64 },
  /// Rejects a withdrawal exceeding the available balance.
  InsufficientFunds { requested: u64, available: u64 },
  /// Reports the current account balance.
  Balance { balance: u64 },
  /// Confirms account closure with its final balance before stopping.
  Closed { account_id: String, final_balance: u64 },
}
