// SPDX-License-Identifier: Apache-2.0

//! Replies emitted by [`super::Account`].

/// Replies emitted by an individual bank account actor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccountReply {
  /// Confirms a deposit and reports the updated balance.
  Deposited {
    /// Deposited amount.
    amount: u64,
    /// Balance after the deposit.
    balance: u64,
  },
  /// Rejects a deposit when adding `requested` would overflow the balance.
  DepositExceedsLimit {
    /// Requested deposit amount.
    requested: u64,
    /// Balance at the time of the request, left unchanged.
    balance: u64,
  },
  /// Confirms a withdrawal and reports the updated balance.
  Withdrawn {
    /// Withdrawn amount.
    amount: u64,
    /// Balance after the withdrawal.
    balance: u64,
  },
  /// Rejects a withdrawal when `requested` exceeds `available`.
  InsufficientFunds {
    /// Requested withdrawal amount.
    requested: u64,
    /// Balance at the time of the request.
    available: u64,
  },
  /// Reports the current account balance.
  Balance {
    /// Current balance.
    balance: u64,
  },
  /// Confirms account closure with its final balance.
  Closed {
    /// Identifier of the closed account.
    account_id: String,
    /// Balance when the account closed.
    final_balance: u64,
  },
}
