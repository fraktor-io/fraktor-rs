// SPDX-License-Identifier: Apache-2.0

//! Replies emitted by the classic bank coordinator actor.

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

/// Replies sent by [`Bank`](super::Bank) to `ctx.sender()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BankReply {
  /// Confirms that a new ledger child actor was created.
  AccountOpened {
    /// Identifier of the opened account.
    ledger_id: String,
    /// Reference to the account actor.
    ledger: ActorRef,
    /// Initial balance of the account.
    balance: u64,
  },
  /// Rejects a ledger identifier that is not a valid actor path element.
  InvalidAccountId {
    /// Rejected account identifier.
    ledger_id: String,
  },
  /// Rejects a ledger identifier that already exists under the bank.
  DuplicateAccountId {
    /// Rejected account identifier.
    ledger_id: String,
  },
}
