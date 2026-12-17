// SPDX-License-Identifier: Apache-2.0

//! Replies emitted by the classic bank coordinator actor.

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

/// Replies sent by [`Bank`](super::Bank) to `ctx.sender()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BankReply {
  /// Confirms that a new ledger child actor was created.
  AccountOpened { ledger_id: String, ledger: ActorRef, balance: u64 },
  /// Rejects a ledger identifier that is not a valid actor path element.
  InvalidAccountId { ledger_id: String },
  /// Rejects a ledger identifier that already exists under the bank.
  DuplicateAccountId { ledger_id: String },
}
