// SPDX-License-Identifier: Apache-2.0

//! Replies emitted by the classic bank coordinator actor.

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

/// Replies sent by [`Bank`](super::Bank) to `ctx.sender()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BankReply {
  /// Confirms that a new account child actor was created.
  AccountOpened { account_id: String, account: ActorRef, balance: u64 },
  /// Rejects an account identifier that is not a valid actor path element.
  InvalidAccountId { account_id: String },
  /// Rejects an account identifier that already exists under the bank.
  DuplicateAccountId { account_id: String },
}
