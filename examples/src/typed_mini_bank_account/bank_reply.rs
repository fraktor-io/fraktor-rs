// SPDX-License-Identifier: Apache-2.0

//! Replies emitted by [`super::Bank`].

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::AccountCommand;

/// Replies emitted by the bank coordinator actor.
#[derive(Clone, Debug, PartialEq)]
pub enum BankReply {
  /// Confirms that an account actor was spawned.
  AccountOpened {
    /// Identifier of the opened account.
    account_id: String,
    /// Account child actor.
    account: ActorRef<AccountCommand>,
    /// Balance the account starts with.
    balance: u64,
  },
  /// Rejects opening an account whose identifier is not a legal actor name.
  InvalidAccountId {
    /// Rejected identifier.
    account_id: String,
  },
  /// Rejects opening an account whose identifier is already in use.
  DuplicateAccountId {
    /// Rejected identifier.
    account_id: String,
  },
}
