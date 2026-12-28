// SPDX-License-Identifier: Apache-2.0

//! Commands accepted by [`super::Bank`].

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::BankReply;

/// Commands accepted by the bank coordinator actor.
#[derive(Debug)]
pub enum BankCommand {
  /// Opens a new in-memory account child actor with an initial balance.
  OpenAccount {
    /// Account identifier, also used as the child actor name.
    account_id: String,
    /// Balance the account starts with.
    initial_balance: u64,
    /// Receiver of [`BankReply::AccountOpened`] or of the rejection replies.
    reply_to: ActorRef<BankReply>,
  },
}
