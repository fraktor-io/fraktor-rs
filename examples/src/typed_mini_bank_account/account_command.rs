// SPDX-License-Identifier: Apache-2.0

//! Commands accepted by [`super::Account`].

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::AccountReply;

/// Commands accepted by an individual bank account actor.
#[derive(Debug)]
pub enum AccountCommand {
  /// Adds `amount` to the account balance.
  Deposit {
    /// Amount to add.
    amount: u64,
    /// Receiver of the reply.
    reply_to: ActorRef<AccountReply>,
  },
  /// Subtracts `amount` when sufficient funds exist.
  Withdraw {
    /// Amount to subtract.
    amount: u64,
    /// Receiver of the reply.
    reply_to: ActorRef<AccountReply>,
  },
  /// Queries the current balance.
  GetBalance {
    /// Receiver of the reply.
    reply_to: ActorRef<AccountReply>,
  },
  /// Closes the account and stops the actor.
  Close {
    /// Receiver of the reply.
    reply_to: ActorRef<AccountReply>,
  },
}
