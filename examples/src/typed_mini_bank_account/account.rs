// SPDX-License-Identifier: Apache-2.0

//! Account actor holding its balance in immutable behavior state.

use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};

use super::{AccountCommand, AccountReply};

/// Account actor whose balance moves to the next behavior on each change.
pub struct Account;

impl Account {
  /// Returns the behavior of account `account_id` holding `balance`.
  #[must_use]
  pub fn behavior(account_id: String, balance: u64) -> Behavior<AccountCommand> {
    Behaviors::receive_message(move |command| match command {
      | AccountCommand::Deposit { amount, reply_to } => {
        if let Some(next_balance) = balance.checked_add(amount) {
          reply_to.tell(AccountReply::Deposited { amount, balance: next_balance });
          Self::behavior(account_id.clone(), next_balance)
        } else {
          reply_to.tell(AccountReply::DepositExceedsLimit { requested: amount, balance });
          Behaviors::same()
        }
      },
      | AccountCommand::Withdraw { amount, reply_to } => {
        if let Some(next_balance) = balance.checked_sub(amount) {
          reply_to.tell(AccountReply::Withdrawn { amount, balance: next_balance });
          Self::behavior(account_id.clone(), next_balance)
        } else {
          reply_to.tell(AccountReply::InsufficientFunds { requested: amount, available: balance });
          Behaviors::same()
        }
      },
      | AccountCommand::GetBalance { reply_to } => {
        reply_to.tell(AccountReply::Balance { balance });
        Behaviors::same()
      },
      | AccountCommand::Close { reply_to } => {
        reply_to.tell(AccountReply::Closed { account_id: account_id.clone(), final_balance: balance });
        Behaviors::stopped()
      },
    })
  }
}
