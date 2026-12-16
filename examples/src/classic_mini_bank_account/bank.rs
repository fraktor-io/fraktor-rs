// SPDX-License-Identifier: Apache-2.0

//! Classic bank coordinator and per-account child actor factories.

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};

use super::{AccountCommand, AccountReply, BankCommand, BankReply};

/// Factory for the classic bank coordinator and its per-account child actors.
pub struct Bank;

impl Bank {
  /// Returns [`Props`] for the bank coordinator actor.
  #[must_use]
  pub fn props() -> Props {
    Props::new(BankActor::default)
  }

  /// Returns [`Props`] for a standalone account actor holding `initial_balance`.
  #[must_use]
  pub fn account_props(account_id: String, initial_balance: u64) -> Props {
    Props::new(move || AccountActor { account_id: account_id.clone(), balance: initial_balance })
  }
}

#[derive(Default)]
struct BankActor;

impl Actor for BankActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(BankCommand::OpenAccount { account_id, initial_balance }) = message.downcast_ref::<BankCommand>() else {
      return Ok(());
    };
    let reply = if !ActorPath::is_valid_path_element(account_id) {
      BankReply::InvalidAccountId { account_id: account_id.clone() }
    } else if ctx.child(account_id).is_some() {
      BankReply::DuplicateAccountId { account_id: account_id.clone() }
    } else {
      match ctx.actor_of(Bank::account_props(account_id.clone(), *initial_balance), account_id) {
        | Ok(account) => {
          BankReply::AccountOpened { account_id: account_id.clone(), account, balance: *initial_balance }
        },
        | Err(_) => BankReply::InvalidAccountId { account_id: account_id.clone() },
      }
    };
    ctx.sender().tell(reply, ctx.self_ref());
    Ok(())
  }
}

struct AccountActor {
  account_id: String,
  balance: u64,
}

impl Actor for AccountActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(command) = message.downcast_ref::<AccountCommand>() else {
      return Ok(());
    };
    let (reply, stop) = match command {
      | AccountCommand::Deposit { amount } => match self.balance.checked_add(*amount) {
        | Some(next) => {
          self.balance = next;
          (AccountReply::Deposited { amount: *amount, balance: self.balance }, false)
        },
        | None => (AccountReply::DepositExceedsLimit { requested: *amount, balance: self.balance }, false),
      },
      | AccountCommand::Withdraw { amount } => match self.balance.checked_sub(*amount) {
        | Some(next) => {
          self.balance = next;
          (AccountReply::Withdrawn { amount: *amount, balance: self.balance }, false)
        },
        | None => (AccountReply::InsufficientFunds { requested: *amount, available: self.balance }, false),
      },
      | AccountCommand::GetBalance => (AccountReply::Balance { balance: self.balance }, false),
      | AccountCommand::Close => {
        (AccountReply::Closed { account_id: self.account_id.clone(), final_balance: self.balance }, true)
      },
    };
    ctx.sender().tell(reply, ctx.self_ref());
    if stop {
      ctx.stop(&ctx.self_ref());
    }
    Ok(())
  }
}
