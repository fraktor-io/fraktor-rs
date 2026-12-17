// SPDX-License-Identifier: Apache-2.0

//! Classic bank coordinator and per-ledger child actor factories.

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};

use super::{AccountCommand, AccountReply, BankCommand, BankReply};

/// Factory for the classic bank coordinator and its per-ledger child actors.
pub struct Bank;

impl Bank {
  /// Returns [`Props`] for the bank coordinator actor.
  #[must_use]
  pub fn props() -> Props {
    Props::new(BankActor::default)
  }

  /// Returns [`Props`] for a standalone ledger actor holding `initial_balance`.
  #[must_use]
  pub fn ledger_props(ledger_id: String, initial_balance: u64) -> Props {
    Props::new(move || LedgerActor { ledger_id: ledger_id.clone(), balance: initial_balance })
  }
}

#[derive(Default)]
struct BankActor;

impl Actor for BankActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(BankCommand::OpenAccount { ledger_id, initial_balance }) = message.downcast_ref::<BankCommand>() else {
      return Ok(());
    };
    let reply = if !ActorPath::is_valid_path_element(ledger_id) {
      BankReply::InvalidAccountId { ledger_id: ledger_id.clone() }
    } else if ctx.child(ledger_id).is_some() {
      BankReply::DuplicateAccountId { ledger_id: ledger_id.clone() }
    } else {
      match ctx.actor_of(Bank::ledger_props(ledger_id.clone(), *initial_balance), ledger_id) {
        | Ok(ledger) => BankReply::AccountOpened { ledger_id: ledger_id.clone(), ledger, balance: *initial_balance },
        | Err(_) => BankReply::InvalidAccountId { ledger_id: ledger_id.clone() },
      }
    };
    ctx.sender().tell(reply, ctx.self_ref());
    Ok(())
  }
}

struct LedgerActor {
  ledger_id: String,
  balance: u64,
}

impl Actor for LedgerActor {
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
        (AccountReply::Closed { ledger_id: self.ledger_id.clone(), final_balance: self.balance }, true)
      },
    };
    ctx.sender().tell(reply, ctx.self_ref());
    if stop {
      ctx.stop(&ctx.self_ref());
    }
    Ok(())
  }
}
