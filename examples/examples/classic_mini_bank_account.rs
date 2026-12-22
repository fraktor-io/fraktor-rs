// SPDX-License-Identifier: Apache-2.0

//! Classic in-memory bank account mini-application without persistence.
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_mini_bank_account`

use std::{
  io::{self, Write},
  sync::Arc,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  classic_mini_bank_account::{AccountCommand, AccountReply, Bank, BankCommand, BankReply},
  run_example,
};

const TIMEOUT: Duration = Duration::from_secs(5);

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("ClassicBankAccountDemo", Arc::new(ChannelBoundary::new()), setup);
  let bank = system.actor_of_named(Bank::props(), "bank").map_err(|e| io::Error::other(format!("{e:?}")))?;
  system.run_until_idle();

  let open_ask = bank.ask(BankCommand::OpenAccount { ledger_id: "acct-001".into(), initial_balance: 100 });
  system.run_until_idle();
  let open_msg = open_ask.try_await_result(TIMEOUT).map_err(|e| io::Error::other(format!("{e}")))?;
  let ledger = match open_msg.downcast_ref::<BankReply>() {
    | Some(BankReply::AccountOpened { ledger_id, ledger, balance }) => {
      writeln!(out, "opened {ledger_id} balance={balance}")?;
      ledger.clone()
    },
    | other => return Err(io::Error::other(format!("unexpected bank reply: {other:?}"))),
  };

  for command in [
    AccountCommand::Deposit { amount: 50 },
    AccountCommand::Withdraw { amount: 40 },
    AccountCommand::Withdraw { amount: 200 },
    AccountCommand::GetBalance,
    AccountCommand::Close,
  ] {
    let ask = ledger.ask(command);
    system.run_until_idle();
    let msg = ask.try_await_result(TIMEOUT).map_err(|e| io::Error::other(format!("{e}")))?;
    match msg.downcast_ref::<AccountReply>() {
      | Some(AccountReply::Deposited { amount, balance }) => writeln!(out, "deposited {amount} balance={balance}")?,
      | Some(AccountReply::DepositExceedsLimit { requested, balance }) => {
        writeln!(out, "rejected deposit {requested} balance={balance}")?;
      },
      | Some(AccountReply::Withdrawn { amount, balance }) => writeln!(out, "withdrawn {amount} balance={balance}")?,
      | Some(AccountReply::InsufficientFunds { requested, available }) => {
        writeln!(out, "rejected withdraw {requested} available={available}")?;
      },
      | Some(AccountReply::Balance { balance }) => writeln!(out, "balance={balance}")?,
      | Some(AccountReply::Closed { ledger_id, final_balance }) => {
        writeln!(out, "closed {ledger_id} final_balance={final_balance}")?;
      },
      | None => return Err(io::Error::other("unexpected reply from account")),
    }
  }

  let terminated = system.terminate();
  system.run_until_idle();
  terminated.await_result(TIMEOUT).map_err(|e| io::Error::other(format!("{e:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
