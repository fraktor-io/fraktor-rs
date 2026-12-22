// SPDX-License-Identifier: Apache-2.0

//! Typed in-memory bank account mini-application without persistence.
//!
//! Teaches:
//! - Spawning per-account child actors from a bank coordinator actor
//! - Modeling immutable account state updates via functional `Behavior` transitions
//! - Handling account opening, deposits, withdrawals, insufficient-funds rejection, balance inquiry, and closure
//! - Verifying stateful behaviors with `BehaviorTestKit` and `ActorTestKit` / `TestProbe`
//!
//! The actors live in `fraktor_examples::typed_mini_bank_account`, so this example and its tests run the same code.
//!
//! Origin:
//! No Pekko counterpart (fraktor extension) - no direct non-persistent actor-only counterpart exists in Pekko v2.0.0.
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_mini_bank_account`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
};
use fraktor_examples::{
  run_example,
  typed_mini_bank_account::{AccountCommand, AccountReply, Bank, BankCommand, BankReply},
};

fn record_line(log: &Arc<Mutex<Vec<String>>>, line: String) {
  if let Ok(mut lines) = log.lock() {
    lines.push(line);
  }
}

fn account_driver(account: ActorRef<AccountCommand>, log: Arc<Mutex<Vec<String>>>) -> Behavior<AccountReply> {
  Behaviors::setup(move |ctx| {
    let self_ref = ctx.self_ref();
    account.tell(AccountCommand::Deposit { amount: 50, reply_to: self_ref.clone() });
    account.tell(AccountCommand::Withdraw { amount: 40, reply_to: self_ref.clone() });
    account.tell(AccountCommand::Withdraw { amount: 200, reply_to: self_ref.clone() });
    account.tell(AccountCommand::GetBalance { reply_to: self_ref.clone() });
    account.tell(AccountCommand::Close { reply_to: self_ref });

    let log_for_handler = Arc::clone(&log);
    Behaviors::receive_message(move |reply| match reply {
      | AccountReply::Deposited { amount, balance } => {
        record_line(&log_for_handler, format!("deposited {amount} balance={balance}"));
        Behaviors::same()
      },
      | AccountReply::DepositExceedsLimit { requested, balance } => {
        record_line(&log_for_handler, format!("rejected deposit {requested} balance={balance}"));
        Behaviors::same()
      },
      | AccountReply::Withdrawn { amount, balance } => {
        record_line(&log_for_handler, format!("withdrawn {amount} balance={balance}"));
        Behaviors::same()
      },
      | AccountReply::InsufficientFunds { requested, available } => {
        record_line(&log_for_handler, format!("rejected withdraw {requested} available={available}"));
        Behaviors::same()
      },
      | AccountReply::Balance { balance } => {
        record_line(&log_for_handler, format!("balance={balance}"));
        Behaviors::same()
      },
      | AccountReply::Closed { account_id, final_balance } => {
        record_line(&log_for_handler, format!("closed {account_id} final_balance={final_balance}"));
        Behaviors::stopped()
      },
    })
  })
}

fn main_behavior(log: Arc<Mutex<Vec<String>>>) -> Behavior<BankReply> {
  Behaviors::setup(move |ctx| {
    let bank = ctx.spawn(Bank::behavior(), "bank");
    bank.tell(BankCommand::OpenAccount {
      account_id: String::from("acct-001"),
      initial_balance: 100,
      reply_to: ctx.self_ref(),
    });

    let log_for_handler = Arc::clone(&log);
    Behaviors::receive_with_signal(
      move |ctx, reply| match reply {
        | BankReply::AccountOpened { account_id, account, balance } => {
          record_line(&log_for_handler, format!("opened {account_id} balance={balance}"));
          let driver = ctx.spawn(account_driver(account, Arc::clone(&log_for_handler)), "driver");
          ctx.watch(&driver);
          Behaviors::same()
        },
        | BankReply::InvalidAccountId { account_id } | BankReply::DuplicateAccountId { account_id } => {
          record_line(&log_for_handler, format!("rejected open {account_id}"));
          Behaviors::stopped()
        },
      },
      |_, signal| match signal {
        | Signal::Terminated(_) => Behaviors::stopped(),
        | _ => Behaviors::unhandled(),
      },
    )
  })
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let system = ActorSystem::with_setup(
    main_behavior(Arc::clone(&log)),
    "BankAccountDemo",
    Arc::new(ChannelBoundary::new()),
    setup,
  );
  system.classic().downgrade().run_until_idle();
  system
    .when_terminated()
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("bank account system termination failed: {err:?}")))?;

  let lines = log.lock().map_err(|_| io::Error::other("bank account log lock poisoned"))?;
  for line in lines.iter() {
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
