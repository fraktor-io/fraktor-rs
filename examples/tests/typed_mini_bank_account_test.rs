// SPDX-License-Identifier: Apache-2.0

//! `BehaviorTestKit` and `ActorTestKit` / `TestProbe` tests for the typed bank account mini-app.
//!
//! Run:
//! `cargo test -p fraktor-examples --test integration typed_mini_bank_account_test`

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::typed_mini_bank_account::{Account, AccountCommand, AccountReply, Bank, BankCommand, BankReply};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, TestInbox},
};

#[test]
fn account_behavior_updates_balance_rejects_overdraft_and_closes() {
  let mut kit = BehaviorTestKit::new(Account::behavior(String::from("acct-test"), 100));
  let inbox = TestInbox::<AccountReply>::new();

  kit.run(AccountCommand::Deposit { amount: 50, reply_to: inbox.actor_ref().clone() });
  kit.run(AccountCommand::Withdraw { amount: 40, reply_to: inbox.actor_ref().clone() });
  kit.run(AccountCommand::Withdraw { amount: 200, reply_to: inbox.actor_ref().clone() });
  kit.run(AccountCommand::GetBalance { reply_to: inbox.actor_ref().clone() });
  assert!(kit.is_alive());

  kit.run(AccountCommand::Close { reply_to: inbox.actor_ref().clone() });
  assert!(!kit.is_alive());

  assert_eq!(
    inbox.receive_all(),
    vec![
      AccountReply::Deposited { amount: 50, balance: 150 },
      AccountReply::Withdrawn { amount: 40, balance: 110 },
      AccountReply::InsufficientFunds { requested: 200, available: 110 },
      AccountReply::Balance { balance: 110 },
      AccountReply::Closed { account_id: String::from("acct-test"), final_balance: 110 },
    ]
  );
}

fn expect_account_opened(reply: &BankReply, expected_id: &str, expected_balance: u64) -> ActorRef<AccountCommand> {
  match reply {
    | BankReply::AccountOpened { account_id, account, balance } => {
      assert_eq!(account_id, expected_id);
      assert_eq!(*balance, expected_balance);
      account.clone()
    },
    | other => panic!("expected AccountOpened for {expected_id}, got {other:?}"),
  }
}

#[test]
fn account_behavior_rejects_deposit_that_overflows_balance() {
  let mut kit = BehaviorTestKit::new(Account::behavior(String::from("acct-max"), u64::MAX));
  let inbox = TestInbox::<AccountReply>::new();

  kit.run(AccountCommand::Deposit { amount: 1, reply_to: inbox.actor_ref().clone() });
  kit.run(AccountCommand::GetBalance { reply_to: inbox.actor_ref().clone() });
  kit.run(AccountCommand::Withdraw { amount: 1, reply_to: inbox.actor_ref().clone() });
  kit.run(AccountCommand::Deposit { amount: 1, reply_to: inbox.actor_ref().clone() });
  assert!(kit.is_alive());

  assert_eq!(
    inbox.receive_all(),
    vec![
      AccountReply::DepositExceedsLimit { requested: 1, balance: u64::MAX },
      AccountReply::Balance { balance: u64::MAX },
      AccountReply::Withdrawn { amount: 1, balance: u64::MAX - 1 },
      AccountReply::Deposited { amount: 1, balance: u64::MAX },
    ]
  );
}

#[test]
fn bank_rejects_duplicate_and_invalid_account_ids_and_keeps_running() {
  let kit = ActorTestKit::new("BankAccountRejectionTest");
  let bank = kit.spawn(Bank::behavior());
  let bank_probe = kit.create_test_probe::<BankReply>();
  let account_probe = kit.create_test_probe::<AccountReply>();
  let open = |account_id: &str, initial_balance: u64| BankCommand::OpenAccount {
    account_id: String::from(account_id),
    initial_balance,
    reply_to: bank_probe.actor_ref().clone(),
  };

  bank.tell(open("acct-002", 75));
  let account = expect_account_opened(&bank_probe.receive_message(), "acct-002", 75);

  bank.tell(open("acct-002", 10));
  bank_probe.expect_message(BankReply::DuplicateAccountId { account_id: String::from("acct-002") });

  bank.tell(open("", 10));
  bank_probe.expect_message(BankReply::InvalidAccountId { account_id: String::new() });

  bank.tell(open("acct 003", 10));
  bank_probe.expect_message(BankReply::InvalidAccountId { account_id: String::from("acct 003") });

  bank.tell(open("acct-003", 10));
  expect_account_opened(&bank_probe.receive_message(), "acct-003", 10);

  account.tell(AccountCommand::GetBalance { reply_to: account_probe.actor_ref().clone() });
  account_probe.expect_message(AccountReply::Balance { balance: 75 });
}

#[test]
fn bank_opens_account_and_terminates_it_on_close() {
  let kit = ActorTestKit::new("BankAccountMiniAppTest");
  let bank = kit.spawn(Bank::behavior());
  let bank_probe = kit.create_test_probe::<BankReply>();
  let account_probe = kit.create_test_probe::<AccountReply>();

  bank.tell(BankCommand::OpenAccount {
    account_id: String::from("acct-002"),
    initial_balance: 75,
    reply_to: bank_probe.actor_ref().clone(),
  });

  let account = expect_account_opened(&bank_probe.receive_message(), "acct-002", 75);

  account.tell(AccountCommand::Withdraw { amount: 100, reply_to: account_probe.actor_ref().clone() });
  account_probe.expect_message(AccountReply::InsufficientFunds { requested: 100, available: 75 });

  account.tell(AccountCommand::Deposit { amount: 25, reply_to: account_probe.actor_ref().clone() });
  account_probe.expect_message(AccountReply::Deposited { amount: 25, balance: 100 });

  account.tell(AccountCommand::Close { reply_to: account_probe.actor_ref().clone() });
  account_probe.expect_message(AccountReply::Closed { account_id: String::from("acct-002"), final_balance: 100 });
  account_probe.expect_terminated(&account);
}
