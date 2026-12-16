// SPDX-License-Identifier: Apache-2.0

//! `FraktorSpec` and `TestProbe` integration tests for `classic_mini_bank_account`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_examples::classic_mini_bank_account::{AccountCommand, AccountReply, Bank, BankCommand, BankReply};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe, test_kit_extension::TestTimeFactor};

fn expect_opened(reply: BankReply, expected_id: &str, expected_balance: u64) -> ActorRef {
  match reply {
    | BankReply::AccountOpened { account_id, account, balance } => {
      assert_eq!((account_id.as_str(), balance), (expected_id, expected_balance));
      account
    },
    | other => panic!("expected AccountOpened for {expected_id}, got {other:?}"),
  }
}

#[test]
fn account_updates_balance_rejects_overdraft_and_overflow_and_closes() {
  let mut spec = FraktorSpec::new("ClassicBankAccountFlowTest");
  let settings = spec.test_kit_settings();
  let bank = spec.system_mut().actor_of(Bank::props());
  let mut bank_probe = TestProbe::with_settings(spec.system_mut(), settings);
  let mut probe = TestProbe::with_settings(spec.system_mut(), settings);

  bank_probe.send(&bank, BankCommand::OpenAccount { account_id: "acct-002".into(), initial_balance: 75 });
  let account = expect_opened(bank_probe.expect_msg_type::<BankReply>(), "acct-002", 75);
  probe.watch(&account);

  probe.send(&account, AccountCommand::Withdraw { amount: 100 });
  assert_eq!(
    probe.expect_msg_type::<AccountReply>(),
    AccountReply::InsufficientFunds { requested: 100, available: 75 }
  );
  probe.send(&account, AccountCommand::Deposit { amount: 25 });
  assert_eq!(probe.expect_msg_type::<AccountReply>(), AccountReply::Deposited { amount: 25, balance: 100 });
  probe.send(&account, AccountCommand::GetBalance);
  assert_eq!(probe.expect_msg_type::<AccountReply>(), AccountReply::Balance { balance: 100 });
  probe.send(&account, AccountCommand::Close);
  assert_eq!(
    probe.expect_msg_type::<AccountReply>(),
    AccountReply::Closed { account_id: "acct-002".into(), final_balance: 100 }
  );
  assert_eq!(probe.expect_msg_terminated_within(Duration::from_secs(3)).target(), &account);

  let max_account = spec.system_mut().actor_of(Bank::account_props("acct-max".into(), u64::MAX));
  probe.send(&max_account, AccountCommand::Deposit { amount: 1 });
  assert_eq!(
    probe.expect_msg_type::<AccountReply>(),
    AccountReply::DepositExceedsLimit { requested: 1, balance: u64::MAX }
  );
  probe.send(&max_account, AccountCommand::Withdraw { amount: 1 });
  assert_eq!(probe.expect_msg_type::<AccountReply>(), AccountReply::Withdrawn { amount: 1, balance: u64::MAX - 1 });
}

#[test]
fn bank_rejects_duplicate_and_invalid_account_ids_and_ignores_unknown_messages() {
  let mut spec = FraktorSpec::new("ClassicBankAccountRejectionTest");
  let settings = spec.test_kit_settings();
  let bank = spec.system_mut().actor_of(Bank::props());
  let mut bank_probe = TestProbe::with_settings(spec.system_mut(), settings);
  let mut account_probe = TestProbe::with_settings(spec.system_mut(), settings);

  bank_probe.send(&bank, BankCommand::OpenAccount { account_id: "acct-002".into(), initial_balance: 75 });
  let account = expect_opened(bank_probe.expect_msg_type::<BankReply>(), "acct-002", 75);

  bank_probe.send(&bank, BankCommand::OpenAccount { account_id: "acct-002".into(), initial_balance: 10 });
  assert_eq!(
    bank_probe.expect_msg_type::<BankReply>(),
    BankReply::DuplicateAccountId { account_id: "acct-002".into() }
  );
  bank_probe.send(&bank, BankCommand::OpenAccount { account_id: String::new(), initial_balance: 10 });
  assert_eq!(bank_probe.expect_msg_type::<BankReply>(), BankReply::InvalidAccountId { account_id: String::new() });
  bank_probe.send(&bank, BankCommand::OpenAccount { account_id: "acct 003".into(), initial_balance: 10 });
  assert_eq!(bank_probe.expect_msg_type::<BankReply>(), BankReply::InvalidAccountId { account_id: "acct 003".into() });

  bank_probe.send(&bank, "unknown-command");
  bank_probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));

  bank_probe.send(&bank, BankCommand::OpenAccount { account_id: "acct-003".into(), initial_balance: 10 });
  let _acct3 = expect_opened(bank_probe.expect_msg_type::<BankReply>(), "acct-003", 10);
  account_probe.send(&account, AccountCommand::GetBalance);
  assert_eq!(account_probe.expect_msg_type::<AccountReply>(), AccountReply::Balance { balance: 75 });
}
