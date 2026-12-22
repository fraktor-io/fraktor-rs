// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Integration tests for the typed per-session child interaction pattern example.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::typed_per_session_child::{
  home, prepare_to_leave_home, GetKeys, GetWallet, HomeCommand, Keys, ReadyToLeaveHome, Wallet,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
}

#[test]
fn home_handles_leave_home_requests_with_anonymous_per_session_children() {
  let mut kit = quiet_kit("PerSessionChildHome");
  let home_actor = kit.spawn_named(home(), "home");
  let requester = kit.create_test_probe::<ReadyToLeaveHome>();
  let timeout = Duration::from_secs(3);

  for who in ["Bobby", "Bobby", "Alice"] {
    home_actor.tell(HomeCommand::LeaveHome { who: who.to_owned(), reply_to: requester.actor_ref().clone() });
    requester.expect_message_within(timeout, ReadyToLeaveHome { who: who.to_owned(), keys: Keys, wallet: Wallet });
  }

  kit.shutdown_test_kit();
}

#[test]
fn prepare_to_leave_home_waits_for_both_replies_in_wallet_then_keys_order_and_stops() {
  let mut kit = quiet_kit("PerSessionChildWalletFirst");
  let key_cabinet = kit.create_test_probe::<GetKeys>();
  let drawer = kit.create_test_probe::<GetWallet>();
  let requester = kit.create_test_probe::<ReadyToLeaveHome>();
  let settings = kit.test_kit_settings();
  let timeout = Duration::from_secs(3);
  let no_message_window = settings.dilated(Duration::from_millis(50));

  let session = kit.spawn(prepare_to_leave_home(
    "Bobby".to_owned(),
    requester.actor_ref().clone(),
    key_cabinet.actor_ref().clone(),
    drawer.actor_ref().clone(),
  ));

  let get_keys = key_cabinet.receive_message_within(timeout);
  let get_wallet = drawer.receive_message_within(timeout);
  assert_eq!(get_keys.whose_keys, "Bobby");
  assert_eq!(get_wallet.whose_wallet, "Bobby");

  get_wallet.reply_to.tell(Wallet);
  requester.expect_no_message_within(no_message_window);

  get_keys.reply_to.tell(Keys);
  requester.expect_message_within(timeout, ReadyToLeaveHome { who: "Bobby".to_owned(), keys: Keys, wallet: Wallet });
  requester.expect_terminated(&session);

  kit.shutdown_test_kit();
}

#[test]
fn prepare_to_leave_home_waits_for_both_replies_in_keys_then_wallet_order_and_stops() {
  let mut kit = quiet_kit("PerSessionChildKeysFirst");
  let key_cabinet = kit.create_test_probe::<GetKeys>();
  let drawer = kit.create_test_probe::<GetWallet>();
  let requester = kit.create_test_probe::<ReadyToLeaveHome>();
  let settings = kit.test_kit_settings();
  let timeout = Duration::from_secs(3);
  let no_message_window = settings.dilated(Duration::from_millis(50));

  let session = kit.spawn(prepare_to_leave_home(
    "Alice".to_owned(),
    requester.actor_ref().clone(),
    key_cabinet.actor_ref().clone(),
    drawer.actor_ref().clone(),
  ));

  let get_keys = key_cabinet.receive_message_within(timeout);
  let get_wallet = drawer.receive_message_within(timeout);

  get_keys.reply_to.tell(Keys);
  requester.expect_no_message_within(no_message_window);

  get_wallet.reply_to.tell(Wallet);
  requester.expect_message_within(timeout, ReadyToLeaveHome { who: "Alice".to_owned(), keys: Keys, wallet: Wallet });
  requester.expect_terminated(&session);

  kit.shutdown_test_kit();
}
