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

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/adapter/GuardianStartupSpec.scala`.

use std::{
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed::{actor_system::ActorSystem, behavior::Behaviors};
use fraktor_testkit_typed::TestKitSettings;

// GuardianStartupSpec.scala L34-51: "get a message sent to it early"
#[test]
fn user_guardian_gets_message_sent_to_it_early() {
  let (tx, rx) = mpsc::channel();
  let guardian_behavior = Behaviors::receive_message::<String, _>(move |msg| {
    if msg == "msg" {
      tx.send(()).expect("channel receiver must be alive");
    }
    Behaviors::same()
  });

  let system = ActorSystem::new(guardian_behavior, "GuardianStartupSpec-get-all", Arc::new(ChannelBoundary::new()));
  system.tell(String::from("msg"));
  system.classic().downgrade().run_until_idle();

  let timeout = TestKitSettings::default().dilated(Duration::from_secs(3));
  assert!(rx.recv_timeout(timeout).is_ok(), "guardian must receive early message");
  system.terminate();
  system.classic().downgrade().run_until_idle();
}

// GuardianStartupSpec.scala L53-71:
// "not start before classic system initialization is complete"
#[test]
fn user_guardian_does_not_start_before_classic_system_initialization_is_complete() {
  let (tx, rx) = mpsc::channel();
  let guardian_behavior = Behaviors::setup::<String, _>(move |ctx| {
    ctx.system().assert_initialized();
    tx.send(()).expect("channel receiver must be alive");
    Behaviors::empty()
  });

  let system = ActorSystem::new(guardian_behavior, "GuardianStartupSpec-initialized", Arc::new(ChannelBoundary::new()));
  system.tell(String::from("msg"));
  system.classic().downgrade().run_until_idle();

  let timeout = TestKitSettings::default().dilated(Duration::from_secs(3));
  assert!(rx.recv_timeout(timeout).is_ok(), "guardian must observe initialized classic system");
  system.terminate();
  system.classic().downgrade().run_until_idle();
}

// GuardianStartupSpec.scala L73-89:
// "have its shutdown hook run on immediate shutdown (after start)"
#[test]
fn user_guardian_shutdown_hook_runs_on_immediate_shutdown_after_start() {
  let (tx, rx) = mpsc::channel();
  let guardian_behavior = Behaviors::setup::<String, _>(move |_| {
    let hook_tx = tx.clone();
    Behaviors::stopped_with_post_stop(move || {
      hook_tx.send(()).expect("channel receiver must be alive");
    })
  });

  let system = ActorSystem::new(guardian_behavior, "GuardianStartupSpec-stop-hook", Arc::new(ChannelBoundary::new()));
  system.classic().downgrade().run_until_idle();

  assert!(
    matches!(system.when_terminated().result(), Some(Ok(_))),
    "system must terminate when guardian stops immediately after setup"
  );
  let timeout = TestKitSettings::default().dilated(Duration::from_secs(3));
  assert!(rx.recv_timeout(timeout).is_ok(), "guardian post-stop hook must execute on immediate shutdown");
}
