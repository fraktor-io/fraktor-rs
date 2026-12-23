// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The default capacity of the restart stash (`pekko.actor.typed.restart-stash-capacity`,
//! `ActorSystem.scala:352-353`, read at `Supervision.scala:369-371`).
//! `SupervisionSpec.scala` sets it only through the strategy.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::{setup::ActorSystemSetup, supervision::ActorError};
use fraktor_actor_typed::{
  actor_system::RestartStashCapacity,
  behavior::{BackoffSupervisorStrategy, Behaviors, SupervisorStrategy},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestException};

const BACKOFF: Duration = Duration::from_millis(100);

/// Sends `sent` messages to an actor of a system with `setup` while it waits
/// for its restart, and returns those it handles afterwards.
fn handled(setup: ActorSystemSetup, strategy: BackoffSupervisorStrategy, sent: usize) -> Vec<usize> {
  let kit = ActorTestKit::with_setup("restart-stash-capacity", setup);
  let time = ManualTime::from_system(kit.system());
  let seen = kit.create_test_probe::<usize>();
  let seen_ref = seen.actor_ref().clone();
  let actor = kit.spawn(
    Behaviors::try_receive_message(move |message: usize| {
      if message == 0 {
        return Err(ActorError::from(TestException::new("fail")));
      }
      seen_ref.tell(message);
      Ok(Behaviors::same())
    })
    .on_failure::<TestException>(SupervisorStrategy::from(strategy)),
  );
  for message in 0..=sent {
    actor.tell(message);
  }
  time.time_passes(BACKOFF);
  // The last message arrives after the restart and marks the end.
  actor.tell(usize::MAX);
  let mut handled = Vec::new();
  loop {
    match seen.receive_message() {
      | usize::MAX => return handled,
      | message => handled.push(message),
    }
  }
}

fn backoff() -> BackoffSupervisorStrategy {
  SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0)
}

#[test]
fn the_setup_of_the_system_limits_the_restart_stash() {
  for capacity in 0..=3 {
    let setup = ManualTime::config().with_setup(RestartStashCapacity::new(capacity));
    assert_eq!(handled(setup, backoff(), 4), (1..=capacity).collect::<Vec<_>>());
  }
}

#[test]
fn the_capacity_of_the_strategy_overrides_that_of_the_setup() {
  let setup = ManualTime::config().with_setup(RestartStashCapacity::new(2));
  assert_eq!(handled(setup, backoff().with_stash_capacity(3), 4), [1, 2, 3]);
}

#[test]
fn a_restart_stash_holds_1000_messages_without_a_setup() {
  assert_eq!(handled(ManualTime::config(), backoff(), 1001), (1..=1000).collect::<Vec<_>>());
}

#[test]
fn the_settings_of_the_system_name_the_capacity_of_its_setup() {
  for capacity in [0, 7, 1000, usize::MAX] {
    let setup = ActorSystemSetup::empty().with_setup(RestartStashCapacity::new(capacity));
    let configured = ActorTestKit::with_setup("restart-stash-settings", setup);
    assert_eq!(configured.system().settings().restart_stash_capacity(), capacity);
  }
  let default = ActorTestKit::new("restart-stash-settings-default");
  assert_eq!(default.system().settings().restart_stash_capacity(), 1000);
}
