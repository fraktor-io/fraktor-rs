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

//! What is left of the dead letter listener once its system has ended.

use crate::kernel::{
  actor::{
    actor_system::ActorSystem,
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    setup::ActorSystemSetup,
  },
  executor::Executor,
  sync::Arc,
  tests::ChannelBoundary,
};

/// Ends a system with `end`, and checks that neither its tables nor its event stream keep the
/// listener. The handle of the system lives on, so only the end of the listener can release it.
fn ends_without_its_listener(log_during_shutdown: bool, end: impl FnOnce(&ActorSystem)) {
  let settings =
    DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None).with_log_during_shutdown(log_during_shutdown);
  let setup = ActorSystemSetup::empty().and(settings);
  let mut system = ActorSystem::with_setup("ListenerRelease", Arc::new(ChannelBoundary::new()), setup);
  system.run_until_idle();
  let kept = || {
    Executor::lend(system.executor_for_test(), |executor| {
      executor
        .self_shared()
        .upgrade()
        .and_then(|tables| tables.inner.with(|s| s.dead_letter_listener.clone())?.upgrade())
    })
  };
  let mailbox = kept().expect("the system starts its listener").mailbox_weak();

  end(&system);
  system.downgrade().run_until_idle();

  assert!(system.when_terminated().is_completed(), "the system ends");
  assert!(kept().is_none(), "the tables let the listener go");
  assert!(mailbox.upgrade().is_none(), "nothing else holds the listener");
}

#[test]
fn a_terminated_system_releases_its_dead_letter_listener_with_either_setting() {
  for log_during_shutdown in [false, true] {
    ends_without_its_listener(log_during_shutdown, |system| drop(system.terminate()));
  }
}

#[test]
fn an_aborted_system_releases_its_dead_letter_listener_with_either_setting() {
  for log_during_shutdown in [false, true] {
    ends_without_its_listener(log_during_shutdown, |system| system.downgrade().abort());
  }
}
