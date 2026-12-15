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

//! Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
//! actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/MailboxSelectorSpec.scala.
//!
//! The original asks the actor's cell for its message queue and checks the
//! queue's class. The port observes what the mailbox does instead, with
//! [`assert_mailbox_holds`](crate::support::assert_mailbox_holds). The actors
//! run on threads of their own, as the original's do, so that an actor can
//! block on a message while the test fills its mailbox.

use std::{
  sync::{mpsc, Mutex},
  time::Duration,
};

use crate::support::{assert_mailbox_holds, define_non_blocking_bounded_mailbox, dispatchers, setup};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_typed::{
  behavior::Behaviors,
  props::{MailboxSelector, Props},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

const SPECIFIC_MAILBOX: &str = "specific-mailbox";

/// The test kit whose config defines `specific-mailbox`, a
/// `NonBlockingBoundedMailbox` of capacity 4.
fn spec_test_kit() -> ActorTestKit {
  let mut settings = DispatchSettings::new();
  define_non_blocking_bounded_mailbox(&mut settings, SPECIFIC_MAILBOX, 4);
  ActorTestKit::with_setup("MailboxSelectorSpec", setup(dispatchers()).with_setup(settings))
}

// "The Mailbox selectors" must "default to unbounded"
// (MailboxSelectorSpec.scala:62-66).
//
// The original checks for `UnboundedMessageQueueSemantics`. The port checks
// that the default mailbox holds 2000 messages, twice the capacity Pekko's
// `reference.conf` gives a bounded mailbox that sets none.
#[test]
fn the_mailbox_selectors_must_default_to_unbounded() {
  let mut kit = spec_test_kit();
  assert_mailbox_holds(&kit, Props::empty(), 2000, 2000);
  kit.shutdown_test_kit();
}

// "The Mailbox selectors" must "select a bounded mailbox"
// (MailboxSelectorSpec.scala:68-73).
//
// The original checks for `BoundedMessageQueueSemantics`. The port checks
// that a `bounded(3)` mailbox holds 3 messages and drops the other 2.
#[test]
fn the_mailbox_selectors_must_select_a_bounded_mailbox() {
  let mut kit = spec_test_kit();
  assert_mailbox_holds(&kit, MailboxSelector::bounded(3), 5, 3);
  kit.shutdown_test_kit();
}

// "The Mailbox selectors" must "set capacity on a bounded mailbox"
// (MailboxSelectorSpec.scala:75-95).
#[test]
fn the_mailbox_selectors_must_set_capacity_on_a_bounded_mailbox() {
  let mut kit = spec_test_kit();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(10));
  let (latch, counted_down) = mpsc::sync_channel::<()>(1);
  let counted_down = Mutex::new(counted_down);
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();
  let actor = kit.spawn_with_props(
    Behaviors::receive_message(move |message: &'static str| {
      if message == "one" {
        // block here so we can fill mailbox up
        probe_ref.tell("blocking-on-one".to_owned());
        let _counted = counted_down.lock().expect("lock latch").recv_timeout(timeout);
      }
      Behaviors::same()
    }),
    MailboxSelector::bounded(2),
  );
  actor.tell("one"); // actor will block here
  probe.expect_message("blocking-on-one".to_owned());
  actor.tell("two");
  LoggingTestKit::dead_letters().expect(kit.system(), || {
    actor.tell("three");
    actor.tell("four"); // mailbox full, will be dropped
  });
  latch.send(()).expect("the actor awaits the latch");
  kit.shutdown_test_kit();
}

// "The Mailbox selectors" must "select an arbitrary mailbox from config"
// (MailboxSelectorSpec.scala:97-102).
//
// The original checks for `BoundedMessageQueueSemantics` of capacity 4. The
// port checks that the mailbox holds 4 messages and drops the other 2.
#[test]
fn the_mailbox_selectors_must_select_an_arbitrary_mailbox_from_config() {
  let mut kit = spec_test_kit();
  assert_mailbox_holds(&kit, MailboxSelector::from_config(SPECIFIC_MAILBOX), 6, 4);
  kit.shutdown_test_kit();
}
