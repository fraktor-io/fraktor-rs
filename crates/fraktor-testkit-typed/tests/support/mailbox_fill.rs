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

//! Observes the mailbox an actor was given by filling it.
//!
//! Pekko's mailbox selector specs ask the actor's cell for the class of its
//! message queue and read the private capacity of a bounded one. The port has
//! no queue classes to name, so it observes what the mailbox does instead: an
//! actor blocks on its first message while the test sends more, and a bounded
//! mailbox hands what it cannot hold to dead letters at once, while an
//! unbounded one holds everything.

use std::{
  sync::{mpsc, Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  DispatchSettings, MailboxDefinition, MailboxKind, PushTimeout,
};
use fraktor_actor_typed::{behavior::Behaviors, props::Props};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use crate::support::thread_name;

/// Spawns an actor with `props`, blocks it on a first message, sends it `sent`
/// more, releases it, and checks that it handles `held` of them and that the
/// rest go to dead letters. Returns the name of the thread the actor ran on.
pub(crate) fn assert_mailbox_holds(kit: &ActorTestKit, props: impl Into<Props>, sent: usize, held: usize) -> String {
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(10));
  let dead_letters = kit.create_dead_letter_probe();
  let blocked = kit.create_test_probe::<String>();
  let handled = kit.create_test_probe::<usize>();
  let (release, gate) = mpsc::channel::<()>();
  let gate = Arc::new(Mutex::new(gate));
  let (blocked_ref, handled_ref) = (blocked.actor_ref().clone(), handled.actor_ref().clone());
  let actor = kit.spawn_with_props(
    Behaviors::receive_message(move |number: usize| {
      if number == 0 {
        blocked_ref.tell(thread_name());
        gate.lock().expect("lock gate").recv_timeout(timeout).expect("the test releases the actor");
      } else {
        handled_ref.tell(number);
      }
      Behaviors::same()
    }),
    props,
  );
  actor.tell(0);
  let thread = blocked.receive_message();
  for number in 1..=sent {
    actor.tell(number);
  }
  dead_letters.receive_messages(sent - held);
  release.send(()).expect("the actor waits for the release");
  assert_eq!(handled.receive_messages(held), (1..=held).collect::<Vec<_>>(), "the mailbox keeps the first messages");
  handled.expect_no_message();
  dead_letters.expect_no_message();
  thread
}

/// Defines the mailbox `name` as Pekko's `NonBlockingBoundedMailbox` of
/// `capacity`: a full mailbox hands a message to dead letters at once.
///
/// The port has no lock-free `NonBlockingBoundedMailbox` yet (#60), so the
/// mailbox is a bounded one that never waits to push, which drops the same
/// messages.
pub(crate) fn define_non_blocking_bounded_mailbox(settings: &mut DispatchSettings, name: &str, capacity: usize) {
  settings
    .define_mailbox(name, MailboxDefinition::bounded(capacity, 0).with_push_timeout(PushTimeout::ZERO))
    .set_mailbox_kind(name, MailboxKind::Bounded);
}

/// Defines the mailbox `name` as Pekko's `SingleConsumerOnlyUnboundedMailbox`.
///
/// The port has no single-consumer queue yet (#60, #139), so the mailbox is
/// the unbounded one, which holds the same messages.
pub(crate) fn define_single_consumer_only_unbounded_mailbox(settings: &mut DispatchSettings, name: &str) {
  settings.set_mailbox_kind(name, MailboxKind::Unbounded);
}
