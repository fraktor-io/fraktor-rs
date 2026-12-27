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

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::message::Message;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::{Routee, RoutingLogic, SmallestMailboxRoutingLogic};
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

use crate::kernel::actor::supervision::ActorError;
struct NoOpActor;

impl Actor for NoOpActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn suspended_routee_is_deprioritized_below_non_suspended_routees_with_queued_messages() {
  let mut system = ActorSystem::new("SmallestMailboxSuspended", Arc::new(ChannelBoundary::new()));
  let suspended = system.actor_of(Props::new(|| NoOpActor));
  let queued = system.actor_of(Props::new(|| NoOpActor));
  system.run_until_idle();

  // Suspend the first actor's mailbox directly; leave the second active with queued messages.
  assert!(suspended.mailbox_endpoint().expect("mailbox endpoint").suspend());
  assert!(suspended.mailbox_is_suspended());

  let dead_letters = system.dead_letters();
  for _ in 0..5 {
    queued.tell(1_u32, dead_letters.clone());
  }

  let routees = [Routee::ActorRef(suspended.clone()), Routee::ActorRef(queued.clone())];
  let logic = SmallestMailboxRoutingLogic::new();
  let probe = Message::new(0_u32);

  assert_eq!(
    logic.select(&probe, &routees),
    SelectedRoutee::One(&Routee::ActorRef(queued)),
    "suspended routee must lose to a non-suspended routee even when the latter has queued messages"
  );

  // Resume the suspended routee; now it is idle with 0 messages and must win immediately.
  assert!(suspended.mailbox_endpoint().expect("mailbox endpoint").resume());
  assert_eq!(
    logic.select(&probe, &routees),
    SelectedRoutee::One(&Routee::ActorRef(suspended)),
    "resumed idle routee must win with score 0"
  );

  system.run_until_idle();
}

// Pekko v2.0.0 SmallestMailbox.scala:74, 79, 90, 138-145
// When all live routees are suspended, the first suspended routee wins with Long.MaxValue - 1
// (no NoRoutee fallback and no random fallback because none are terminated).
#[test]
fn all_suspended_live_routees_select_first_suspended_deterministically() {
  let mut system = ActorSystem::new("SmallestMailboxAllSuspended", Arc::new(ChannelBoundary::new()));
  let first = system.actor_of(Props::new(|| NoOpActor));
  let second = system.actor_of(Props::new(|| NoOpActor));
  system.run_until_idle();

  assert!(first.mailbox_endpoint().expect("first endpoint").suspend());
  assert!(second.mailbox_endpoint().expect("second endpoint").suspend());

  let routees = [Routee::ActorRef(first.clone()), Routee::ActorRef(second.clone())];
  let logic = SmallestMailboxRoutingLogic::new();
  let probe = Message::new(0_u32);

  for _ in 0..8 {
    assert_eq!(logic.select(&probe, &routees), SelectedRoutee::One(&Routee::ActorRef(first.clone())));
  }

  assert!(first.mailbox_endpoint().expect("first endpoint").resume());
  assert!(second.mailbox_endpoint().expect("second endpoint").resume());
  system.run_until_idle();
}

// Pekko v2.0.0 AbstractDispatcher.scala:282, Mailbox.scala:48,54: a stopped actor's
// mailbox becomes the closed dead-letter mailbox, whose status has no suspend count.
// A routee stopped while suspended keeps its suspend count here, and still scores 0.
#[test]
fn routee_stopped_while_suspended_scores_zero_and_wins_first() {
  let mut system = ActorSystem::new("SmallestMailboxStoppedSuspended", Arc::new(ChannelBoundary::new()));
  let stopped = system.actor_of(Props::new(|| NoOpActor));
  let queued = system.actor_of(Props::new(|| NoOpActor));
  system.run_until_idle();

  assert!(stopped.mailbox_endpoint().expect("mailbox endpoint").suspend());
  system.stop(&stopped);
  system.run_until_idle();
  assert!(stopped.mailbox_is_closed());
  assert!(stopped.mailbox_is_suspended());

  queued.tell(1_u32, system.dead_letters());

  let routees = [Routee::ActorRef(queued), Routee::ActorRef(stopped.clone())];
  let logic = SmallestMailboxRoutingLogic::new();
  assert_eq!(logic.select(&Message::new(0_u32), &routees), SelectedRoutee::One(&Routee::ActorRef(stopped)));

  system.run_until_idle();
}
