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

//! Messages of another type than the actor's that wait for its backoff
//! restart.
//!
//! Pekko's supervisor stashes any message (`Supervision.scala:282-290`), and
//! the event that reports one names the message itself: `Dropped`
//! (`Supervision.scala:123-127`), `UnhandledMessage`
//! (`StashBufferImpl.scala:204-221`), or `DeadLetter`
//! (`StashBufferImpl.scala:251-257`).

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime, TestException};

const BACKOFF: Duration = Duration::from_millis(100);

#[derive(Debug)]
struct Fail;

/// Not the type of the actor's messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Other(u32);

struct Run {
  kit: ActorTestKit,
  time: ManualTime,
}

impl Run {
  fn start(name: &str) -> Self {
    let kit = ActorTestKit::with_setup(name, ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    Self { kit, time }
  }

  /// Spawns an actor that has failed and waits for its restart, which makes
  /// it `restarted`.
  fn waiting(&self, stash_capacity: usize, restarted: Behavior<Fail>) -> ActorRef<Fail> {
    let starts = Arc::new(AtomicUsize::new(0));
    let strategy = SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0).with_stash_capacity(stash_capacity);
    let behavior = Behaviors::setup(move |_ctx: &mut dyn ActorContext<Fail>| {
      if starts.fetch_add(1, Ordering::SeqCst) > 0 {
        return restarted.clone();
      }
      Behaviors::try_receive_message(|_: Fail| Err(ActorError::from(TestException::new("fail"))))
    });
    let actor = self.kit.spawn(Behaviors::supervise(behavior).on_failure::<TestException>(strategy));
    actor.tell(Fail);
    self.time.time_passes(Duration::ZERO);
    actor
  }
}

/// Sends `Other(1)` from a typed reference and `Other(2)` from a classic one.
fn tell_other_type(actor: &ActorRef<Fail>) {
  actor.unsafe_upcast::<Other>().tell(Other(1));
  let classic = actor.classic_ref().expect("a local actor");
  classic.tell(Message::new(Other(2)), classic.no_sender());
}

#[test]
fn a_full_restart_stash_drops_the_message_itself() {
  let run = Run::start("restart-stash-other-type-dropped");
  let dropped = run.kit.create_dropped_message_probe();
  let actor = run.waiting(0, Behaviors::empty());
  tell_other_type(&actor);
  for sent in [Other(1), Other(2)] {
    let event = dropped.receive_message();
    assert_eq!(event.with_message(|message: &Other| *message), Some(sent));
    assert_eq!(event.reason(), "Stash is full in [RestartSupervisor]");
    assert_eq!(Some(event.recipient().clone()), actor.classic_ref());
  }
}

#[test]
fn a_restarted_behavior_leaves_the_message_itself_unhandled() {
  let run = Run::start("restart-stash-other-type-unhandled");
  let unhandled = run.kit.create_unhandled_message_probe();
  let actor = run.waiting(2, Behaviors::empty());
  tell_other_type(&actor);
  run.time.time_passes(BACKOFF);
  for sent in [Other(1), Other(2)] {
    let event = unhandled.receive_message();
    assert_eq!(event.with_message(|message: &Other| *message), Some(sent));
    assert_eq!(Some(event.recipient().clone()), actor.classic_ref());
  }
}

#[test]
fn a_restart_that_stops_sends_the_message_itself_to_the_dead_letters() {
  let run = Run::start("restart-stash-other-type-dead");
  let dead = run.kit.create_dead_letter_probe();
  let actor = run.waiting(2, Behaviors::stopped());
  tell_other_type(&actor);
  run.time.time_passes(BACKOFF);
  for sent in [Other(1), Other(2)] {
    let event = dead.receive_message();
    assert_eq!(event.with_message(|message: &Other| *message), Some(sent));
    assert_eq!(Some(event.recipient().clone()), actor.classic_ref());
  }
}
