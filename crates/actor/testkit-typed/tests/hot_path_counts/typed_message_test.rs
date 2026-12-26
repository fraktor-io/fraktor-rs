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

//! What a send to a typed actor and its delivery cost next to a classic one
//! (#101).

use std::sync::mpsc;

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::classic::ClassicActorContextOps,
  behavior::{Behavior, Behaviors},
  props::Props,
};

use super::harness::{counted, follow_message, handles, report, Counts, Path, Rig, POOL_SECTIONS_OF_A_HAND_OVER};
use super::message_test::sender_handles;

fn spawn(rig: &Rig, behavior: Behavior<u32>) -> ActorRef<u32> {
  rig.inside(|context| context.spawn_anonymous(behavior, &Props::empty()))
}

#[test]
fn a_typed_message_takes_the_allocations_and_locks_of_a_classic_one() {
  let classic = Path::of("classic", |rig| {
    let child = rig.child();
    move || child.tell(1_u32, child.no_sender())
  });
  let typed = Path::of("typed", |rig| {
    let child = spawn(rig, Behaviors::receive_message(|_| Behaviors::same()));
    move || child.tell(1)
  });

  // `CarriedMessage` guards its value with a spin lock of its own, which is not
  // from the lock factory. A delivery takes it once.
  assert_eq!(typed.idle_send, Counts { allocations: 2, sections: POOL_SECTIONS_OF_A_HAND_OVER, submitted: 1 });
  assert_eq!(typed.run_of_one, Counts { allocations: 0, sections: 3, submitted: 0 });
  assert_eq!(typed.delivery(), Counts { allocations: 0, sections: 1, submitted: 0 });
  let stages =
    |path: &Path| [path.idle_send, path.scheduled_send, path.run_of_one, path.full_run, path.full_run_with_rest];
  assert_eq!(stages(&typed), stages(&classic));
}

#[test]
fn a_typed_message_takes_no_handle_of_the_dead_letters() {
  counted("typed_senders", |rig| {
    let child = spawn(rig, Behaviors::receive_message(|_| Behaviors::same()));
    let dead_letters = rig.system.dead_letters();
    assert_eq!(sender_handles(rig, &dead_letters, || child.tell(1)), 0);
    Counts::default()
  });
}

/// Pekko's actor keeps its `ActorContextAdapter`, and that keeps the system
/// (`ActorAdapter.scala:71-77`). A view that every delivery made again would copy
/// the path of the actor's root each time.
#[test]
fn a_typed_actor_makes_its_view_of_the_system_once() {
  let typed = Path::of("typed_system_view", |rig| {
    let child = spawn(
      rig,
      Behaviors::receive(|context, _| {
        assert!(!context.system().name().is_empty());
        Behaviors::same()
      }),
    );
    move || child.tell(1)
  });
  assert_eq!(typed.delivery().allocations, 0);
}

/// `ActorAdapter` keeps no message for `pre_restart` or a stash, so its cell makes
/// not the clone that a classic actor pays for.
#[test]
fn a_typed_delivery_clones_no_message() {
  let (seen, receiver) = mpsc::channel();
  counted("typed_handles", |rig| {
    let seen = seen.clone();
    let child = spawn(
      rig,
      Behaviors::receive_message(move |_| {
        seen.send(handles()).expect("the test listens");
        Behaviors::same()
      }),
    );
    let counts = rig.count(|_| follow_message(|| child.tell(1)));
    assert_eq!(handles(), 1, "the queue has the only handle");
    rig.run_all();
    assert_eq!(handles(), 0, "nobody keeps a handled message");
    counts
  });
  let answers: Vec<_> = receiver.try_iter().collect();
  assert_eq!(answers, [1, 1], "the envelope of the message that the behavior has taken");
  report("typed: clones of a message in its delivery", &(answers[0] - 1));
}
