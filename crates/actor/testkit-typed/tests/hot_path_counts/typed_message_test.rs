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

use std::collections::BTreeMap;
use std::sync::{mpsc, Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::{
    classic::{ClassicActorContextOps, ClassicActorSystemOps},
    typed::TypedActorRefOps,
  },
  behavior::{Behavior, Behaviors},
  props::Props,
  stash::StashBuffer,
};

use super::harness::{
  allocated_bytes, counted, follow_message, handles, report, Counts, Path, Rig, POOL_SECTIONS_OF_A_HAND_OVER,
};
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

/// Pekko's `ActorContextAdapter` keeps the adapter of the actor's reference
/// (`ActorContextAdapter.scala:58-64`). Every call gives the same one.
///
/// An interceptor, such as the one that stops a typed child of a classic parent
/// when it fails, sees the actor with its message type erased. The reference
/// that restores the type is one allocation.
#[test]
fn a_typed_actor_makes_its_reference_to_itself_once() {
  let asking = || {
    Behaviors::receive(|context, _: u32| {
      drop(context.self_ref());
      Behaviors::same()
    })
  };
  let plain = Path::of("typed_self_ref", |rig| {
    let (created, receiver) = mpsc::channel();
    let parent = Behaviors::receive(move |context, _: u32| {
      created.send(context.spawn_anonymous(asking())).expect("the test listens");
      Behaviors::same()
    });
    spawn(rig, parent).tell(0);
    rig.run_all();
    let child = receiver.try_recv().expect("the parent has a child");
    move || child.tell(1)
  });
  assert_eq!(plain.delivery().allocations, 0);
  let intercepted = Path::of("typed_intercepted_self_ref", |rig| {
    let child = spawn(rig, asking());
    move || child.tell(1)
  });
  assert_eq!(intercepted.delivery().allocations, 1);
}

/// The actor keeps its reference to itself only as long as it lives.
#[test]
fn a_typed_actor_that_asked_for_its_reference_goes_when_it_stops_or_its_system_ends() {
  fn asking(token: &Arc<()>) -> Behavior<u32> {
    let token = token.clone();
    Behaviors::setup(move |context| {
      assert_eq!(context.self_ref(), context.self_ref());
      let token = token.clone();
      Behaviors::receive_message(move |_| {
        assert!(Arc::strong_count(&token) > 1);
        Behaviors::stopped()
      })
    })
  }

  let token = Arc::new(());
  let mut system = ActorSystem::new("TypedSelfRef", Arc::new(ChannelBoundary::new()));
  let actor = system.spawn_anonymous(asking(&token), &Props::empty());
  system.run_until_idle();
  let stopped = actor.to_classic().expect("a kernel actor").downgrade();
  actor.tell(1);
  drop(actor);
  system.run_until_idle();
  assert!(stopped.upgrade().is_none(), "a stopped actor is gone");
  assert_eq!(Arc::strong_count(&token), 1);

  let running = system.spawn_anonymous(asking(&token), &Props::empty());
  system.run_until_idle();
  let left = running.to_classic().expect("a kernel actor").downgrade();
  drop(running);
  assert!(left.upgrade().is_some(), "the actor runs");
  drop(system);
  assert!(left.upgrade().is_none(), "the end of the system ends the actor");
  assert_eq!(Arc::strong_count(&token), 1);
}

/// A message puts the static entries into the logger and takes them out again.
/// They are copied once for that: one node of the map, one key and one value.
#[test]
fn a_message_copies_the_static_mdc_once() {
  let typed = Path::of("typed_with_mdc", |rig| {
    let static_mdc = BTreeMap::from([("static".to_owned(), "1".to_owned())]);
    let silent = Behaviors::receive_message(|_| Behaviors::same());
    let child = spawn(rig, Behaviors::with_mdc(static_mdc, |_: &u32| BTreeMap::new(), silent));
    move || child.tell(1)
  });
  assert_eq!(typed.delivery().allocations, 3);
}

#[test]
fn reading_a_stash_buffer_allocates_nothing() {
  let buffer = StashBuffer::new(100);
  (0..100_u32).for_each(|message| {
    buffer.stash(message);
  });
  let (mut sum, mut found) = (0, false);
  let bytes = allocated_bytes(|| {
    buffer.for_each(|message| sum += message);
    found = buffer.exists(|message| *message == 99) && buffer.contains(&50) && !buffer.contains(&100);
  });
  assert_eq!((sum, found, bytes), (4950, true, 0));
}
