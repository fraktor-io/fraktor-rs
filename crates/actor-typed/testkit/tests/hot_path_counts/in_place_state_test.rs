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

//! What a command costs in the actors of the library that keep a state.

use std::sync::{mpsc, Mutex};
use std::time::Duration;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::classic::ClassicActorContextOps,
  behavior::{Behavior, Behaviors},
  delivery::{ConsumerController, ProducerController},
  internal::receptionist::LocalReceptionist,
  props::Props,
  pubsub::topic::Topic,
  receptionist::{Receptionist, ServiceKey},
};

use super::harness::{allocated_bytes, counted, report, Counts, Path, Rig};

/// No timer fires while a test counts.
const NEVER: Duration = Duration::from_secs(3_600);
const FEW: usize = 1;
/// The queue of the rig holds 64 runs, and every subscriber takes one when the system ends.
const MANY: usize = 50;
/// More than the log texts can differ by, and less than a copy of [`MANY`] references.
const COPY: usize = MANY * size_of::<usize>();

fn spawn<T: Clone + Send + Sync + 'static>(rig: &Rig, behavior: Behavior<T>) -> ActorRef<T> {
  rig.inside(|context| context.spawn_anonymous(behavior, &Props::empty()))
}

fn ignoring<T: Clone + Send + Sync + 'static>() -> Behavior<T> {
  Behaviors::receive_message(|_: T| Behaviors::same())
}

/// Connects two controllers. The consumer controller holds the first message, because
/// no consumer has started.
fn controllers(rig: &Rig) -> (impl Fn() + use<>, impl Fn() + use<>) {
  let producer = spawn(rig, ProducerController::with_resend_first_interval("producer", NEVER));
  let consumer = spawn(rig, ConsumerController::with_retry_intervals(20, NEVER, NEVER));
  let (requested, requests) = mpsc::channel();
  let requested = Mutex::new(requested);
  let sender = spawn(
    rig,
    Behaviors::receive_message(move |request| {
      requested.lock().unwrap().send(request).expect("the test listens");
      Behaviors::same()
    }),
  );
  producer.tell(ProducerController::start(sender.clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  rig.run_all();
  requests.try_recv().expect("the first request").send_next_to.tell(1_u32);
  rig.run_all();
  assert!(requests.try_recv().is_err(), "the consumer controller asks for nothing before it has a consumer");
  let to_producer = move || producer.tell(ProducerController::start(sender.clone()));
  let to_consumer = move || consumer.tell(ConsumerController::deliver_then_stop());
  (to_producer, to_consumer)
}

#[test]
fn a_command_allocates_nothing_in_a_producer_controller() {
  let path = Path::of("producer_controller", |rig| controllers(rig).0);
  assert_eq!(path.delivery().allocations, 0);
}

#[test]
fn a_command_allocates_nothing_in_a_consumer_controller() {
  let path = Path::of("consumer_controller", |rig| controllers(rig).1);
  assert_eq!(path.delivery().allocations, 0);
}

/// Returns the bytes that `command` takes once every buffer has its size.
fn steady_bytes(rig: &Rig, command: impl Fn()) -> usize {
  let once = || {
    command();
    allocated_bytes(|| rig.run_all())
  };
  for _ in 0..10 {
    once();
  }
  once()
}

/// Compares the bytes of a command on a small and on a large state.
fn assert_copies_no_state(name: &str, bytes: impl Fn(&Rig, usize) -> usize) {
  counted(name, |rig| {
    let few = bytes(rig, FEW);
    let many = bytes(rig, MANY);
    report(&format!("{name}: bytes with {FEW} and {MANY} entries"), &format!("{few} {many}"));
    assert!(many < few + COPY, "{MANY} entries cost {many} bytes and {FEW} cost {few}");
    Counts::default()
  });
}

#[test]
fn a_subscription_does_not_copy_the_other_subscribers_of_a_topic() {
  assert_copies_no_state("topic", |rig, others| {
    let topic = spawn(rig, Topic::create::<u32>(format!("topic-{others}")));
    for _ in 0..others {
      topic.tell(Topic::subscribe(spawn(rig, ignoring())));
      rig.run_all();
    }
    let subscriber = spawn(rig, ignoring());
    steady_bytes(rig, || {
      topic.tell(Topic::subscribe(subscriber.clone()));
      topic.tell(Topic::unsubscribe(subscriber.clone()));
    })
  });
}

#[test]
fn a_registration_does_not_copy_the_other_registrations() {
  assert_copies_no_state("receptionist", |rig, others| {
    let receptionist = spawn(rig, LocalReceptionist::behavior());
    let service = spawn(rig, ignoring::<u32>());
    for other in 0..others {
      let key = ServiceKey::new(format!("other-{other}"));
      receptionist.tell(Receptionist::register(&key, service.clone()));
      rig.run_all();
    }
    let key = ServiceKey::new("counted");
    let counted = spawn(rig, ignoring::<u32>());
    steady_bytes(rig, || {
      receptionist.tell(Receptionist::register(&key, counted.clone()));
      receptionist.tell(Receptionist::deregister(&key, counted.clone()));
    })
  });
}
