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

//! What a consumer controller does when its consumer starts again.

use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc,
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  delivery::{Confirmed, ConsumerController, Delivery, ProducerController, RequestNext},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

struct Pair {
  kit: ActorTestKit,
  consumer: ActorRef<ConsumerController<u64>>,
  requests: TestProbe<RequestNext<u64>>,
}

impl Pair {
  fn register(name: &str) -> Self {
    let kit = ActorTestKit::new(name);
    let requests = kit.create_test_probe();
    let producer = kit.spawn(ProducerController::create("p"));
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    let consumer = kit.spawn(ConsumerController::with_window(20));
    consumer.tell(ConsumerController::register_to_producer_controller(producer));
    Self { kit, consumer, requests }
  }

  fn start(&self) -> TestProbe<Delivery<u64>> {
    let deliveries = self.kit.create_test_probe();
    self.consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    deliveries
  }

  fn send(&self, seq_nr: u64) {
    let request = self.requests.receive_message();
    assert_eq!(request.current_seq_nr, seq_nr, "sequence requested next");
    request.send_next_to.tell(seq_nr * 10);
  }
}

impl Drop for Pair {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

fn receive(deliveries: &TestProbe<Delivery<u64>>, seq_nr: u64) -> Delivery<u64> {
  let delivery = deliveries.receive_message();
  assert_eq!((delivery.seq_nr, delivery.message), (seq_nr, seq_nr * 10), "delivered sequence and message");
  delivery
}

// ConsumerControllerSpec.scala L312-348: "allow restart of consumer"
#[test]
fn allows_restart_of_consumer() {
  let pair = Pair::register("ReliableDeliveryConsumerRestart");
  let first = pair.start();
  for seq_nr in 1..=2 {
    pair.send(seq_nr);
    receive(&first, seq_nr).confirm_to.tell(Confirmed);
  }
  pair.send(3);
  receive(&first, 3);

  let second = pair.start();
  receive(&second, 3).confirm_to.tell(Confirmed);
  pair.send(4);
  receive(&second, 4).confirm_to.tell(Confirmed);
  first.expect_no_message();
}

// ConsumerControllerImpl.scala L677: the replaced destination is no longer watched.
#[test]
fn a_replaced_destination_may_stop() {
  let pair = Pair::register("ReliableDeliveryReplacedDestination");
  let first = pair.start();
  let second = pair.start();
  first.stop();
  second.expect_no_message();
  pair.send(1);
  receive(&second, 1).confirm_to.tell(Confirmed);
  second.stop();
  pair.requests.expect_terminated(&pair.consumer);
}

/// Fails on the first copy of sequence 2, as a consumer that loses its state does.
fn failing_consumer(controller: ActorRef<ConsumerController<u64>>, seen: ActorRef<u64>) -> Behavior<Delivery<u64>> {
  let failed = Arc::new(AtomicBool::new(false));
  let consumer = Behaviors::setup(move |ctx| {
    controller.tell(ConsumerController::start(ctx.self_ref()));
    let (seen, failed) = (seen.clone(), Arc::clone(&failed));
    Behaviors::receive_message(move |delivery: Delivery<u64>| {
      seen.tell(delivery.seq_nr);
      assert!(delivery.seq_nr != 2 || failed.swap(true, Ordering::SeqCst), "the consumer fails once");
      delivery.confirm_to.tell(Confirmed);
      Behaviors::same()
    })
  });
  Behaviors::supervise(consumer).on_failure_any(SupervisorStrategy::restart())
}

// ConsumerControllerImpl.scala L632-634: a consumer that failed while it processed a
// message starts again with the same reference and receives that message again.
#[test]
fn a_failed_consumer_receives_the_delivery_in_flight_again() {
  let pair = Pair::register("ReliableDeliveryConsumerFailure");
  let seen = pair.kit.create_test_probe::<u64>();
  pair.kit.spawn(failing_consumer(pair.consumer.clone(), seen.actor_ref().clone()));
  for seq_nr in 1..=3 {
    pair.send(seq_nr);
  }
  assert_eq!(seen.receive_messages(4), vec![1, 2, 2, 3]);
  seen.expect_no_message();
}
