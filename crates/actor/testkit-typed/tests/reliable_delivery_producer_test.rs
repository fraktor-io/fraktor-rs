// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a producer controller does with a message it did not request.

use fraktor_actor_kernel::kernel::actor::error::IllegalStateException;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  delivery::{Confirmed, ConsumerController, Delivery, MessageWithConfirmation, ProducerController, RequestNext},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe};

struct Pair {
  kit: ActorTestKit,
  producer: ActorRef<ProducerController<u64>>,
  requests: TestProbe<RequestNext<u64>>,
  deliveries: TestProbe<Delivery<u64>>,
  last: RequestNext<u64>,
}

impl Pair {
  /// Sends the four messages of a four-message window, none of which is confirmed.
  fn new(name: &str, controller: Behavior<ProducerController<u64>>) -> Self {
    let pair = Self::with_open_request(name, controller);
    pair.last.send_next_to.tell(40);
    pair.requests.expect_no_message();
    pair
  }

  /// Leaves the request for the fourth message open.
  fn with_open_request(name: &str, controller: Behavior<ProducerController<u64>>) -> Self {
    let kit = ActorTestKit::new(name);
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    let deliveries = kit.create_test_probe();
    let producer = kit.spawn(controller);
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    let consumer = kit.spawn(ConsumerController::with_window(4));
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
    for seq_nr in 1..=3 {
      requests.receive_message().send_next_to.tell(seq_nr * 10);
    }
    let last = requests.receive_message();
    Self { kit, producer, requests, deliveries, last }
  }

  fn fails(&self, send: impl FnOnce()) {
    LoggingTestKit::error_cause::<IllegalStateException>()
      .with_message_contains("Unexpected Msg when no demand, requested false, requestedSeqNr 4, currentSeqNr 5")
      .expect(self.kit.system(), || {
        send();
        self.requests.expect_terminated(&self.producer);
      });
    for seq_nr in 1..=4 {
      let delivery = self.deliveries.receive_message();
      assert_eq!((delivery.seq_nr, delivery.message), (seq_nr, seq_nr * 10), "delivered sequence and message");
      delivery.confirm_to.tell(Confirmed);
    }
    self.deliveries.expect_no_message();
  }
}

impl Drop for Pair {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

// ProducerControllerImpl.scala L449-455: a message without demand fails the producer controller.
#[test]
fn a_message_without_demand_fails_the_producer_controller() {
  let pair = Pair::new("ReliableDeliverySendWithoutDemand", ProducerController::create("p"));
  pair.fails(|| pair.last.send_next_to.tell(50));
}

#[test]
fn an_asked_message_without_demand_fails_the_producer_controller() {
  let pair = Pair::new("ReliableDeliveryAskWithoutDemand", ProducerController::create("p"));
  let replies = pair.kit.create_test_probe::<u64>();
  let reply_to = replies.actor_ref().clone();
  pair.fails(|| pair.last.ask_next_to.tell(MessageWithConfirmation { message: 50, reply_to }));
  replies.expect_no_message();
}

// ProducerControllerImpl.scala L686-694: a producer that starts again receives the open
// request again. When the previous producer answers it too, the second answer has no demand.
#[test]
fn two_answers_to_the_last_request_fail_the_producer_controller() {
  let pair = Pair::with_open_request("ReliableDeliveryTwoAnswers", ProducerController::create("p"));
  let restarted = pair.kit.create_test_probe::<RequestNext<u64>>();
  pair.producer.tell(ProducerController::start(restarted.actor_ref().clone()));
  let again = restarted.receive_message();
  assert_eq!(again.current_seq_nr, pair.last.current_seq_nr, "the open request comes again");
  pair.last.send_next_to.tell(40);
  pair.fails(|| again.send_next_to.tell(40));
}

// ProducerControllerImpl.scala L274: a restarted controller waits for both sides again. A message
// sent to the references of the previous incarnation is unhandled and does not fail it.
#[test]
fn a_restarted_producer_controller_leaves_messages_unhandled_until_it_is_connected() {
  let controller = Behaviors::supervise(ProducerController::create("p")).on_failure_any(SupervisorStrategy::restart());
  let pair = Pair::new("ReliableDeliveryRestartedProducer", controller);
  let unhandled = pair.kit.create_unhandled_message_probe();
  LoggingTestKit::error_cause::<IllegalStateException>().expect(pair.kit.system(), || {
    pair.last.send_next_to.tell(50);
    pair.last.send_next_to.tell(60);
    unhandled.receive_message();
    pair.last.ask_next_to.tell(MessageWithConfirmation { message: 70, reply_to: pair.kit.system().dead_letters() });
    unhandled.receive_message();
  });

  pair.producer.tell(ProducerController::start(pair.requests.actor_ref().clone()));
  let consumer = pair.kit.spawn(ConsumerController::with_window(4));
  consumer.tell(ConsumerController::register_to_producer_controller(pair.producer.clone()));
  assert_eq!(pair.requests.receive_message().current_seq_nr, 1, "the restarted controller starts again");
}
