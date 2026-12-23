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
  /// Sends the two messages of a two-message window, none of which is confirmed.
  fn new(name: &str) -> Self {
    let pair = Self::with_open_request(name);
    pair.last.send_next_to.tell(20);
    pair.requests.expect_no_message();
    pair
  }

  /// Leaves the request for the second message open.
  fn with_open_request(name: &str) -> Self {
    let kit = ActorTestKit::new(name);
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    let deliveries = kit.create_test_probe();
    let producer = kit.spawn(ProducerController::create("p"));
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    let consumer = kit.spawn(ConsumerController::with_window(2));
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
    requests.receive_message().send_next_to.tell(10);
    let last = requests.receive_message();
    Self { kit, producer, requests, deliveries, last }
  }

  fn fails(&self, send: impl FnOnce()) {
    LoggingTestKit::error_cause::<IllegalStateException>()
      .with_message_contains("Unexpected Msg when no demand, requested false, requestedSeqNr 2, currentSeqNr 3")
      .expect(self.kit.system(), || {
        send();
        self.requests.expect_terminated(&self.producer);
      });
    for seq_nr in 1..=2 {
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
  let pair = Pair::new("ReliableDeliverySendWithoutDemand");
  pair.fails(|| pair.last.send_next_to.tell(30));
}

#[test]
fn an_asked_message_without_demand_fails_the_producer_controller() {
  let pair = Pair::new("ReliableDeliveryAskWithoutDemand");
  let replies = pair.kit.create_test_probe::<u64>();
  let reply_to = replies.actor_ref().clone();
  pair.fails(|| pair.last.ask_next_to.tell(MessageWithConfirmation { message: 30, reply_to }));
  replies.expect_no_message();
}

// ProducerControllerImpl.scala L686-694: a producer that starts again receives the open
// request again. When the previous producer answers it too, the second answer has no demand.
#[test]
fn two_answers_to_the_last_request_fail_the_producer_controller() {
  let pair = Pair::with_open_request("ReliableDeliveryTwoAnswers");
  let restarted = pair.kit.create_test_probe::<RequestNext<u64>>();
  pair.producer.tell(ProducerController::start(restarted.actor_ref().clone()));
  let again = restarted.receive_message();
  assert_eq!(again.current_seq_nr, pair.last.current_seq_nr, "the open request comes again");
  pair.last.send_next_to.tell(20);
  pair.fails(|| again.send_next_to.tell(20));
}
