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

//! What a producer controller does with lost messages, new registrations, and a message it did not
//! request.

use std::time::Duration;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  delivery::{
    Confirmed, ConsumerController, Delivery, DeliveryArgumentError, DeliveryStateError, MessageWithConfirmation,
    ProducerController, RequestNext,
  },
  eventstream::UnhandledMessage,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe};

use super::{
  reliable_delivery_chunked_path::{letters, sent},
  reliable_delivery_path::{
    asked, flow_control_path, read_all, request, settings, ConsumerEnd, Ends, Heard, Inbox, ProducerEnd, Wired, NEVER,
    RETRY, TICK,
  },
};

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
    let producer = kit.spawn(controller);
    Self::connect(kit, producer)
  }

  fn connect(kit: ActorTestKit, producer: ActorRef<ProducerController<u64>>) -> Self {
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    let deliveries = kit.create_test_probe();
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
    LoggingTestKit::error_cause::<DeliveryStateError>()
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
  let controller = Behaviors::supervise(ProducerController::create("p"))
    .on_failure::<DeliveryStateError>(SupervisorStrategy::restart());
  let pair = Pair::new("ReliableDeliveryRestartedProducer", controller);
  let unhandled = pair.kit.create_unhandled_message_probe();
  LoggingTestKit::error_cause::<DeliveryStateError>().expect(pair.kit.system(), || {
    pair.last.send_next_to.tell(50);
    pair.last.send_next_to.tell(60);
    assert_eq!(described(&unhandled.receive_message()), "ProducerController(Send(60))");
    pair.last.ask_next_to.tell(MessageWithConfirmation { message: 70, reply_to: pair.kit.system().dead_letters() });
    let asked = described(&unhandled.receive_message());
    assert!(asked.contains("SendWithConfirmation") && asked.contains("message: 70"), "unhandled message: {asked}");
  });

  pair.producer.tell(ProducerController::start(pair.requests.actor_ref().clone()));
  let consumer = pair.kit.spawn(ConsumerController::with_window(4));
  consumer.tell(ConsumerController::register_to_producer_controller(pair.producer.clone()));
  assert_eq!(pair.requests.receive_message().current_seq_nr, 1, "the restarted controller starts again");
}

// ProducerControllerImpl.scala:449-455, 346-349 and Supervision.scala:67-70: a supervisor for the
// argument errors does not select the state error, so the parent sees it as the cause of `ChildFailed`
// (ActorAdapter.scala:236-267).
#[test]
fn the_parent_sees_the_state_error_that_a_supervisor_for_argument_errors_does_not_select() {
  let kit = ActorTestKit::new("ReliableDeliveryStateErrorOfChild");
  let children = kit.create_test_probe::<ActorRef<ProducerController<u64>>>();
  let causes = kit.create_test_probe::<Option<DeliveryStateError>>();
  let (child_to, cause_to) = (children.actor_ref().clone(), causes.actor_ref().clone());
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let controller = Behaviors::supervise(ProducerController::create("p"))
      .on_failure::<DeliveryArgumentError>(SupervisorStrategy::restart());
    let child = ctx.spawn_anonymous(controller);
    ctx.watch(&child);
    child_to.tell(child);
    let cause_to = cause_to.clone();
    Behaviors::receive_signal(move |_ctx, signal| {
      if let Signal::ChildFailed(failed) = signal {
        cause_to.tell(failed.cause().with_ref(DeliveryStateError::clone).expect("no other reader of the cause"));
      }
      Behaviors::same()
    })
  }));
  let pair = Pair::connect(kit, children.receive_message());
  pair.last.send_next_to.tell(40);
  pair.requests.expect_no_message();

  pair.last.send_next_to.tell(50);

  let expected = DeliveryStateError::NoDemand { requested: false, through: 4, current: 5 };
  assert_eq!(causes.receive_message(), Some(expected));
}

fn described(unhandled: &UnhandledMessage) -> String {
  unhandled.with_message::<ProducerController<u64>, _>(|message| format!("{message:?}")).expect("a producer message")
}

// ProducerControllerImpl.scala L427-437, L449-455 and L499-512: the first Request of a window of
// two raises the limit to 2 without asking for 2, so that message fails the controller.
#[test]
fn a_message_within_the_limit_that_was_not_requested_fails_the_producer_controller() {
  let mut kit = ActorTestKit::new("ReliableDeliveryNotRequested");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let producer = kit.spawn(ProducerController::create("p"));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  let consumer = kit.spawn(ConsumerController::with_window(2));
  consumer.tell(ConsumerController::start(kit.create_test_probe().actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  let request = requests.receive_message();
  request.send_next_to.tell(10);
  requests.expect_no_message();
  LoggingTestKit::error_cause::<DeliveryStateError>()
    .with_message_contains("requested false, requestedSeqNr 2, currentSeqNr 2")
    .expect(kit.system(), || {
      request.send_next_to.tell(20);
      requests.expect_terminated(&producer);
    });
  kit.shutdown_test_kit();
}

// ProducerControllerImpl.scala L499-512 and ConsumerControllerImpl.scala L381: a RequestNext that
// follows a Request carries the confirmation of that Request, which is 0 for a new consumer.
#[test]
fn a_request_of_a_new_consumer_asks_again_with_its_own_confirmation() {
  let mut kit = ActorTestKit::new("ReliableDeliveryRequestConfirmation");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let producer = kit.spawn(ProducerController::create("p"));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  let connect = || {
    let deliveries = kit.create_test_probe::<Delivery<u64>>();
    let consumer = kit.spawn(ConsumerController::with_window(20));
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
    (consumer, deliveries)
  };
  let (first, deliveries) = connect();
  for seq_nr in 1..=20 {
    requests.receive_message().send_next_to.tell(seq_nr);
  }
  for _ in 1..=9 {
    deliveries.receive_message().confirm_to.tell(Confirmed);
  }
  requests.expect_no_message();
  kit.stop(&first);

  let (_second, resent) = connect();
  assert_eq!(resent.receive_message().seq_nr, 10, "the first message without a confirmation");
  let request = requests.receive_message();
  assert_eq!((request.current_seq_nr, request.confirmed_seq_nr), (21, 0), "the limit is 29");
  kit.shutdown_test_kit();
}

// ProducerControllerSpec.scala:311-347
// under "ProducerController without resends must"
// "not resend last lost SequencedMessage when receiving Request"
#[test]
fn does_not_resend_last_lost_message_when_receiving_request() {
  let path = flow_control_path("ReliableDeliveryNoResend", 10);
  for seq_nr in 1..=2 {
    path.send(seq_nr, false);
    path.confirm(&path.receive(seq_nr));
  }
  path.send(3, true);
  path.send(4, true);
  path.take_requests();

  path.retry();
  assert_eq!(path.take_requests(), vec![asked(2, 7, true)]);
  assert!(path.delivery().is_none(), "3 and 4 are not sent again");
  path.send(5, false);
  path.receive(5);
}

// ProducerControllerSpec.scala:349-390
// under "ProducerController without resends must"
// "reply to MessageWithConfirmation for lost messages"
#[test]
fn replies_to_message_with_confirmation_for_lost_messages() {
  let path = flow_control_path("ReliableDeliveryLostReplies", 10);
  let replies = Inbox::<u64>::new(&path.kit);
  let ask = |seq_nr, lost| path.ask(seq_nr, lost, replies.actor_ref.clone());
  for seq_nr in 1..=2 {
    ask(seq_nr, false);
    path.confirm(&path.receive(seq_nr));
    assert_eq!(replies.take(), Some(seq_nr));
  }

  // 3 is lost, but the confirmation of 4 triggers the reply for 3 and 4.
  ask(3, true);
  ask(4, false);
  path.confirm(&path.receive(4));
  assert_eq!((replies.take(), replies.take()), (Some(3), Some(4)));

  // Ack(6) is lost, but a later Request triggers the reply.
  ask(5, false);
  path.confirm(&path.receive(5));
  assert_eq!(replies.take(), Some(5));
  ask(6, false);
  path.lose_next_ack();
  path.confirm(&path.receive(6));
  assert!(replies.take().is_none(), "the Ack is lost");
  path.retry();
  assert_eq!(replies.take(), Some(6));
}

// ProducerControllerSpec.scala:264-307
// under "ProducerController must"
// "chunk large messages"
#[test]
fn chunks_large_messages() {
  let path = letters("ReliableDeliveryChunks", 10);
  path.send("abc");
  assert_eq!(path.wire(), vec![sent(1, true, false)], "the limit allows one chunk");

  path.pass(1);
  assert_eq!(path.take_requests(), vec![asked(0, 10, false)]);
  assert_eq!(path.wire(), vec![sent(2, false, false), sent(3, false, true)]);

  path.send("d");
  assert_eq!(path.wire()[2..], [sent(4, true, true)]);
}

/// `resend-first-interval` of Pekko's `reference.conf`.
const RESEND_FIRST: Duration = Duration::from_secs(1);

// ProducerControllerSpec.scala:48-73
// under "ProducerController must"
// "resend lost initial SequencedMessage"
#[test]
fn resends_lost_initial_message() {
  let ends = Ends::new("ReliableDeliveryLostInitial");
  let producer = ends.producer(RESEND_FIRST);
  producer.send(1);
  assert_eq!(read_all(&producer.sent()), vec![(1, true, false)], "this one is lost");

  ends.elapse(RESEND_FIRST + TICK);
  let resent = producer.sent();
  assert_eq!(read_all(&resent), vec![(1, true, false)]);

  let consumer = ends.consumer(settings(10, false));
  consumer.start();
  consumer.pass(&resent);
  consumer.confirm(&consumer.receive(1));
  assert_eq!(producer.heard(), vec![request(0, 10, false), request(1, 10, false)]);
  ends.elapse(Duration::from_millis(1100));
  assert!(producer.sent().is_empty(), "the first message is confirmed");
}

/// Sends 1 to 4, of which 1 and 2 are confirmed.
fn send_four<'a>(ends: &'a Ends, producer: &ProducerEnd<'a>) -> (ConsumerEnd<'a>, Vec<Wired>) {
  let consumer = ends.consumer(settings(10, false));
  consumer.start();
  for seq_nr in 1..=2 {
    producer.send(seq_nr);
    let sent = producer.sent();
    assert_eq!(read_all(&sent), vec![(seq_nr, seq_nr == 1, false)]);
    consumer.pass(&sent);
    consumer.confirm(&consumer.receive(seq_nr));
  }
  assert_eq!(producer.heard(), vec![request(0, 10, false), request(1, 10, false)]);
  producer.send(3);
  producer.send(4);
  let sent = producer.sent();
  assert_eq!(read_all(&sent), vec![(3, false, false), (4, false, false)]);
  (consumer, sent)
}

// ProducerControllerSpec.scala:75-110
// under "ProducerController must"
// "resend lost SequencedMessage when receiving Resend"
#[test]
fn resends_lost_message_when_receiving_resend() {
  let ends = Ends::new("ReliableDeliveryResend");
  let producer = ends.producer(NEVER);
  let (consumer, sent) = send_four(&ends, &producer);

  // 3 is lost, and the consumer controller detects the gap when 4 arrives.
  consumer.pass(&sent[1..]);
  assert_eq!(producer.heard(), vec![Heard::Resend(3)]);
  assert_eq!(read_all(&producer.sent()), vec![(3, false, false), (4, false, false)]);

  producer.send(5);
  assert_eq!(read_all(&producer.sent()), vec![(5, false, false)]);
}

// ProducerControllerSpec.scala:112-148
// under "ProducerController must"
// "resend last lost SequencedMessage when receiving Request"
#[test]
fn resends_last_lost_message_when_receiving_request() {
  let ends = Ends::new("ReliableDeliveryResendLast");
  let producer = ends.producer(NEVER);
  let (_consumer, _lost) = send_four(&ends, &producer);

  ends.elapse(RETRY + TICK);
  assert_eq!(producer.heard(), vec![request(2, 10, true)]);
  assert_eq!(read_all(&producer.sent()), vec![(3, false, false), (4, false, false)]);

  producer.send(5);
  assert_eq!(read_all(&producer.sent()), vec![(5, false, false)]);
}

// ProducerControllerSpec.scala:150-186
// under "ProducerController must"
// "support registration of new ConsumerController"
#[test]
fn supports_registration_of_new_consumer_controller() {
  let ends = Ends::new("ReliableDeliveryNewRegistration");
  let mut producer = ends.producer(RESEND_FIRST);
  let first = ends.consumer(settings(10, false));
  first.start();
  producer.send(1);
  first.pass(&producer.sent());
  first.confirm(&first.receive(1));
  producer.send(2);
  producer.send(3);
  ends.kit.stop(&first.controller);
  producer.heard();

  producer.reconnect();
  assert_eq!(read_all(&producer.sent()), vec![(2, true, false)]);
  ends.elapse(Duration::from_millis(100));
  assert!(producer.sent().is_empty(), "only the first message is sent");
  // It is sent again as long as no Request confirms it.
  ends.elapse(RESEND_FIRST);
  let resent = producer.sent();
  assert_eq!(read_all(&resent), vec![(2, true, false)]);

  let second = ends.consumer(settings(10, false));
  second.start();
  second.pass(&resent);
  assert!(producer.sent().is_empty(), "the first message is not confirmed");
  second.confirm(&second.receive(2));
  assert_eq!(producer.heard(), vec![request(0, 11, false), request(2, 11, false)]);
  assert_eq!(read_all(&producer.sent()), vec![(3, false, false)], "the other unconfirmed message");
  producer.send(4);
  assert_eq!(read_all(&producer.sent()), vec![(4, false, false)]);
}

// ProducerControllerSpec.scala:188-228
// under "ProducerController must"
// "reply to MessageWithConfirmation"
#[test]
fn replies_to_message_with_confirmation() {
  let ends = Ends::new("ReliableDeliveryReplies");
  let producer = ends.producer(NEVER);
  let consumer = ends.consumer(settings(10, false));
  let replies = Inbox::<u64>::new(&ends.kit);
  consumer.start();
  let ask = |seq_nr| {
    producer.ask(seq_nr, &replies.actor_ref);
    let sent = producer.sent();
    assert_eq!(read_all(&sent), vec![(seq_nr, seq_nr == 1, true)]);
    consumer.pass(&sent);
  };
  ask(1);
  consumer.confirm(&consumer.receive(1));
  assert_eq!(producer.heard(), vec![request(0, 10, false), request(1, 10, false)]);
  assert_eq!((replies.take(), replies.take()), (Some(1), None));

  ask(2);
  consumer.confirm(&consumer.receive(2));
  assert_eq!(producer.heard(), vec![Heard::Ack(2)]);
  assert_eq!((replies.take(), replies.take()), (Some(2), None));

  // Ack(3) is lost, but Ack(4) triggers the reply for 3 and 4.
  ask(3);
  ask(4);
  producer.lose_next_ack();
  consumer.confirm(&consumer.receive(3));
  assert_eq!((producer.heard(), replies.take()), (vec![Heard::Ack(3)], None));
  consumer.confirm(&consumer.receive(4));
  assert_eq!(producer.heard(), vec![Heard::Ack(4)]);
  assert_eq!((replies.take(), replies.take(), replies.take()), (Some(3), Some(4), None));

  // The confirmation of 5 is not an Ack, but the Request triggers the reply.
  ask(5);
  consumer.confirm(&consumer.receive(5));
  assert_eq!(producer.heard(), vec![request(5, 15, false)]);
  assert_eq!((replies.take(), replies.take()), (Some(5), None));
}

// ProducerControllerSpec.scala:230-262
// under "ProducerController must"
// "allow restart of producer"
#[test]
fn allows_restart_of_producer() {
  let ends = Ends::new("ReliableDeliveryProducerRestart");
  let mut producer = ends.producer(NEVER);
  let consumer = ends.consumer(settings(10, false));
  consumer.start();
  producer.send(1);
  consumer.pass(&producer.sent());
  consumer.confirm(&consumer.receive(1));
  producer.send(2);
  assert_eq!(read_all(&producer.sent()), vec![(2, false, false)]);
  assert_eq!(producer.demand().current_seq_nr, 3);

  producer.restart();
  for seq_nr in 3..=4 {
    producer.send(seq_nr);
    assert_eq!(read_all(&producer.sent()), vec![(seq_nr, false, false)]);
  }
}
