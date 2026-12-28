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

//! What a consumer controller does when its consumer starts again, stops or
//! confirms too often.

use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::classic::ClassicActorRefOps,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  delivery::{
    Confirmed, ConsumerController, ConsumerControllerSettings, Delivery, DeliveryArgumentError, ProducerController,
    RequestNext,
  },
  receptionist::{Listing, Receptionist, ServiceKey},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe};

use super::{
  reliable_delivery_chunked_path::letters,
  reliable_delivery_path::{
    asked, flow_control_path, read_all, registration, request, settings, ConsumerEnd, DeliveryPath, Ends, Heard, Inbox,
    ProducerEnd, NEVER, TICK,
  },
};

struct Pair {
  kit: ActorTestKit,
  consumer: ActorRef<ConsumerController<u64>>,
  producer: ActorRef<ProducerController<u64>>,
  requests: TestProbe<RequestNext<u64>>,
}

impl Pair {
  fn register(name: &str) -> Self {
    let kit = ActorTestKit::new(name);
    let requests = kit.create_test_probe();
    let producer = kit.spawn(ProducerController::create("p"));
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    let consumer = kit.spawn(ConsumerController::with_window(20));
    consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
    Self { kit, consumer, producer, requests }
  }

  fn start(&self) -> TestProbe<Delivery<u64>> {
    let deliveries = self.kit.create_test_probe();
    self.consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    deliveries
  }

  /// Connects another consumer controller to the same producer controller.
  fn replace(&mut self) -> TestProbe<Delivery<u64>> {
    self.consumer = self.kit.spawn(ConsumerController::with_window(20));
    self.consumer.tell(ConsumerController::register_to_producer_controller(self.producer.clone()));
    self.start()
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

// ConsumerControllerSpec.scala:312-348
// under "ConsumerController must"
// "allow restart of consumer"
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

// ConsumerControllerImpl.scala L635-637: a consumer that failed while it processed a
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

// ConsumerControllerSpec.scala:487-515
// under "ConsumerController must"
// "send Ack when stopped"
#[test]
fn sends_ack_when_stopped() {
  let mut pair = Pair::register("ReliableDeliveryAckWhenStopped");
  let first = pair.start();
  for seq_nr in 1..=2 {
    pair.send(seq_nr);
    receive(&first, seq_nr).confirm_to.tell(Confirmed);
  }
  pair.send(3);
  receive(&first, 3);

  pair.kit.stop(&pair.consumer);
  let second = pair.replace();
  receive(&second, 3).confirm_to.tell(Confirmed);
  pair.send(4);
  receive(&second, 4).confirm_to.tell(Confirmed);
}

// ConsumerControllerImpl.scala L711-714 and L737-741: the acknowledgement is also sent when
// the controller stops because its destination stopped.
#[test]
fn a_stopping_consumer_reports_its_last_confirmation() {
  let mut pair = Pair::register("ReliableDeliveryLastConfirmation");
  let first = pair.start();
  for seq_nr in 1..=2 {
    pair.send(seq_nr);
    receive(&first, seq_nr).confirm_to.tell(Confirmed);
  }
  first.stop();
  pair.requests.expect_terminated(&pair.consumer);

  let second = pair.replace();
  second.expect_no_message();
  pair.send(3);
  receive(&second, 3).confirm_to.tell(Confirmed);
}

// ConsumerControllerImpl.scala L388: the confirmations of the previous producer do not count for
// the next one, which would otherwise drop messages that nobody confirmed.
#[test]
fn a_stopping_consumer_acknowledges_only_messages_of_the_current_producer() {
  let mut pair = Pair::register("ReliableDeliveryAckAfterProducerChange");
  let first = pair.start();
  for seq_nr in 1..=2 {
    pair.send(seq_nr);
    receive(&first, seq_nr).confirm_to.tell(Confirmed);
  }
  pair.producer = pair.kit.spawn(ProducerController::create("p"));
  pair.requests = pair.kit.create_test_probe();
  pair.producer.tell(ProducerController::start(pair.requests.actor_ref().clone()));
  pair.consumer.tell(ConsumerController::register_to_producer_controller(pair.producer.clone()));
  pair.send(1);
  receive(&first, 1);

  pair.kit.stop(&pair.consumer);
  let second = pair.replace();
  receive(&second, 1).confirm_to.tell(Confirmed);
}

// ConsumerController.scala L117 and ConsumerControllerImpl.scala L556-605: `Confirmed` carries
// no sequence, so a late one from the previous consumer confirms the message now in flight.
#[test]
fn a_late_confirmation_of_the_previous_consumer_confirms_the_message_in_flight() {
  let pair = Pair::register("ReliableDeliveryLateConfirmation");
  let first = pair.start();
  pair.send(1);
  let stale = receive(&first, 1);
  pair.send(2);
  pair.send(3);

  let second = pair.start();
  receive(&second, 1).confirm_to.tell(Confirmed);
  receive(&second, 2);
  second.expect_no_message();
  stale.confirm_to.tell(Confirmed);
  receive(&second, 3);
  first.expect_no_message();
}

// ConsumerControllerImpl.scala L350-351 and L716-719.
#[test]
fn a_confirmation_with_no_message_in_flight_is_unhandled() {
  let pair = Pair::register("ReliableDeliveryUnexpectedConfirmation");
  let unhandled = pair.kit.create_unhandled_message_probe();
  let deliveries = pair.start();
  pair.send(1);
  let delivery = receive(&deliveries, 1);
  delivery.confirm_to.tell(Confirmed);
  LoggingTestKit::warn("Received unexpected Confirmed from consumer.").expect(pair.kit.system(), || {
    delivery.confirm_to.tell(Confirmed);
    unhandled.receive_message();
  });
  pair.send(2);
  receive(&deliveries, 2);
}

const REMOTE: &str = "pekko://other@example.org:7355/user/remote#7";

// ConsumerController.scala:302-313 and ConsumerControllerImpl.scala:134-136: the controller is
// listed before `Start`, and no longer after it stopped.
#[test]
fn a_consumer_controller_registers_itself_with_its_service_key() {
  let mut kit = ActorTestKit::new("ReliableDeliveryServiceKey");
  let key = ServiceKey::<ConsumerController<u64>>::new("consumer");
  let listings = kit.create_test_probe::<Listing>();
  kit.system().receptionist().tell(Receptionist::subscribe(&key, listings.actor_ref().clone()));
  assert!(listings.receive_message().service_instances(&key).is_empty());

  let controller = kit.spawn(ConsumerController::with_service_key(key.clone(), ConsumerControllerSettings::default()));
  let found = listings.receive_message().service_instances(&key);
  assert_eq!(found, vec![controller.clone()]);

  // The listed reference takes the commands of a consumer controller.
  found[0].tell(ConsumerController::deliver_then_stop());
  listings.expect_terminated(&controller);
  assert!(listings.receive_message().service_instances(&key).is_empty());
  kit.shutdown_test_kit();
}

fn remote<T: Send + Sync + 'static>() -> ActorRef<T> {
  ClassicActorRef::for_remote_path(ActorPath::from_string(REMOTE).expect("remote path")).to_typed()
}

fn fails_as_remote<T: 'static>(pair: &Pair, controller: &ActorRef<T>, start: impl FnOnce()) {
  LoggingTestKit::error_cause::<DeliveryArgumentError>()
    .with_message_contains(format!("Consumer [Actor[{REMOTE}]] should be local."))
    .expect(pair.kit.system(), || {
      start();
      pair.requests.expect_terminated(controller);
    });
}

// ConsumerControllerImpl.scala L147: the first Start.
#[test]
fn a_consumer_on_another_node_fails_the_consumer_controller() {
  let pair = Pair::register("ReliableDeliveryRemoteConsumer");
  fails_as_remote(&pair, &pair.consumer, || pair.consumer.tell(ConsumerController::start(remote())));
}

// ConsumerControllerImpl.scala L672: a later Start, with a message in flight. That the message is
// sent to the new destination first (L635-637) is not visible here, because a remote reference
// drops it.
#[test]
fn a_running_consumer_controller_fails_when_a_consumer_on_another_node_starts() {
  let pair = Pair::register("ReliableDeliveryLaterRemoteConsumer");
  let deliveries = pair.start();
  pair.send(1);
  receive(&deliveries, 1);
  fails_as_remote(&pair, &pair.consumer, || pair.consumer.tell(ConsumerController::start(remote())));
}

// ProducerControllerImpl.scala L687: the controller has both sides, so Start checks the producer.
#[test]
fn a_running_producer_controller_fails_when_a_producer_on_another_node_starts() {
  let pair = Pair::register("ReliableDeliveryLaterRemoteProducer");
  pair.start();
  pair.send(1);
  fails_as_remote(&pair, &pair.producer, || pair.producer.tell(ProducerController::start(remote())));
}

// ProducerControllerImpl.scala L281-293: the first Start of a producer has no check.
#[test]
fn a_producer_on_another_node_may_start_first_as_in_pekko() {
  let mut kit = ActorTestKit::new("ReliableDeliveryFirstRemoteProducer");
  let requests = kit.create_test_probe();
  let producer = kit.spawn(ProducerController::<u64>::create("p"));
  producer.tell(ProducerController::start(remote()));
  let consumer = kit.spawn(ConsumerController::with_window(20));
  consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  assert_eq!(requests.receive_message().current_seq_nr, 1, "the controller still runs");
  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala:228-231, #2614: a supervisor selecting
// DeliveryArgumentError catches the remote-consumer failure.
#[test]
fn supervisor_strategy_for_delivery_argument_error_restarts_delivery_controller() {
  let mut kit = ActorTestKit::new("ReliableDeliverySuperviseArgumentError");
  let requests = kit.create_test_probe();
  let deliveries = kit.create_test_probe();
  let producer = kit.spawn(ProducerController::<u64>::create("p"));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  let consumer = kit.spawn(
    Behaviors::supervise(ConsumerController::<u64>::with_window(20))
      .on_failure::<DeliveryArgumentError>(SupervisorStrategy::restart()),
  );
  consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));

  LoggingTestKit::error_cause::<DeliveryArgumentError>()
    .with_message_contains(format!("Consumer [Actor[{REMOTE}]] should be local."))
    .expect(kit.system(), || {
      consumer.tell(ConsumerController::start(remote()));
      consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
      consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
      requests.receive_message().send_next_to.tell(10);
      receive(&deliveries, 1).confirm_to.tell(Confirmed);
    });

  kit.shutdown_test_kit();
}

// ConsumerControllerSpec.scala:517-560
// under "ConsumerController must"
// "support graceful stopping"
#[test]
fn supports_graceful_stopping() {
  let path = DeliveryPath::new("ReliableDeliveryGracefulStop", settings(20, false));
  path.start();
  path.send(1, false);
  path.confirm(&path.receive(1));

  path.send(2, false);
  let second = path.receive(2);
  path.send(3, false);
  path.send(4, false);
  path.command(ConsumerController::deliver_then_stop());

  path.confirm(&second);
  let third = path.receive(3);
  path.send(5, false);
  path.confirm(&third);
  path.confirm(&path.receive(4));
  path.confirm(&path.receive(5));

  assert!(path.has_stopped(), "the controller stops");
  // The first one is from `PostStop`, the second one from the callback of the final confirmation.
  assert_eq!(path.take_acks(), vec![4, 5]);
}

// ConsumerControllerSpec.scala:673-705
// under "ConsumerController without resending must"
// "accept lost message"
#[test]
fn accepts_lost_message() {
  let path = flow_control_path("ReliableDeliveryAcceptLost", 20);
  path.send(1, false);
  path.confirm(&path.receive(1));
  assert_eq!(path.take_requests(), vec![asked(0, 20, false), asked(1, 20, false)]);

  path.send(2, true);
  for seq_nr in 3..=4 {
    path.send(seq_nr, false);
    path.confirm(&path.receive(seq_nr));
  }

  // Skip many. The producer is asked for more only after the retry timer has fired.
  for seq_nr in 5..=20 {
    path.send(seq_nr, true);
  }
  assert!(path.demand().is_none(), "the window is used up");
  path.retry();
  assert_eq!(path.take_requests(), vec![asked(4, 14, true)]);
  // ProducerControllerImpl.scala:487-489: 21 is next, and the request leaves room for 10.
  for seq_nr in 21..=31 {
    path.send(seq_nr, true);
  }
  assert!(path.demand().is_none(), "the expanded window is used up");
  path.retry();
  for seq_nr in 32..=34 {
    path.send(seq_nr, true);
  }
  path.send(35, false);
  path.confirm(&path.receive(35));
}

// ConsumerControllerSpec.scala:565-616
// under "ConsumerController with chunked messages must"
// "collect and assemble chunks"
#[test]
fn collects_and_assembles_chunks() {
  let path = letters("ReliableDeliveryAssemble", 20);
  let replies = Inbox::<u64>::new(&path.kit);
  path.send("123");
  path.pass(1);
  assert!(path.delivery().is_none(), "all chunks are needed before the delivery");
  assert_eq!(path.take_requests(), vec![asked(0, 20, false)]);
  path.pass(2);
  path.confirm(&path.receive(3, "123"));
  assert_eq!(path.take_requests(), vec![asked(3, 22, false)]);
  assert_eq!(path.take_acks(), Vec::<u64>::new());

  path.ask("45", replies.actor_ref.clone());
  path.pass(2);
  path.confirm(&path.receive(5, "45"));
  assert_eq!((path.take_requests(), path.take_acks()), (Vec::new(), vec![5]));
  assert_eq!((replies.take(), replies.take()), (Some(5), None), "one reply, with the sequence of the last chunk");
}

// ConsumerControllerSpec.scala:618-669
// under "ConsumerController with chunked messages must"
// "send Request after half window size when many chunks"
#[test]
fn sends_request_after_half_window_size_when_many_chunks() {
  let path = letters("ReliableDeliveryManyChunks", 20);
  path.send("1234567890123456789012345");
  path.pass(1);
  assert_eq!(path.take_requests(), vec![asked(0, 20, false)]);
  path.pass(8);
  assert_eq!(path.take_requests(), Vec::new(), "9 chunks arrived");
  path.pass(1);
  assert_eq!(path.take_requests(), vec![asked(0, 30, false)]);
  path.pass(9);
  assert_eq!(path.take_requests(), Vec::new(), "19 chunks arrived");
  path.pass(1);
  assert_eq!(path.take_requests(), vec![asked(0, 40, false)]);

  // Nothing arrives for a while.
  path.retry();
  assert_eq!(path.take_requests(), vec![asked(0, 40, true)]);

  path.pass(5);
  path.confirm(&path.receive(25, "1234567890123456789012345"));
}

/// The settings of `ConsumerControllerSpec.scala:33-38`, with the longest interval of Pekko's
/// `reference.conf`.
const SPEC_SETTINGS: ConsumerControllerSettings = ConsumerControllerSettings {
  flow_control_window: 20,
  resend_interval_min: RESEND_MIN,
  resend_interval_max: Duration::from_secs(30),
  only_flow_control: false,
};
const RESEND_MIN: Duration = Duration::from_secs(1);
/// How long `expectNoMessage()` waits.
const QUIET: Duration = Duration::from_millis(100);

/// Sends the message `seq_nr` and passes it on.
fn transfer(producer: &ProducerEnd<'_>, consumer: &ConsumerEnd<'_>, seq_nr: u64) {
  producer.send(seq_nr);
  consumer.pass(&producer.sent());
}

/// A started consumer controller that has confirmed the first message.
fn after_first(ends: &Ends) -> (ProducerEnd<'_>, ConsumerEnd<'_>) {
  let (producer, consumer) = (ends.producer(NEVER), ends.consumer(SPEC_SETTINGS));
  consumer.start();
  transfer(&producer, &consumer, 1);
  consumer.confirm(&consumer.receive(1));
  assert_eq!(producer.heard(), vec![request(0, 20, false), request(1, 20, false)]);
  (producer, consumer)
}

// ConsumerControllerSpec.scala:55-67
// under "ConsumerController must"
// "resend RegisterConsumer"
#[test]
fn resends_register_consumer() {
  let ends = Ends::new("ReliableDeliveryRegister");
  let (producer, consumer) = (ends.producer(NEVER), ends.consumer(SPEC_SETTINGS));
  consumer.command(ConsumerController::register_to_producer_controller(producer.controller.clone()));
  assert_eq!(producer.heard(), vec![registration(&consumer)]);
  ends.elapse(RESEND_MIN + TICK);
  assert_eq!(producer.heard(), vec![registration(&consumer)]);
}

// ConsumerControllerSpec.scala:69-90
// under "ConsumerController must"
// "resend RegisterConsumer when changed to different ProducerController"
#[test]
fn resends_register_consumer_when_changed_to_different_producer_controller() {
  let ends = Ends::new("ReliableDeliveryRegisterChanged");
  let (first, second) = (ends.producer(NEVER), ends.producer(NEVER));
  let consumer = ends.consumer(SPEC_SETTINGS);
  consumer.start();
  consumer.command(ConsumerController::register_to_producer_controller(first.controller.clone()));
  assert_eq!(first.heard(), vec![registration(&consumer)]);
  transfer(&first, &consumer, 1);

  consumer.command(ConsumerController::register_to_producer_controller(second.controller.clone()));
  assert_eq!(second.heard(), vec![registration(&consumer)]);
  consumer.confirm(&consumer.receive(1));
  ends.elapse(RESEND_MIN + TICK);
  assert_eq!(second.heard(), vec![registration(&consumer)]);
}

// ConsumerControllerSpec.scala:92-111
// under "ConsumerController must"
// "resend initial Request"
#[test]
fn resends_initial_request() {
  let ends = Ends::new("ReliableDeliveryInitialRequest");
  let (producer, consumer) = (ends.producer(NEVER), ends.consumer(SPEC_SETTINGS));
  transfer(&producer, &consumer, 1);
  assert_eq!(producer.heard(), Vec::new(), "the message waits for Start");

  consumer.start();
  assert_eq!(producer.heard(), vec![request(0, 20, false)]);
  consumer.confirm(&consumer.receive(1));
  assert_eq!(producer.heard(), vec![request(1, 20, false)]);
  ends.elapse(RESEND_MIN + TICK);
  assert_eq!(producer.heard(), vec![request(1, 20, true)]);
}

// ConsumerControllerSpec.scala:113-147
// under "ConsumerController must"
// "send Request after half window size"
#[test]
fn sends_request_after_half_window_size() {
  let ends = Ends::new("ReliableDeliveryHalfWindow");
  let (producer, consumer) = (ends.producer(NEVER), ends.consumer(SPEC_SETTINGS));
  consumer.start();
  for seq_nr in 1..10 {
    transfer(&producer, &consumer, seq_nr);
  }
  assert_eq!(producer.heard(), vec![request(0, 20, false)]);
  for seq_nr in 1..10 {
    consumer.confirm(&consumer.receive(seq_nr));
    let expected = if seq_nr == 1 { vec![request(1, 20, false)] } else { Vec::new() };
    assert_eq!(producer.heard(), expected, "after the confirmation of {seq_nr}");
  }
  ends.elapse(QUIET);
  assert_eq!(producer.heard(), Vec::new());

  transfer(&producer, &consumer, 10);
  let tenth = consumer.receive(10);
  ends.elapse(QUIET);
  assert_eq!(producer.heard(), Vec::new(), "10 is not confirmed");
  consumer.confirm(&tenth);
  assert_eq!(producer.heard(), vec![request(10, 30, false)]);
}

// ConsumerControllerSpec.scala:149-185
// under "ConsumerController must"
// "detect lost message"
#[test]
fn detects_lost_message() {
  let ends = Ends::new("ReliableDeliveryDetectLost");
  let (producer, consumer) = after_first(&ends);
  transfer(&producer, &consumer, 2);
  consumer.confirm(&consumer.receive(2));

  for seq_nr in 3..=5 {
    producer.send(seq_nr);
  }
  let sent = producer.sent();
  assert_eq!(read_all(&sent[2..]), vec![(5, false, false)]);
  consumer.pass(&sent[2..]);
  assert_eq!(producer.heard(), vec![Heard::Resend(3)]);
  assert!(consumer.is_idle(), "5 is not delivered before 3 and 4");

  consumer.pass(&producer.sent());
  for seq_nr in 3..=5 {
    consumer.confirm(&consumer.receive(seq_nr));
  }
}

// ConsumerControllerSpec.scala:187-219
// under "ConsumerController must"
// "resend Request"
#[test]
fn resends_request() {
  let ends = Ends::new("ReliableDeliveryResendRequest");
  let (producer, consumer) = after_first(&ends);
  for seq_nr in 2..=3 {
    transfer(&producer, &consumer, seq_nr);
    consumer.confirm(&consumer.receive(seq_nr));
    assert_eq!(producer.heard(), Vec::new(), "only the timer asks again");
    ends.elapse(RESEND_MIN + TICK);
    assert_eq!(producer.heard(), vec![request(seq_nr, 20, true)]);
  }

  // The interval has grown to 1.5 seconds.
  ends.elapse(Duration::from_millis(1100));
  assert_eq!(producer.heard(), Vec::new());
  ends.elapse(Duration::from_millis(400) + TICK);
  assert_eq!(producer.heard(), vec![request(3, 20, true)]);
}

// ConsumerControllerSpec.scala:221-272
// under "ConsumerController must"
// "stash while waiting for consumer confirmation"
#[test]
fn stashes_while_waiting_for_consumer_confirmation() {
  let ends = Ends::new("ReliableDeliveryStash");
  let (producer, consumer) = after_first(&ends);
  for seq_nr in 2..=4 {
    transfer(&producer, &consumer, seq_nr);
  }
  let second = consumer.receive(2);
  ends.elapse(QUIET);
  assert!(consumer.is_idle(), "2 is not confirmed");
  consumer.confirm(&second);
  for seq_nr in 3..=4 {
    consumer.confirm(&consumer.receive(seq_nr));
  }

  for seq_nr in 5..=7 {
    producer.send(seq_nr);
  }
  let unconfirmed = producer.sent();
  assert_eq!(read_all(&unconfirmed), vec![(5, false, false), (6, false, false), (7, false, false)]);
  consumer.pass(&unconfirmed);
  // The producer controller may send unconfirmed messages again.
  consumer.pass(&unconfirmed);
  transfer(&producer, &consumer, 8);
  for seq_nr in 5..=8 {
    consumer.confirm(&consumer.receive(seq_nr));
  }
  ends.elapse(QUIET);
  assert!(consumer.is_idle(), "the copies are not delivered");
}

// ConsumerControllerSpec.scala:274-310
// under "ConsumerController must"
// "optionally ack messages"
#[test]
fn optionally_acks_messages() {
  let ends = Ends::new("ReliableDeliveryOptionalAck");
  let (producer, consumer) = (ends.producer(NEVER), ends.consumer(SPEC_SETTINGS));
  let replies = Inbox::<u64>::new(&ends.kit);
  consumer.start();
  let ask = |seq_nr| {
    producer.ask(seq_nr, &replies.actor_ref);
    consumer.pass(&producer.sent());
  };
  ask(1);
  consumer.confirm(&consumer.receive(1));
  assert_eq!(producer.heard(), vec![request(0, 20, false), request(1, 20, false)]);
  ask(2);
  consumer.confirm(&consumer.receive(2));
  assert_eq!(producer.heard(), vec![Heard::Ack(2)]);

  ask(3);
  transfer(&producer, &consumer, 4);
  ask(5);
  for (seq_nr, expected) in [(3, vec![Heard::Ack(3)]), (4, Vec::new()), (5, vec![Heard::Ack(5)])] {
    consumer.confirm(&consumer.receive(seq_nr));
    assert_eq!(producer.heard(), expected, "after the confirmation of {seq_nr}");
  }
}

// ConsumerControllerSpec.scala:350-367
// under "ConsumerController must"
// "stop ConsumerController when consumer is stopped"
#[test]
fn stops_when_consumer_is_stopped() {
  let ends = Ends::new("ReliableDeliveryConsumerStopped");
  let (_producer, consumer) = after_first(&ends);
  assert!(!consumer.has_stopped(), "the consumer runs");
  consumer.stop_destination();
  assert!(consumer.has_stopped(), "the controller stops with its consumer");
}

// ConsumerControllerSpec.scala:369-380
// under "ConsumerController must"
// "stop ConsumerController when consumer is stopped before first message"
#[test]
fn stops_when_consumer_is_stopped_before_first_message() {
  let ends = Ends::new("ReliableDeliveryConsumerStoppedEarly");
  let consumer = ends.consumer(SPEC_SETTINGS);
  consumer.start();
  assert!(!consumer.has_stopped(), "the consumer runs");
  consumer.stop_destination();
  assert!(consumer.has_stopped(), "the controller stops with its consumer");
}

// ConsumerControllerSpec.scala:382-410
// under "ConsumerController must"
// "deduplicate resend of first message"
#[test]
fn deduplicates_resend_of_first_message() {
  let ends = Ends::new("ReliableDeliveryDuplicateFirst");
  let (producer, consumer) = (ends.producer(NEVER), ends.consumer(SPEC_SETTINGS));
  consumer.start();
  producer.send(1);
  let first = producer.sent();
  consumer.pass(&first);
  assert_eq!(producer.heard(), vec![request(0, 20, false)]);
  consumer.pass(&first);
  consumer.confirm(&consumer.receive(1));
  assert_eq!(producer.heard(), vec![request(1, 20, false)]);
  consumer.pass(&first);
  ends.elapse(QUIET);
  assert!(consumer.is_idle(), "the copy is not delivered");

  // The first message of another producer controller is not a copy.
  let second = ends.producer(NEVER);
  transfer(&second, &consumer, 1);
  assert_eq!(second.heard(), vec![request(0, 20, false)]);
  consumer.confirm(&consumer.receive(1));
  assert_eq!(second.heard(), vec![request(1, 20, false)]);
}

// ConsumerControllerSpec.scala:412-438
// under "ConsumerController must"
// "request window after first"
#[test]
fn requests_window_after_first() {
  let ends = Ends::new("ReliableDeliveryWindowAfterFirst");
  let consumer = ends.consumer(SPEC_SETTINGS);
  consumer.start();
  for first in [1, 23, 7] {
    let producer = if first == 1 { ends.producer(NEVER) } else { ends.producer_after(first - 1) };
    producer.send(first);
    let sent = producer.sent();
    assert_eq!(read_all(&sent), vec![(first, true, false)]);
    consumer.pass(&sent);
    assert_eq!(producer.heard(), vec![request(0, first + 20 - 1, false)]);
    consumer.confirm(&consumer.receive(first));
  }
}

// ConsumerControllerSpec.scala:440-485
// under "ConsumerController must"
// "handle first message when waiting for lost (resending)"
#[test]
fn handles_first_message_when_waiting_for_lost() {
  let ends = Ends::new("ReliableDeliveryFirstWhileResending");
  let producer = ends.producer_after(40);
  let consumer = ends.consumer(SPEC_SETTINGS);
  for seq_nr in 41..=45 {
    producer.send(seq_nr);
  }
  let sent = producer.sent();
  let expected: Vec<_> = (41..=45).map(|seq_nr| (seq_nr, seq_nr == 41, false)).collect();
  assert_eq!(read_all(&sent), expected);
  // The messages wait for Start.
  for index in [3, 0, 4] {
    consumer.pass(&sent[index..=index]);
  }
  assert_eq!(producer.heard(), Vec::new());

  // 44 is not the first one, so everything is sent again and the waiting messages are dropped.
  consumer.start();
  assert_eq!(producer.heard(), vec![Heard::Resend(0)]);
  assert!(consumer.is_idle(), "41 was dropped");
  let resent = producer.sent();
  assert_eq!(read_all(&resent), expected);
  consumer.pass(&resent);
  assert_eq!(producer.heard(), vec![request(0, 60, false)]);

  consumer.confirm(&consumer.receive(41));
  assert_eq!(producer.heard(), vec![request(41, 60, false)]);
  for seq_nr in 42..=45 {
    consumer.confirm(&consumer.receive(seq_nr));
  }
  producer.sent();
  transfer(&producer, &consumer, 46);
  consumer.confirm(&consumer.receive(46));
}
