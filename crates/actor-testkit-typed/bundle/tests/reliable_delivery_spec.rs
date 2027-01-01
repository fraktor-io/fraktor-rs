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

//! Pekko v2.0.0 ReliableDeliverySpec, point-to-point usage with and without ask,
//! relative producer and consumer speeds, and replacement of the destination
//! and of the producer.

mod durable_work_pulling_spec;
mod reliable_delivery_ask_mbt_test;
mod reliable_delivery_chunked_mbt_test;
mod reliable_delivery_chunked_path;
mod reliable_delivery_chunked_test;
mod reliable_delivery_consumer_test;
mod reliable_delivery_durable_controller_spec;
mod reliable_delivery_durable_mbt_test;
mod reliable_delivery_durable_path;
mod reliable_delivery_durable_queue;
mod reliable_delivery_durable_queue_mbt_test;
mod reliable_delivery_durable_queue_spec;
mod reliable_delivery_failed_read_mbt_test;
mod reliable_delivery_graceful_stop_test;
mod reliable_delivery_only_flow_control_test;
mod reliable_delivery_path;
mod reliable_delivery_producer_change_mbt_test;
mod reliable_delivery_producer_test;
mod reliable_delivery_retry_interval_test;
mod reliable_delivery_retry_test;
mod reliable_delivery_threads;
mod reliable_delivery_walk;
mod reliable_delivery_window_mbt_test;
mod work_pulling_drop_test;
mod work_pulling_path;
mod work_pulling_spec;

use std::{
  cell::RefCell,
  collections::BTreeSet,
  io, mem,
  path::Path,
  rc::Rc,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  delivery::{
    Confirmed, ConsumerController, Delivery, DeliveryArgumentError, MessageWithConfirmation, ProducerController,
    RequestNext,
  },
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use reliable_delivery_retry_test::ManualClock;
use reliable_delivery_walk::mutant_copy;
use serde::Deserialize;

#[test]
fn illustrate_point_to_point_usage() {
  let mut kit = ActorTestKit::new("ReliableDelivery");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let producer = kit.spawn(ProducerController::create("p-1"));
  let consumer = kit.spawn(ConsumerController::with_window(20));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  requests.expect_no_message();
  consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  for n in 1..=42 {
    let request = requests.receive_message();
    assert_eq!(request.producer_id, "p-1");
    assert_eq!(request.current_seq_nr, n);
    assert!(request.confirmed_seq_nr < n);
    request.send_next_to.tell(n * 3);
    if n == 20 {
      requests.expect_no_message();
      let first = deliveries.receive_message();
      assert_eq!((first.seq_nr, first.message), (1, 3));
      deliveries.expect_no_message();
      first.confirm_to.tell(Confirmed);
      for i in 2..=20 {
        let delivery = deliveries.receive_message();
        assert_eq!(delivery.producer_id, "p-1");
        assert_eq!((delivery.seq_nr, delivery.message), (i, i * 3));
        delivery.confirm_to.tell(Confirmed);
      }
    } else if n > 20 {
      let delivery = deliveries.receive_message();
      assert_eq!((delivery.seq_nr, delivery.message), (n, n * 3));
      delivery.confirm_to.tell(Confirmed);
    }
  }
  kit.stop(&producer);
  kit.stop(&consumer);
  kit.shutdown_test_kit();
}

// ReliableDeliverySpec.scala L137-165: "allow replacement of destination"
#[test]
fn allows_replacement_of_destination() {
  let mut kit = ActorTestKit::new("ReliableDeliveryReplacement");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let producer = kit.spawn(ProducerController::create("p-1"));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));

  let first_end = kit.create_test_probe::<Vec<u64>>();
  let first_controller = kit.spawn(ConsumerController::with_window(20));
  let first_destination = kit.spawn(collecting_destination(first_end.actor_ref().clone(), 42));
  first_controller.tell(ConsumerController::start(first_destination));
  first_controller.tell(ConsumerController::register_to_producer_controller(producer.clone()));

  for n in 1..=42 {
    let request = requests.receive_message();
    assert_eq!((request.producer_id.as_str(), request.current_seq_nr), ("p-1", n));
    request.send_next_to.tell(n);
  }
  assert_eq!(first_end.receive_message(), (1..=42).collect::<Vec<_>>());
  first_end.expect_terminated(&first_controller);

  let second_end = kit.create_test_probe::<Vec<u64>>();
  let second_controller = kit.spawn(ConsumerController::with_window(20));
  let second_destination = kit.spawn(collecting_destination(second_end.actor_ref().clone(), 43));
  second_controller.tell(ConsumerController::start(second_destination));
  second_controller.tell(ConsumerController::register_to_producer_controller(producer.clone()));

  // The first controller acknowledged 42 when it stopped (ConsumerControllerImpl.scala L737-741).
  requests.receive_message().send_next_to.tell(43);
  assert_eq!(second_end.receive_message(), vec![43]);
  second_end.expect_terminated(&second_controller);

  kit.stop(&producer);
  kit.shutdown_test_kit();
}

// ReliableDeliverySpec.scala L167-212: "allow replacement of producer"
#[test]
fn allows_replacement_of_producer() {
  let mut kit = ActorTestKit::new("ReliableDeliveryProducerReplacement");
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let consumer = kit.spawn(ConsumerController::with_window(20));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));

  for messages in [[1, 2], [3, 4]] {
    let producer = kit.spawn(ProducerController::create("p-1"));
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    producer.tell(ProducerController::register_consumer(consumer.clone()));
    for message in messages {
      requests.receive_message().send_next_to.tell(message);
      let delivery = deliveries.receive_message();
      assert_eq!(delivery.message, message);
      delivery.confirm_to.tell(Confirmed);
    }
    kit.stop(&producer);
    requests.expect_terminated(&producer);
  }
  kit.stop(&consumer);
  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala L296-307: messages of the previous producer are
// discarded once the consumer registers to another one, and the delivery in
// flight is still confirmed to the producer that sent it.
#[test]
fn registering_to_another_producer_discards_the_messages_of_the_previous_one() {
  let mut kit = ActorTestKit::new("ReliableDeliveryProducerChange");
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let consumer = kit.spawn(ConsumerController::with_window(4));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));

  let old_requests = kit.create_test_probe::<RequestNext<u64>>();
  let old_producer = kit.spawn(ProducerController::create("old"));
  old_producer.tell(ProducerController::start(old_requests.actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(old_producer.clone()));
  for n in 1..=3 {
    old_requests.receive_message().send_next_to.tell(n);
  }
  let in_flight = deliveries.receive_message();
  assert_eq!((in_flight.producer_id.as_str(), in_flight.message), ("old", 1));

  let new_requests = kit.create_test_probe::<RequestNext<u64>>();
  let new_producer = kit.spawn(ProducerController::create("new"));
  new_producer.tell(ProducerController::start(new_requests.actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(new_producer.clone()));
  let request = new_requests.receive_message();
  in_flight.confirm_to.tell(Confirmed);
  deliveries.expect_no_message();
  request.send_next_to.tell(100);
  let delivery = deliveries.receive_message();
  assert_eq!((delivery.producer_id.as_str(), delivery.seq_nr, delivery.message), ("new", 1, 100));
  delivery.confirm_to.tell(Confirmed);

  let unused = old_requests.receive_message();
  assert_eq!(unused.current_seq_nr, 4);
  unused.send_next_to.tell(4);
  deliveries.expect_no_message();
  consumer.tell(ConsumerController::register_to_producer_controller(old_producer.clone()));
  for n in 2..=4 {
    let delivery = deliveries.receive_message();
    assert_eq!((delivery.producer_id.as_str(), delivery.message), ("old", n), "resent from the first unconfirmed");
    delivery.confirm_to.tell(Confirmed);
  }
  kit.stop(&old_producer);
  kit.stop(&new_producer);
  kit.stop(&consumer);
  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala L69-77, L383-417: the first message of a producer that the
// consumer left before it sent anything is still delivered, and nothing after it.
#[test]
fn a_new_registration_outlasts_the_first_message_of_the_previous_producer() {
  let mut kit = ActorTestKit::new("ReliableDeliveryEarlyProducerChange");
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let consumer = kit.spawn(ConsumerController::with_window(4));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  let [(old_producer, old_requests), (new_producer, new_requests)] = ["old", "new"].map(|id| {
    let producer = kit.spawn(ProducerController::create(id));
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
    (producer, requests)
  });

  for n in 1..=2 {
    old_requests.receive_message().send_next_to.tell(n);
  }
  let delivery = deliveries.receive_message();
  assert_eq!((delivery.producer_id.as_str(), delivery.message), ("old", 1));
  delivery.confirm_to.tell(Confirmed);
  deliveries.expect_no_message();
  new_requests.receive_message().send_next_to.tell(100);
  let delivery = deliveries.receive_message();
  assert_eq!((delivery.producer_id.as_str(), delivery.message), ("new", 100));
  kit.stop(&old_producer);
  kit.stop(&new_producer);
  kit.stop(&consumer);
  kit.shutdown_test_kit();
}

// ProducerControllerImpl.scala L696-711, L768: with nothing unconfirmed the
// replacement starts at the next sequence, which is marked first.
#[test]
fn replacement_after_every_message_is_confirmed_starts_at_the_next_sequence() {
  let mut kit = ActorTestKit::new("ReliableDeliveryIdleReplacement");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let producer = kit.spawn(ProducerController::create("p-1"));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));

  let first_deliveries = kit.create_test_probe::<Delivery<u64>>();
  let first_controller = kit.spawn(ConsumerController::with_window(20));
  first_controller.tell(ConsumerController::start(first_deliveries.actor_ref().clone()));
  first_controller.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  requests.receive_message().send_next_to.tell(1);
  let next = requests.receive_message();
  assert_eq!(next.current_seq_nr, 2);
  let delivery = first_deliveries.receive_message();
  assert_eq!(delivery.seq_nr, 1);
  delivery.confirm_to.tell(Confirmed);
  first_deliveries.expect_no_message();
  kit.stop(&first_controller);
  requests.expect_terminated(&first_controller);

  let second_deliveries = kit.create_test_probe::<Delivery<u64>>();
  let second_controller = kit.spawn(ConsumerController::with_window(20));
  second_controller.tell(ConsumerController::start(second_deliveries.actor_ref().clone()));
  second_controller.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  second_deliveries.expect_no_message();
  next.send_next_to.tell(2);

  let delivery = second_deliveries.receive_message();
  assert_eq!((delivery.seq_nr, delivery.message), (2, 2), "the replacement receives the next message");
  kit.stop(&producer);
  kit.stop(&second_controller);
  kit.shutdown_test_kit();
}

// ProducerControllerImpl.scala L463-522 keeps the highest requested sequence,
// so a late Request from a replaced consumer can grant demand past the new
// consumer's window. ConsumerControllerImpl.scala L296-330 still accepts the
// next expected sequence, so nothing is lost.
#[test]
fn late_request_from_replaced_consumer_keeps_delivery_in_order() {
  let mut kit = ActorTestKit::new("ReliableDeliveryLateRequest");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let producer = kit.spawn(ProducerController::create("p-1"));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));

  let old_deliveries = kit.create_test_probe::<Delivery<u64>>();
  let old_controller = kit.spawn(ConsumerController::with_window(4));
  old_controller.tell(ConsumerController::start(old_deliveries.actor_ref().clone()));
  old_controller.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  for n in 1..=4 {
    let request = requests.receive_message();
    assert_eq!(request.current_seq_nr, n);
    request.send_next_to.tell(n);
  }
  requests.expect_no_message();

  let new_deliveries = kit.create_test_probe::<Delivery<u64>>();
  let new_controller = kit.spawn(ConsumerController::with_window(4));
  new_controller.tell(ConsumerController::start(new_deliveries.actor_ref().clone()));
  new_controller.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  let mut delivery = new_deliveries.receive_message();
  assert_eq!(delivery.seq_nr, 1);

  for seq_nr in 1..=2 {
    let late = old_deliveries.receive_message();
    assert_eq!(late.seq_nr, seq_nr);
    late.confirm_to.tell(Confirmed);
  }
  let request = requests.receive_message();
  assert_eq!(
    (request.current_seq_nr, request.confirmed_seq_nr),
    (5, 2),
    "the replaced consumer's request through 6 is the highest demand"
  );
  request.send_next_to.tell(5);

  for seq_nr in 1..=5 {
    assert_eq!(delivery.seq_nr, seq_nr, "the current consumer receives every message in order");
    delivery.confirm_to.tell(Confirmed);
    if seq_nr < 5 {
      delivery = new_deliveries.receive_message();
    }
  }
  kit.stop(&producer);
  kit.stop(&old_controller);
  kit.stop(&new_controller);
  kit.shutdown_test_kit();
}

fn with_window(name: &str, size: u32, check: impl FnOnce(&TestProbe<RequestNext<u64>>, &TestProbe<Delivery<u64>>)) {
  let mut kit = ActorTestKit::new(name);
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let producer = kit.spawn(ProducerController::create("p-1"));
  let consumer = kit.spawn(ConsumerController::with_window(size));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  check(&requests, &deliveries);
  kit.stop(&producer);
  kit.stop(&consumer);
  kit.shutdown_test_kit();
}

fn send_next(requests: &TestProbe<RequestNext<u64>>, seq_nr: u64) {
  let request = requests.receive_message();
  assert_eq!(request.current_seq_nr, seq_nr, "the next request");
  request.send_next_to.tell(seq_nr);
}

fn confirm_next(deliveries: &TestProbe<Delivery<u64>>, seq_nr: u64) {
  let delivery = deliveries.receive_message();
  assert_eq!(delivery.seq_nr, seq_nr, "the next delivery");
  delivery.confirm_to.tell(Confirmed);
}

// ConsumerController.scala:217,239-245 & ProducerControllerImpl.scala:102-108:
// Window 0 is accepted without panicking; the first message is delivered, and its confirmation
// fails the consumer controller because Request requires confirmedSeqNr <= requestUpToSeqNr.
#[test]
fn a_window_of_zero_delivers_first_message_and_fails_on_confirmation() {
  let mut kit = ActorTestKit::new("ReliableDeliveryWindowOfZero");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let watcher = kit.create_test_probe::<()>();
  let producer = kit.spawn(ProducerController::create("p-1"));
  let consumer = kit.spawn(ConsumerController::with_window(0));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));

  send_next(&requests, 1);
  requests.expect_no_message();
  let delivery = deliveries.receive_message();
  assert_eq!(delivery.seq_nr, 1, "first delivery with window 0");

  LoggingTestKit::error_cause::<DeliveryArgumentError>()
    .with_message_contains("requirement failed: confirmedSeqNr [1] should be <= requestUpToSeqNr [0]")
    .expect(kit.system(), || {
      delivery.confirm_to.tell(Confirmed);
      watcher.expect_terminated(&consumer);
    });

  kit.stop(&producer);
  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala:722-734 & ProducerControllerImpl.scala:102-108:
// A replacement consumer controller with window 1 delivers unconfirmed messages past its limit,
// and its next repeated Request fails because confirmedSeqNr > requestUpToSeqNr.
#[test]
fn a_replacement_with_window_of_one_fails_repeated_request_past_window() {
  #[derive(Default)]
  struct StepClock(AtomicU64);

  impl Clock for StepClock {
    fn monotonic(&self) -> Duration {
      Duration::from_nanos(self.0.load(Ordering::Relaxed))
    }
  }

  let clock = Arc::new(StepClock::default());
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()));
  let mut kit = ActorTestKit::with_setup("ReliableDeliveryWindowOneReplacement", setup);
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let old_deliveries = kit.create_test_probe::<Delivery<u64>>();
  let new_deliveries = kit.create_test_probe::<Delivery<u64>>();
  let watcher = kit.create_test_probe::<()>();
  let producer = kit.spawn(ProducerController::create("p-1"));
  let old_consumer = kit.spawn(ConsumerController::with_window(4));
  old_consumer.tell(ConsumerController::start(old_deliveries.actor_ref().clone()));
  old_consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));

  // Send two messages and leave both unconfirmed on the old controller.
  send_next(&requests, 1);
  let first = old_deliveries.receive_message();
  assert_eq!(first.seq_nr, 1);
  send_next(&requests, 2);

  // Replace with a consumer controller whose window is 1.
  let retry_min = Duration::from_millis(100);
  let retry_max = Duration::from_millis(500);
  let new_consumer = kit.spawn(ConsumerController::with_retry_intervals(1, retry_min, retry_max));
  new_consumer.tell(ConsumerController::start(new_deliveries.actor_ref().clone()));
  new_consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));

  confirm_next(&new_deliveries, 1);
  confirm_next(&new_deliveries, 2);

  // Trigger the repeated Request timer; confirmedSeqNr (2) > requestUpToSeqNr (1).
  LoggingTestKit::error_cause::<DeliveryArgumentError>()
    .with_message_contains("requirement failed: confirmedSeqNr [2] should be <= requestUpToSeqNr [1]")
    .expect(kit.system(), || {
      let tick = Duration::from_millis(10);
      let mut remaining = Duration::from_millis(200);
      let classic = kit.system().classic();
      loop {
        while let TickOutcome::Advanced = classic.advance_scheduler_tick() {}
        if remaining.is_zero() {
          break;
        }
        clock.0.fetch_add(tick.as_nanos() as u64, Ordering::Relaxed);
        remaining = remaining.saturating_sub(tick);
      }
      watcher.expect_terminated(&new_consumer);
    });

  kit.stop(&producer);
  kit.stop(&old_consumer);
  kit.shutdown_test_kit();
}

// ProducerControllerImpl.scala L499-512: the first Request of a window of one or two raises the
// limit to the next sequence at most, which does not ask the producer again. The confirmation
// does not raise it (ConsumerControllerImpl.scala L564-584), so Pekko stops after one message.
#[test]
fn a_window_of_one_or_two_stops_after_one_message_as_in_pekko() {
  for size in [1, 2] {
    with_window("ReliableDeliverySmallWindow", size, |requests, deliveries| {
      send_next(requests, 1);
      requests.expect_no_message();
      confirm_next(deliveries, 1);
      requests.expect_no_message();
    });
  }
}

#[test]
fn a_window_of_three_keeps_delivering_one_message_at_a_time() {
  with_window("ReliableDeliveryWindowOfThree", 3, |requests, deliveries| {
    for seq_nr in 1..=9 {
      send_next(requests, seq_nr);
      confirm_next(deliveries, seq_nr);
    }
  });
}

// ConsumerControllerImpl.scala L575-576: the consumer requests `flowControlWindow / 2` more, and
// half of five is two.
#[test]
fn an_odd_window_requests_half_of_it_rounded_down() {
  with_window("ReliableDeliveryOddWindow", 5, |requests, deliveries| {
    (1..=5).for_each(|seq_nr| send_next(requests, seq_nr));
    confirm_next(deliveries, 1);
    confirm_next(deliveries, 2);
    requests.expect_no_message();
    confirm_next(deliveries, 3);
    send_next(requests, 6);
    send_next(requests, 7);
    requests.expect_no_message();
    confirm_next(deliveries, 4);
    requests.expect_no_message();
    confirm_next(deliveries, 5);
    send_next(requests, 8);
    send_next(requests, 9);
    requests.expect_no_message();
  });
}

const PRODUCER_DELAY: Duration = Duration::from_millis(20);
const CONSUMER_DELAY: Duration = Duration::from_millis(10);

// ReliableDeliverySpec.scala L125-127: "work with slow producer and fast consumer"
#[test]
fn work_with_slow_producer_and_fast_consumer() {
  test_with_delays("ReliableDeliverySlowProducer", Duration::from_millis(30), Duration::ZERO);
}

// ReliableDeliverySpec.scala L129-131: "work with fast producer and slow consumer"
#[test]
fn work_with_fast_producer_and_slow_consumer() {
  test_with_delays("ReliableDeliverySlowConsumer", Duration::ZERO, Duration::from_millis(30));
}

// ReliableDeliverySpec.scala L133-135: "work with fast producer and fast consumer"
#[test]
fn work_with_fast_producer_and_fast_consumer() {
  test_with_delays("ReliableDeliveryFastPair", Duration::ZERO, Duration::ZERO);
}

// ReliableDeliverySpec.scala L105-123: `testWithDelays`.
fn test_with_delays(name: &str, producer_delay: Duration, consumer_delay: Duration) {
  let mut kit = ActorTestKit::new(name);
  let settings = kit.test_kit_settings();
  // TestConsumer.scala L108-112 confirms after a fixed 10 ms whenever the consumer delay is
  // non-zero.
  let confirm_delay = if consumer_delay.is_zero() { Duration::ZERO } else { settings.dilated(CONSUMER_DELAY) };
  let end = kit.create_test_probe::<Collected>();
  let violations = kit.create_test_probe::<String>();
  let consumer = kit.spawn(ConsumerController::with_window(20));
  kit.spawn(test_consumer(
    confirm_delay,
    42,
    end.actor_ref().clone(),
    violations.actor_ref().clone(),
    consumer.clone(),
  ));
  let producer_controller = kit.spawn(ProducerController::create("p-1"));
  let producer = kit.spawn(test_producer(
    settings.dilated(producer_delay),
    violations.actor_ref().clone(),
    producer_controller.clone(),
  ));
  consumer.tell(ConsumerController::register_to_producer_controller(producer_controller.clone()));

  let collected = end.receive_message_within(Duration::from_secs(5));
  assert_eq!(collected, Collected { producer_ids: BTreeSet::from(["p-1".to_owned()]), message_count: 42 });
  violations.expect_no_message();

  kit.stop(&producer);
  kit.stop(&producer_controller);
  kit.stop(&consumer);
  kit.shutdown_test_kit();
}

// ReliableDeliverySpec.scala L74-103: "illustrate point-to-point usage with ask"
#[test]
fn illustrate_point_to_point_usage_with_ask() {
  let mut kit = ActorTestKit::new("ReliableDeliveryAsk");
  let settings = kit.test_kit_settings();
  let end = kit.create_test_probe::<Collected>();
  let replies = kit.create_test_probe::<u64>();
  let violations = kit.create_test_probe::<String>();
  let consumer = kit.spawn(ConsumerController::with_window(20));
  kit.spawn(test_consumer(
    settings.dilated(CONSUMER_DELAY),
    42,
    end.actor_ref().clone(),
    violations.actor_ref().clone(),
    consumer.clone(),
  ));
  let producer_controller = kit.spawn(ProducerController::create("p-1"));
  let producer = kit.spawn(test_producer_with_ask(
    settings.dilated(PRODUCER_DELAY),
    settings.dilated(Duration::from_secs(10)),
    replies.actor_ref().clone(),
    violations.actor_ref().clone(),
    producer_controller.clone(),
  ));
  consumer.tell(ConsumerController::register_to_producer_controller(producer_controller.clone()));

  let message_count = end.receive_message_within(Duration::from_secs(5)).message_count;
  let replied: BTreeSet<u64> =
    replies.receive_messages_within(message_count, Duration::from_secs(5)).into_iter().collect();
  assert_eq!(replied, (1..=42).collect::<BTreeSet<_>>(), "every confirmed sequence is replied to");
  violations.expect_no_message();

  kit.stop(&producer);
  kit.stop(&producer_controller);
  kit.stop(&consumer);
  kit.shutdown_test_kit();
}

#[derive(Clone, Debug)]
enum TestProducerWithAskCommand {
  RequestNext(ActorRef<MessageWithConfirmation<u64>>),
  Tick,
  Confirmed(u64),
  AskTimeout,
}

// TestProducerWithAsk.scala L37-98: asks on each tick and forwards every
// confirmed sequence number to `replies`.
fn test_producer_with_ask(
  delay: Duration,
  ask_timeout: Duration,
  replies: ActorRef<u64>,
  violations: ActorRef<String>,
  controller: ActorRef<ProducerController<u64>>,
) -> Behavior<TestProducerWithAskCommand> {
  Behaviors::setup(move |ctx| {
    let request_next =
      ctx.message_adapter(|request: RequestNext<u64>| TestProducerWithAskCommand::RequestNext(request.ask_next_to));
    controller.tell(ProducerController::start(request_next));
    let (replies, violations) = (replies.clone(), violations.clone());
    Behaviors::with_timers(move |timers| {
      timers
        .start_timer_with_fixed_delay("tick", TestProducerWithAskCommand::Tick, delay)
        .expect("the scheduler takes the timer");
      asking_producer(0, None, ask_timeout, replies.clone(), violations.clone())
    })
  })
}

fn asking_producer(
  n: u64,
  send_to: Option<ActorRef<MessageWithConfirmation<u64>>>,
  ask_timeout: Duration,
  replies: ActorRef<u64>,
  violations: ActorRef<String>,
) -> Behavior<TestProducerWithAskCommand> {
  Behaviors::receive(move |ctx, command| match command {
    | TestProducerWithAskCommand::Tick => match &send_to {
      | Some(send_to) => {
        ctx.ask(
          send_to,
          ask_timeout,
          move |reply_to| MessageWithConfirmation { message: n, reply_to },
          |reply| match reply {
            | Ok(seq_nr) => TestProducerWithAskCommand::Confirmed(seq_nr),
            | Err(_) => TestProducerWithAskCommand::AskTimeout,
          },
        );
        asking_producer(n, None, ask_timeout, replies.clone(), violations.clone())
      },
      | None => Behaviors::same(),
    },
    | TestProducerWithAskCommand::RequestNext(next) => {
      if send_to.is_some() {
        violations.tell(format!("unexpected RequestNext before sending {n}"));
        Behaviors::same()
      } else {
        asking_producer(n + 1, Some(next), ask_timeout, replies.clone(), violations.clone())
      }
    },
    | TestProducerWithAskCommand::Confirmed(seq_nr) => {
      replies.tell(seq_nr);
      Behaviors::same()
    },
    | TestProducerWithAskCommand::AskTimeout => {
      violations.tell(format!("ask timed out after sending {n}"));
      Behaviors::same()
    },
  })
}

#[derive(Clone, Debug)]
enum TestProducerCommand {
  RequestNext(ActorRef<u64>),
  Tick,
}

// TestProducer.scala L31-86: a timer-paced producer, or one that answers every
// request at once when the delay is zero.
fn test_producer(
  delay: Duration,
  violations: ActorRef<String>,
  controller: ActorRef<ProducerController<u64>>,
) -> Behavior<TestProducerCommand> {
  Behaviors::setup(move |ctx| {
    let request_next =
      ctx.message_adapter(|request: RequestNext<u64>| TestProducerCommand::RequestNext(request.send_next_to));
    controller.tell(ProducerController::start(request_next));
    if delay.is_zero() {
      producer_without_delay(1)
    } else {
      let violations = violations.clone();
      Behaviors::with_timers(move |timers| {
        timers
          .start_timer_with_fixed_delay("tick", TestProducerCommand::Tick, delay)
          .expect("the scheduler takes the timer");
        producer_idle(0, violations.clone())
      })
    }
  })
}

fn producer_idle(n: u64, violations: ActorRef<String>) -> Behavior<TestProducerCommand> {
  Behaviors::receive_message(move |command| match command {
    | TestProducerCommand::Tick => Behaviors::same(),
    | TestProducerCommand::RequestNext(send_to) => producer_active(n + 1, send_to, violations.clone()),
  })
}

fn producer_active(n: u64, send_to: ActorRef<u64>, violations: ActorRef<String>) -> Behavior<TestProducerCommand> {
  Behaviors::receive_message(move |command| match command {
    | TestProducerCommand::Tick => {
      send_to.tell(n);
      producer_idle(n, violations.clone())
    },
    | TestProducerCommand::RequestNext(_) => {
      violations.tell(format!("unexpected RequestNext before sending {n}"));
      Behaviors::same()
    },
  })
}

fn producer_without_delay(n: u64) -> Behavior<TestProducerCommand> {
  Behaviors::receive_message(move |command| match command {
    | TestProducerCommand::RequestNext(send_to) => {
      send_to.tell(n);
      producer_without_delay(n + 1)
    },
    | TestProducerCommand::Tick => Behaviors::unhandled(),
  })
}

#[derive(Debug, PartialEq, Eq)]
struct Collected {
  producer_ids: BTreeSet<String>,
  message_count: usize,
}

#[derive(Clone, Debug)]
enum TestConsumerCommand {
  JobDelivery(Delivery<u64>),
  SomeAsyncJob(Delivery<u64>),
}

// TestConsumer.scala L75-131: confirms each delivery asynchronously, after
// `confirm_delay` when it is non-zero, and stops at `end_seq_nr`.
fn test_consumer(
  confirm_delay: Duration,
  end_seq_nr: u64,
  end: ActorRef<Collected>,
  violations: ActorRef<String>,
  controller: ActorRef<ConsumerController<u64>>,
) -> Behavior<TestConsumerCommand> {
  Behaviors::setup(move |ctx| {
    let deliver_to = ctx.message_adapter(TestConsumerCommand::JobDelivery);
    controller.tell(ConsumerController::start(deliver_to));
    consumer_active(confirm_delay, end_seq_nr, end.clone(), violations.clone(), BTreeSet::new(), 0)
  })
}

fn consumer_active(
  confirm_delay: Duration,
  end_seq_nr: u64,
  end: ActorRef<Collected>,
  violations: ActorRef<String>,
  processed: BTreeSet<(String, u64)>,
  message_count: usize,
) -> Behavior<TestConsumerCommand> {
  Behaviors::receive(move |ctx, command| match command {
    | TestConsumerCommand::JobDelivery(delivery) => {
      let job = TestConsumerCommand::SomeAsyncJob(delivery);
      if confirm_delay.is_zero() {
        ctx.self_ref().tell(job);
      } else {
        let self_ref = ctx.self_ref();
        ctx.schedule_once(confirm_delay, &self_ref, job);
      }
      Behaviors::same()
    },
    | TestConsumerCommand::SomeAsyncJob(delivery) => {
      let key = (delivery.producer_id.clone(), delivery.seq_nr);
      let mut processed = processed.clone();
      if delivery.seq_nr == 1 {
        processed.retain(|(producer_id, _)| *producer_id != delivery.producer_id);
      }
      if processed.contains(&key) {
        violations.tell(format!("received duplicate {key:?}"));
      }
      delivery.confirm_to.tell(Confirmed);
      if delivery.seq_nr >= end_seq_nr {
        let producer_ids = processed.iter().map(|(producer_id, _)| producer_id.clone()).collect();
        end.tell(Collected { producer_ids, message_count: message_count + 1 });
        Behaviors::stopped()
      } else {
        processed.insert(key);
        consumer_active(confirm_delay, end_seq_nr, end.clone(), violations.clone(), processed, message_count + 1)
      }
    },
  })
}

fn collecting_destination(end: ActorRef<Vec<u64>>, end_seq: u64) -> Behavior<Delivery<u64>> {
  let seen = Arc::new(Mutex::new(Vec::new()));
  Behaviors::receive_message(move |delivery: Delivery<u64>| {
    assert_eq!(delivery.message, delivery.seq_nr);
    delivery.confirm_to.tell(Confirmed);
    let mut seq_nrs = seen.lock().expect("destination sequence log");
    seq_nrs.push(delivery.seq_nr);
    let done = delivery.seq_nr == end_seq;
    if done {
      end.tell(seq_nrs.clone());
    }
    drop(seq_nrs);
    if done {
      Behaviors::stopped()
    } else {
      Behaviors::same()
    }
  })
}

const SPEC: &str = "../../actor-typed/kernel/specs/impl/typed_delivery_impl.qnt";

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  requested: u64,
  acknowledged: u64,
  delivered: u64,
}

#[derive(Debug, Deserialize)]
#[serde(from = "Observation")]
struct Snapshot {
  state: Observation,
  runtime: Option<(String, Mismatch)>,
}

type Mismatch = Rc<RefCell<Option<Divergence>>>;

impl From<Observation> for Snapshot {
  fn from(state: Observation) -> Self {
    Self { state, runtime: None }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  model: u64,
  actual: u64,
  /// Demand of the model and of the controllers when they differ: the sequence requested from the
  /// producer, and the confirmation in that request.
  demand: Option<((u64, u64), (u64, u64))>,
}

impl PartialEq for Snapshot {
  fn eq(&self, other: &Self) -> bool {
    if self.state == other.state {
      return true;
    }
    let (model, actual) = if self.runtime.is_some() { (other, self) } else { (self, other) };
    if let Some((action, mismatch)) = &actual.runtime {
      let demand = |snapshot: &Self| (snapshot.state.requested, snapshot.state.acknowledged);
      let demands = (demand(model), demand(actual));
      mismatch.borrow_mut().get_or_insert(Divergence {
        action: action.clone(),
        model: model.state.delivered,
        actual: actual.state.delivered,
        demand: (demands.0 != demands.1).then_some(demands),
      });
    }
    false
  }
}

struct Session {
  kit: ActorTestKit,
  producer: ActorRef<ProducerController<u64>>,
  consumer: ActorRef<ConsumerController<u64>>,
  requests: TestProbe<RequestNext<u64>>,
  deliveries: TestProbe<Delivery<u64>>,
  retired: Vec<TestProbe<Delivery<u64>>>,
  request: Option<RequestNext<u64>>,
  delivery: Option<Delivery<u64>>,
  stale: Option<(Delivery<u64>, u64)>,
  sent: u64,
  confirmed: u64,
  acknowledged: u64,
  advertised: u64,
  first: u64,
  limit: u64,
  window: u64,
  fresh: bool,
}

impl Session {
  fn register() -> Self {
    // The model runs no timer. On a real clock the consumer repeats its Request after 2 s idle.
    let (kit, _) = ManualClock::kit("DeliveryReplay");
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    let deliveries = kit.create_test_probe::<Delivery<u64>>();
    let producer = kit.spawn(ProducerController::create("mbt"));
    let consumer = kit.spawn(ConsumerController::with_window(4));
    consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    let request = Some(requests.receive_message());
    Self {
      kit,
      producer,
      consumer,
      requests,
      deliveries,
      retired: Vec::new(),
      request,
      delivery: None,
      stale: None,
      sent: 0,
      confirmed: 0,
      acknowledged: 0,
      advertised: 0,
      first: 1,
      limit: 1,
      window: 0,
      fresh: true,
    }
  }

  fn observe_request(&mut self) {
    let request = self.requests.receive_message();
    self.acknowledged = request.confirmed_seq_nr;
    self.request = Some(request);
  }

  /// Applies the limit of a Request and tells whether the producer is asked again.
  fn raise(&mut self, through: u64) -> bool {
    let renewed = self.request.is_none() && through > self.limit && through > self.sent + 1;
    self.limit = self.limit.max(through);
    renewed
  }

  fn observe_renewal(&mut self, expected: bool) {
    if expected {
      self.observe_request();
    } else {
      self.requests.expect_no_message();
    }
  }

  fn send(&mut self) {
    let request = self.request.take().expect("send requires demand");
    self.sent += 1;
    let mut expected = self.sent < self.limit;
    let opens = self.fresh && self.sent == self.first;
    let accepted = opens || !self.fresh;
    if opens {
      self.window = self.first + 3;
      expected |= self.raise(self.window);
      self.fresh = false;
    }
    request.send_next_to.tell(self.sent);
    if self.delivery.is_none() && accepted {
      self.delivery = Some(self.deliveries.receive_message());
    } else {
      self.deliveries.expect_no_message();
    }
    self.observe_renewal(expected);
  }

  fn confirm(&mut self) {
    let delivery = self.delivery.take().expect("confirm requires delivery");
    delivery.confirm_to.tell(Confirmed);
    self.confirmed = delivery.seq_nr;
    let n = self.confirmed;
    let extend = self.window.checked_sub(n) == Some(2);
    if n == self.first || extend {
      self.advertised = self.advertised.max(n);
    }
    let expected = if extend {
      self.window += 2;
      self.raise(self.window)
    } else {
      false
    };
    if n < self.sent {
      self.delivery = Some(self.deliveries.receive_message());
    } else {
      self.deliveries.expect_no_message();
    }
    self.observe_renewal(expected);
  }

  fn restart(&mut self) {
    let (first, window) = (self.first, self.window);
    self.stale = self.delivery.take().and_then(|held| {
      if held.seq_nr == first {
        Some((held, window))
      } else if window.checked_sub(held.seq_nr) == Some(2) {
        Some((held, window + 2))
      } else {
        None
      }
    });
    self.replace();
  }

  /// The consumer stops and acknowledges its last confirmation before it is replaced.
  fn stop(&mut self) {
    self.kit.stop(&self.consumer);
    self.stale = None;
    self.delivery = None;
    self.advertised = self.advertised.max(self.confirmed);
    self.replace();
  }

  fn replace(&mut self) {
    let resend = self.sent > self.advertised;
    self.confirmed = self.advertised;
    let expected = if resend {
      self.first = self.advertised + 1;
      self.window = self.advertised + 4;
      self.raise(self.window)
    } else {
      self.first = self.sent + 1;
      false
    };
    self.fresh = !resend;
    let deliveries = self.kit.create_test_probe::<Delivery<u64>>();
    let consumer = self.kit.spawn(ConsumerController::with_window(4));
    consumer.tell(ConsumerController::register_to_producer_controller(self.producer.clone()));
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    self.consumer = consumer;
    let old_deliveries = mem::replace(&mut self.deliveries, deliveries);
    self.retired.push(old_deliveries);
    if resend {
      self.delivery = Some(self.deliveries.receive_message());
    } else {
      self.deliveries.expect_no_message();
    }
    self.observe_renewal(expected);
  }

  /// The destination starts again and receives the delivery in flight again.
  fn start(&mut self) {
    let deliveries = self.kit.create_test_probe::<Delivery<u64>>();
    self.consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    self.delivery = Some(deliveries.receive_message());
    self.retired.push(mem::replace(&mut self.deliveries, deliveries));
    self.requests.expect_no_message();
  }

  fn replaced(&mut self) {
    let (held, through) = self.stale.take().expect("replaced consumer holds a delivery");
    held.confirm_to.tell(Confirmed);
    self.advertised = self.advertised.max(held.seq_nr);
    let expected = self.raise(through);
    self.observe_renewal(expected);
  }
}

impl Drop for Session {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

#[derive(Default)]
struct Replay {
  session: Option<Session>,
  action: String,
  mismatch: Mismatch,
}

impl ReplayDriver for Replay {
  type State = Snapshot;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.action.clear();
    self.action.push_str(step.action_taken());
    match step.action_taken() {
      | "init" => self.session = Some(Session::register()),
      | "send" => self.session.as_mut().expect("init before send").send(),
      | "confirm" => self.session.as_mut().expect("init before confirm").confirm(),
      | "restart" => self.session.as_mut().expect("init before restart").restart(),
      | "stop" => self.session.as_mut().expect("init before stop").stop(),
      | "start" => self.session.as_mut().expect("init before start").start(),
      | "replaced" => self.session.as_mut().expect("init before replaced").replaced(),
      | action => return Err(io::Error::other(format!("unknown delivery action {action}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Snapshot;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Snapshot {
  fn from_driver(driver: &Replay) -> Result<Self> {
    let session = driver.session.as_ref().expect("initialized delivery controllers");
    let delivered = session.delivery.as_ref().map_or(0, |delivery| {
      assert_eq!(delivery.message, delivery.seq_nr, "payload of delivered sequence");
      delivery.seq_nr
    });
    let state = Observation {
      requested: session.request.as_ref().map_or(0, |r| r.current_seq_nr),
      acknowledged: session.acknowledged,
      delivered,
    };
    Ok(Self { state, runtime: Some((driver.action.clone(), Rc::clone(&driver.mismatch))) })
  }
}

fn run_mbt(
  test_name: &str,
  cache_entry: &str,
  spec: &str,
  step: &str,
  seed: &str,
  steps: usize,
  driver: Replay,
) -> Result {
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    return ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), cache_entry, driver);
  }
  let gen_config = RunConfig {
    spec: spec.to_owned(),
    main: None,
    init: None,
    step: Some(step.to_owned()),
    max_samples: Some(1),
    max_steps: Some(steps),
    seed: seed.to_owned(),
  };
  let config = Config { test_name: test_name.to_owned(), gen_config };
  run_test(driver, config)
}

#[expect(
  clippy::too_many_arguments,
  reason = "test helper forwards Quint replay parameters plus deterministic cache mutant name"
)]
fn assert_rejects_mutants(
  mutant_name: &str,
  spec: &str,
  step: &str,
  from: &str,
  to: &str,
  seed: &str,
  steps: usize,
  driver: Replay,
) -> Result {
  let cache_entry = format!("typed_delivery_impl/mutant/{mutant_name}");
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    return ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &cache_entry, driver);
  }
  let copy = mutant_copy(spec, from, to);
  run_mbt(
    "typed_delivery_mutant",
    &cache_entry,
    copy.path().to_str().expect("UTF-8 mutant path"),
    step,
    seed,
    steps,
    driver,
  )
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn delivery_matches_quint() {
  run_mbt(
    "typed_delivery",
    "typed_delivery_impl/replacementStep_0x5f0",
    SPEC,
    "replacementStep",
    "0x5f0",
    20,
    Replay::default(),
  )
  .expect("idle restarts and late requests follow the trace");
  run_mbt(
    "typed_delivery",
    "typed_delivery_impl/replacementStep_0x5d2",
    SPEC,
    "replacementStep",
    "0x5d2",
    20,
    Replay::default(),
  )
  .expect("sequences past the current window follow the trace");
  run_mbt("typed_delivery", "typed_delivery_impl/init", SPEC, "step", "0x191", 20, Replay::default())
    .expect("consumers that start again or stop follow the trace");
}

fn assert_mutant_diverges(
  mutant_name: &str,
  step: &str,
  from: &str,
  to: &str,
  seed: &str,
  steps: usize,
  expected: Divergence,
) {
  let driver = Replay::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error = assert_rejects_mutants(mutant_name, SPEC, step, from, to, seed, steps, driver)
    .expect_err("the replay rejects the mutant");
  let detail = format!("{error:#}");
  assert!(
    detail.contains("State invariant failed") || detail.contains("state invariant failed"),
    "{} state divergence: {detail}",
    expected.action
  );
  assert_eq!(mismatch.take(), Some(expected), "the replay names the diverging step");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_skipped_delivery() {
  assert_mutant_diverges(
    "skipped_delivery",
    "replacementStep",
    "if (n < received) n + 1",
    "if (n < received) n + 2",
    "0x431",
    4,
    Divergence { action: "confirm".into(), model: 3, actual: 2, demand: None },
  );
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_missing_restart_delivery() {
  assert_mutant_diverges(
    "missing_restart_delivery",
    "replacementStep",
    "if (resend) reported + 1 else 0",
    "if (resend) delivered else 0",
    "0x4b6",
    7,
    Divergence { action: "restart".into(), model: 0, actual: 3, demand: None },
  );
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_idle_restart_without_first() {
  assert_mutant_diverges(
    "idle_restart_without_first",
    "replacementStep",
    "else sent + 1,",
    "else first,",
    "0x433",
    4,
    Divergence { action: "send".into(), model: 0, actual: 2, demand: None },
  );
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_ignored_late_request() {
  assert_mutant_diverges(
    "ignored_late_request",
    "replacementStep",
    "max(limit, staleThrough)",
    "limit",
    "0x61c",
    8,
    Divergence { action: "replaced".into(), model: 3, actual: 3, demand: Some(((0, 1), (5, 2))) },
  );
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_dropped_sequence_past_the_window() {
  assert_mutant_diverges(
    "dropped_sequence_past_the_window",
    "replacementStep",
    "val accepted = opens or not(fresh)",
    "val accepted = opens or (not(fresh) and seq <= window)",
    "0x9fa",
    14,
    Divergence { action: "confirm".into(), model: 0, actual: 6, demand: None },
  );
}

// ConsumerControllerImpl.scala L635-637: the delivery in flight comes again.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_delivery_lost_when_the_consumer_starts_again() {
  assert_mutant_diverges(
    "delivery_lost_when_consumer_starts_again",
    "step",
    "delivered' = delivered,\n    sent'",
    "delivered' = 0,\n    sent'",
    "0x5",
    2,
    Divergence { action: "start".into(), model: 0, actual: 1, demand: None },
  );
}

// ConsumerControllerImpl.scala L737-741: a consumer that stops acknowledges its last
// confirmation, so its replacement does not receive a confirmed message again.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_stop_without_the_last_confirmation() {
  assert_mutant_diverges(
    "stop_without_the_last_confirmation",
    "step",
    "replace(max(advertised, confirmed), 0, 0)",
    "replace(advertised, 0, 0)",
    "0x13",
    14,
    Divergence { action: "stop".into(), model: 3, actual: 0, demand: None },
  );
}

// ProducerControllerImpl.scala L499-512: a Request that leaves room for the next message
// only does not ask the producer again.
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_request_without_room_for_two() {
  assert_mutant_diverges(
    "request_without_room_for_two",
    "step",
    "after > before and after > last + 1",
    "after > before and after > last",
    "0x9",
    11,
    Divergence { action: "restart".into(), model: 2, actual: 2, demand: Some(((5, 0), (0, 0))) },
  );
}
