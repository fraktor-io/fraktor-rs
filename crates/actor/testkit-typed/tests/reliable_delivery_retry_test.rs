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

//! Ported Pekko v2.0.0 Reliable Delivery retry, gap detection, bounded stash,
//! initial single-message send, and late-confirmation preservation specs and
//! `quint-connect` MBT replays (#2394, #2795).

use std::{
  cell::RefCell,
  fmt::Debug,
  fs, io, mem,
  path::Path,
  rc::Rc,
  result::Result as StdResult,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    mpsc::{self, Receiver, RecvTimeoutError},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef as ClassicActorRef,
    error::IllegalArgumentException,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  adapter::classic::ClassicActorRefOps,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal, SupervisorStrategy},
  context::ActorContext,
  delivery::{Confirmed, ConsumerController, Delivery, MessageWithConfirmation, ProducerController, RequestNext},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestKitSettings,
};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

/// Its walks reroute the path before and after the rest of a full resend arrives.
const SEED: &str = "0x672795";
const SPEC: &str = "../typed/specs/interface/typed_delivery_retry_contract.qnt";
const SCHEDULER_TICK: Duration = Duration::from_millis(10);
const RESEND_FIRST: Duration = Duration::from_millis(100);
const RETRY_MIN: Duration = Duration::from_millis(100);
const RETRY_MAX: Duration = Duration::from_millis(500);

/// A clock that stands still until [`Self::elapse`] moves it, so that no timer fires during the
/// real time that a probe waits.
#[derive(Default)]
pub(super) struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::Relaxed))
  }
}

impl ManualClock {
  pub(super) fn kit(name: &str) -> (ActorTestKit, Arc<Self>) {
    let clock = Arc::new(Self::default());
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()));
    (ActorTestKit::with_setup(name, setup), clock)
  }

  pub(super) fn elapse(&self, kit: &ActorTestKit, mut remaining: Duration) {
    let system = kit.system().classic();
    loop {
      while let TickOutcome::Advanced = system.advance_scheduler_tick() {}
      if remaining.is_zero() {
        break;
      }
      self.0.fetch_add(SCHEDULER_TICK.as_nanos() as u64, Ordering::Relaxed);
      remaining = remaining.saturating_sub(SCHEDULER_TICK);
    }
  }
}

pub(super) struct DebugFilter<F>(pub(super) F);

impl<M, F> BehaviorInterceptor<M> for DebugFilter<F>
where
  M: Debug + Send + 'static,
  F: Fn(&str) -> bool + Send + Sync + 'static,
{
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<M>,
    message: M,
    target: &ReceiveTarget<'_, M>,
  ) -> StdResult<PartialReceive<M>, ActorError> {
    let rendered = format!("{message:?}");
    if !(self.0)(&rendered) {
      return Ok(PartialReceive::Handled(Behaviors::same()));
    }
    target.apply(ctx, message)
  }
}

/// Spawns a forwarding proxy for `target` that drops messages whenever
/// `drop_next` is true (resetting it to false on each drop) and optionally
/// signals `dropped` on each dropped message.
fn spawn_drop_proxy_signaling<M: Clone + Send + Sync + 'static>(
  kit: &ActorTestKit,
  target: ActorRef<M>,
  drop_next: Arc<AtomicBool>,
  dropped: Option<ActorRef<()>>,
) -> ActorRef<M> {
  kit.spawn(Behaviors::receive_message(move |msg: M| {
    if drop_next.swap(false, Ordering::SeqCst) {
      if let Some(signal) = &dropped {
        signal.tell(());
      }
      return Behaviors::same();
    }
    target.tell(msg);
    Behaviors::same()
  }))
}

/// Spawns a forwarding proxy for `target` that drops messages whenever
/// `drop_next` is true (resetting it to false on each drop).
fn spawn_drop_proxy<M: Clone + Send + Sync + 'static>(
  kit: &ActorTestKit,
  target: ActorRef<M>,
  drop_next: Arc<AtomicBool>,
) -> ActorRef<M> {
  spawn_drop_proxy_signaling(kit, target, drop_next, None)
}

/// Spawns a forwarding proxy that drops messages whose 1-based arrival count
/// is in `drop_indices`, and counts total forwarded messages.
fn spawn_counting_proxy<M: Clone + Send + Sync + 'static>(
  kit: &ActorTestKit,
  target: ActorRef<M>,
  drop_indices: Vec<usize>,
  forwarded: Arc<AtomicUsize>,
) -> ActorRef<M> {
  let seen = Arc::new(AtomicUsize::new(0));
  kit.spawn(Behaviors::receive_message(move |msg: M| {
    let idx = seen.fetch_add(1, Ordering::SeqCst) + 1;
    if drop_indices.contains(&idx) {
      return Behaviors::same();
    }
    forwarded.fetch_add(1, Ordering::SeqCst);
    target.tell(msg);
    Behaviors::same()
  }))
}

// ProducerControllerImpl.scala:422,674-684: when the first message is lost,
// ResendFirst timer resends it until confirmed.
#[test]
fn recovers_lost_first_message_via_resend_first_timer() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryLostFirst");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  let drop_next = Arc::new(AtomicBool::new(true));
  let proxy = spawn_drop_proxy(&kit, consumer.clone(), Arc::clone(&drop_next));

  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(proxy));

  requests.receive_message().send_next_to.tell(10);
  deliveries.expect_no_message_within(Duration::ZERO);

  clock.elapse(&kit, RESEND_FIRST + SCHEDULER_TICK);
  let first = deliveries.receive_message();
  assert_eq!((first.seq_nr, first.message), (1, 10));
  first.confirm_to.tell(Confirmed);

  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala:317-332,432-469: losing a middle message
// causes a gap when the following message arrives; consumer sends Resend(expected).
#[test]
fn recovers_lost_middle_message_via_gap_detection_and_resend() {
  let (mut kit, _clock) = ManualClock::kit("ReliableDeliveryGapResend");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  let forwarded = Arc::new(AtomicUsize::new(0));
  // Drop the 2nd sequenced message (seq_nr = 2), let 1 and 3 through.
  let proxy = spawn_counting_proxy(&kit, consumer.clone(), vec![2], Arc::clone(&forwarded));

  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(proxy));

  requests.receive_message().send_next_to.tell(10);
  let d1 = deliveries.receive_message();
  assert_eq!((d1.seq_nr, d1.message), (1, 10));
  d1.confirm_to.tell(Confirmed);

  // Send 2 (dropped by proxy) and 3 (arrives -> triggers gap -> Resend(2)).
  requests.receive_message().send_next_to.tell(20);
  requests.receive_message().send_next_to.tell(30);

  let d2 = deliveries.receive_message();
  assert_eq!((d2.seq_nr, d2.message), (2, 20));
  d2.confirm_to.tell(Confirmed);

  let d3 = deliveries.receive_message();
  assert_eq!((d3.seq_nr, d3.message), (3, 30));
  d3.confirm_to.tell(Confirmed);

  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala:656-665,722-738 & ProducerControllerImpl.scala:481-484:
// when the last message is lost and nothing follows, consumer Retry timer sends
// Request(via_timeout = true) and producer resends unconfirmed messages.
#[test]
fn recovers_lost_last_message_via_consumer_retry_timer() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryLostLast");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  let drop_next = Arc::new(AtomicBool::new(false));
  let proxy = spawn_drop_proxy(&kit, consumer.clone(), Arc::clone(&drop_next));

  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(proxy));

  requests.receive_message().send_next_to.tell(10);
  let d1 = deliveries.receive_message();
  assert_eq!(d1.seq_nr, 1);
  d1.confirm_to.tell(Confirmed);

  // Drop message 2 and send nothing after it.
  drop_next.store(true, Ordering::SeqCst);
  requests.receive_message().send_next_to.tell(20);
  deliveries.expect_no_message_within(Duration::ZERO);

  // Advance clock so consumer Retry timer fires Request(via_timeout = true).
  clock.elapse(&kit, RETRY_MIN + SCHEDULER_TICK);
  let d2 = deliveries.receive_message();
  assert_eq!((d2.seq_nr, d2.message), (2, 20));
  d2.confirm_to.tell(Confirmed);

  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala:656-665,683-695: when RegisterConsumer is lost,
// consumer Retry timer resends RegisterConsumer until producer sends first message.
#[test]
fn recovers_lost_register_consumer_via_consumer_retry_timer() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryLostRegister");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  let dropped = kit.create_test_probe::<()>();
  let dropped_ref = dropped.actor_ref().clone();
  let drop_next = Arc::new(AtomicBool::new(true));
  let producer_for_proxy = producer.clone();
  let producer_proxy = kit.spawn(Behaviors::receive_message(move |msg: ProducerController<u64>| {
    if drop_next.swap(false, Ordering::SeqCst) {
      dropped_ref.tell(());
      return Behaviors::same();
    }
    producer_for_proxy.tell(msg);
    Behaviors::same()
  }));

  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  // First RegisterConsumer is dropped by producer_proxy.
  consumer.tell(ConsumerController::register_to_producer_controller(producer_proxy));
  dropped.receive_message();
  requests.expect_no_message_within(Duration::ZERO);

  // Advance clock so consumer Retry timer resends RegisterConsumer.
  clock.elapse(&kit, RETRY_MIN + SCHEDULER_TICK);
  requests.receive_message().send_next_to.tell(10);
  let d1 = deliveries.receive_message();
  assert_eq!((d1.seq_nr, d1.message), (1, 10));
  d1.confirm_to.tell(Confirmed);

  kit.shutdown_test_kit();
}

// ProducerControllerImpl.scala:481-484,696-712: a newly registered consumer
// receives only the first unconfirmed message until it confirms that message.
#[test]
fn new_registration_sends_only_first_unconfirmed_until_confirmed() {
  let (mut kit, _clock) = ManualClock::kit("ReliableDeliveryInitialSingleSend");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let first_deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let first_consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  first_consumer.tell(ConsumerController::start(first_deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(first_consumer));

  // Send 1, 2, 3 without confirming 1.
  requests.receive_message().send_next_to.tell(10);
  first_deliveries.receive_message();
  requests.receive_message().send_next_to.tell(20);
  requests.receive_message().send_next_to.tell(30);

  // Register a replacement consumer behind a counting proxy.
  let second_deliveries = kit.create_test_probe::<Delivery<u64>>();
  let second_consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  second_consumer.tell(ConsumerController::start(second_deliveries.actor_ref().clone()));
  let forwarded = Arc::new(AtomicUsize::new(0));
  let proxy = spawn_counting_proxy(&kit, second_consumer, vec![], Arc::clone(&forwarded));
  producer.tell(ProducerController::register_consumer(proxy));

  // Only the first unconfirmed message (seq_nr = 1) is sent before confirmation.
  let d1 = second_deliveries.receive_message();
  assert_eq!((d1.seq_nr, d1.message), (1, 10));
  assert_eq!(forwarded.load(Ordering::SeqCst), 1, "only first unconfirmed message sent on registration");

  // Confirming seq_nr = 1 triggers resending of 2 and 3.
  d1.confirm_to.tell(Confirmed);
  let d2 = second_deliveries.receive_message();
  assert_eq!((d2.seq_nr, d2.message), (2, 20));
  d2.confirm_to.tell(Confirmed);
  let d3 = second_deliveries.receive_message();
  assert_eq!((d3.seq_nr, d3.message), (3, 30));
  d3.confirm_to.tell(Confirmed);

  kit.shutdown_test_kit();
}

// #2394: A late confirmation from a replaced consumer must not stop delivery
// to the new consumer.
#[test]
fn late_confirmation_from_replaced_consumer_does_not_stop_delivery() {
  let (mut kit, _clock) = ManualClock::kit("ReliableDeliveryLateConfirmPreservesUnconfirmed");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let old_deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let old_consumer = kit.spawn(ConsumerController::with_retry_intervals(6, RETRY_MIN, RETRY_MAX));
  old_consumer.tell(ConsumerController::start(old_deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(old_consumer));

  // Send 1..=5; old consumer confirms 1 and holds 2.
  requests.receive_message().send_next_to.tell(10);
  let d1 = old_deliveries.receive_message();
  assert_eq!(d1.seq_nr, 1);
  d1.confirm_to.tell(Confirmed);
  for seq in 2..=5 {
    requests.receive_message().send_next_to.tell(seq * 10);
  }
  let old_d2 = old_deliveries.receive_message();
  assert_eq!(old_d2.seq_nr, 2);

  // Replacement consumer registers and receives 2 as its first message.
  let new_deliveries = kit.create_test_probe::<Delivery<u64>>();
  let new_consumer = kit.spawn(ConsumerController::with_retry_intervals(6, RETRY_MIN, RETRY_MAX));
  new_consumer.tell(ConsumerController::start(new_deliveries.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(new_consumer));
  let new_d2 = new_deliveries.receive_message();
  assert_eq!((new_d2.seq_nr, new_d2.message), (2, 20));

  // Old consumer confirms 2 and 3 (sending Request(confirmed = 3, through = 9)
  // because window 6 - 3 == 3 == half), before the new consumer confirms 2.
  old_d2.confirm_to.tell(Confirmed);
  let old_d3 = old_deliveries.receive_message();
  assert_eq!(old_d3.seq_nr, 3);
  old_d3.confirm_to.tell(Confirmed);

  // Now the new consumer confirms 2 and must still receive 3, 4, 5 in order.
  new_d2.confirm_to.tell(Confirmed);
  for seq in 3..=5 {
    let d = new_deliveries.receive_message();
    assert_eq!((d.seq_nr, d.message), (seq, seq * 10));
    d.confirm_to.tell(Confirmed);
  }

  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala:609-619: consumer stash is capped at the flow
// control window; messages beyond the cap are dropped and recovered via resend.
#[test]
fn stash_is_bounded_by_flow_control_window_and_recovers() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryBoundedStash");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let old_deliveries = kit.create_test_probe::<Delivery<u64>>();

  // Window = 4 (half = 2): old consumer receives 1..=4, then a new consumer
  // with window 4 registers. Before the new consumer confirms 1, the old
  // consumer confirms 1..=4, raising producer demand through 8. Producer sends
  // 5..=8 into unconfirmed. When the new consumer confirms 1, producer resends
  // 2..=8: new consumer delivers 2, stashes 3..=6 (stash full at 4), and drops
  // 7 and 8. After confirming 2..=6, 7 is NOT immediately delivered (proving
  // the stash cap dropped 7 and 8), and the consumer Retry timer recovers 7..=8.
  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let old_consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  old_consumer.tell(ConsumerController::start(old_deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(old_consumer.clone()));

  for seq in 1..=4 {
    requests.receive_message().send_next_to.tell(seq * 10);
  }
  let old_d1 = old_deliveries.receive_message();
  assert_eq!(old_d1.seq_nr, 1);

  let new_deliveries = kit.create_test_probe::<Delivery<u64>>();
  let new_consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  new_consumer.tell(ConsumerController::start(new_deliveries.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(new_consumer));

  let new_d1 = new_deliveries.receive_message();
  assert_eq!((new_d1.seq_nr, new_d1.message), (1, 10));

  // Old consumer confirms 1..=4 -> Requests (2, through=6) and (4, through=8).
  old_d1.confirm_to.tell(Confirmed);
  for seq in 2..=4 {
    let d = old_deliveries.receive_message();
    assert_eq!(d.seq_nr, seq);
    d.confirm_to.tell(Confirmed);
  }
  kit.stop(&old_consumer);

  // Producer now has demand through 8; send 5..=8 while producer holds for replacement.
  for seq in 5..=8 {
    let req = requests.receive_message();
    assert_eq!(req.current_seq_nr, seq);
    req.send_next_to.tell(seq * 10);
  }

  // Confirm 1 on new consumer -> producer resends 2..=8; stash caps at 4 (3..=6), dropping 7..=8.
  new_d1.confirm_to.tell(Confirmed);
  for seq in 2..=6 {
    let d = new_deliveries.receive_message();
    assert_eq!((d.seq_nr, d.message), (seq, seq * 10));
    d.confirm_to.tell(Confirmed);
  }

  // Because 7 and 8 overflowed the window-4 stash and were dropped, nothing is delivered yet.
  new_deliveries.expect_no_message_within(Duration::ZERO);

  // Advancing the clock triggers consumer Retry timer -> Request(6, through=10, viaTimeout=true) -> resends 7 and 8.
  clock.elapse(&kit, RETRY_MIN + SCHEDULER_TICK);
  for seq in 7..=8 {
    let d = new_deliveries.receive_message();
    assert_eq!((d.seq_nr, d.message), (seq, seq * 10));
    d.confirm_to.tell(Confirmed);
  }

  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala:157-170: messages arriving before Start are also
// bounded by flowControlWindow; excess ResendFirst copies are dropped cleanly.
#[test]
fn stash_before_start_is_bounded_by_flow_control_window() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryPreStartBoundedStash");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(3, RETRY_MIN, RETRY_MAX));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(consumer.clone()));

  // Send seq 1 before ConsumerController receives Start, and let ResendFirst fire 5 times (> window 3).
  requests.receive_message().send_next_to.tell(10);
  for _ in 0..5 {
    clock.elapse(&kit, RESEND_FIRST + SCHEDULER_TICK);
  }

  // Now Start consumer: seq 1 is delivered once (duplicates deduplicated), and seq 2 follows.
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  let d1 = deliveries.receive_message();
  assert_eq!((d1.seq_nr, d1.message), (1, 10));
  d1.confirm_to.tell(Confirmed);
  deliveries.expect_no_message_within(Duration::ZERO);

  requests.receive_message().send_next_to.tell(20);
  let d2 = deliveries.receive_message();
  assert_eq!((d2.seq_nr, d2.message), (2, 20));
  d2.confirm_to.tell(Confirmed);

  kit.shutdown_test_kit();
}

// ProducerControllerSpec.scala:48-70: ResendFirst timer stops once the first
// message is confirmed.
#[test]
fn resend_first_stops_after_initial_confirmation() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryResendFirstStops");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  let forwarded = Arc::new(AtomicUsize::new(0));
  // Drop 1st copy of seq 1 so ResendFirst must recover it.
  let proxy = spawn_counting_proxy(&kit, consumer.clone(), vec![1], Arc::clone(&forwarded));

  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(proxy));

  requests.receive_message().send_next_to.tell(10);
  deliveries.expect_no_message_within(Duration::ZERO);

  clock.elapse(&kit, RESEND_FIRST + SCHEDULER_TICK);
  let d1 = deliveries.receive_message();
  assert_eq!((d1.seq_nr, d1.message), (1, 10));
  d1.confirm_to.tell(Confirmed);

  let count_after_confirm = forwarded.load(Ordering::SeqCst);
  // Advance several ResendFirst intervals; no further copies of seq 1 may be sent.
  clock.elapse(&kit, RESEND_FIRST * 3);
  assert_eq!(forwarded.load(Ordering::SeqCst), count_after_confirm, "ResendFirst must stop after seq 1 is confirmed");

  kit.shutdown_test_kit();
}

// ConsumerControllerSpec.scala:90-108 & #2394: lost Request (initial and
// mid-window) with nothing following is recovered by the consumer Retry timer.
#[test]
fn recovers_lost_request_via_consumer_retry_timer() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryLostRequest");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let dropped_reqs = kit.create_test_probe::<()>();
  let dropped_ref = dropped_reqs.actor_ref().clone();
  let drop_c1 = Arc::new(AtomicBool::new(true));
  let drop_c2 = Arc::new(AtomicBool::new(true));

  // Intercept producer to drop the initial Request(confirmed=1, via_timeout=false)
  // AND the half-window Request(confirmed=2, via_timeout=false).
  let producer = kit.spawn(Behaviors::intercept(
    move || {
      let dropped_ref = dropped_ref.clone();
      let drop_c1 = Arc::clone(&drop_c1);
      let drop_c2 = Arc::clone(&drop_c2);
      DebugFilter(move |msg: &str| {
        if msg.contains("Request {") && msg.contains("via_timeout: false") {
          if msg.contains("confirmed: 1,") && drop_c1.swap(false, Ordering::SeqCst) {
            dropped_ref.tell(());
            return false;
          }
          if msg.contains("confirmed: 2,") && drop_c2.swap(false, Ordering::SeqCst) {
            dropped_ref.tell(());
            return false;
          }
        }
        true
      })
    },
    ProducerController::with_resend_first_interval("p", RESEND_FIRST * 10),
  ));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));

  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer));

  // Send 1..=4 (demand was opened by Request(confirmed=0, through=4)).
  for seq in 1..=4 {
    let req = requests.receive_message();
    assert_eq!(req.current_seq_nr, seq);
    req.send_next_to.tell(seq * 10);
  }
  requests.expect_no_message_within(Duration::ZERO);

  // Confirm 1..=4; both Request(1, 4) and Request(2, 6) are dropped, so producer
  // still has demand.through == 4 and cannot ask for 5!
  for seq in 1..=4 {
    let d = deliveries.receive_message();
    assert_eq!(d.seq_nr, seq);
    d.confirm_to.tell(Confirmed);
  }
  dropped_reqs.receive_message();
  dropped_reqs.receive_message();
  requests.expect_no_message_within(Duration::ZERO);

  // Consumer Retry timer fires Request(confirmed=4, through=6, via_timeout=true) -> producer asks for 5.
  clock.elapse(&kit, RETRY_MIN + SCHEDULER_TICK);
  let req5 = requests.receive_message();
  assert_eq!(req5.current_seq_nr, 5);
  req5.send_next_to.tell(50);
  let d5 = deliveries.receive_message();
  assert_eq!((d5.seq_nr, d5.message), (5, 50));
  d5.confirm_to.tell(Confirmed);

  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala:471-479 & #2394: a lost Resend with nothing
// following is retried by the resending state's Retry timer.
#[test]
fn recovers_lost_resend_via_resending_retry_timer() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryLostResend");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let dropped_resend = kit.create_test_probe::<()>();
  let dropped_resend_ref = dropped_resend.actor_ref().clone();
  let confirmed_first = kit.create_test_probe::<()>();
  let confirmed_first_ref = confirmed_first.actor_ref().clone();
  let drop_first_resend = Arc::new(AtomicBool::new(true));

  // Intercept producer to drop the very first Resend command and observe Request(confirmed: 1).
  let producer = kit.spawn(Behaviors::intercept(
    move || {
      let dropped_resend_ref = dropped_resend_ref.clone();
      let confirmed_first_ref = confirmed_first_ref.clone();
      let drop_first_resend = Arc::clone(&drop_first_resend);
      DebugFilter(move |msg: &str| {
        if msg.contains("Request {") && msg.contains("confirmed: 1,") && msg.contains("via_timeout: false") {
          confirmed_first_ref.tell(());
        }
        if msg.contains("Resend {") && drop_first_resend.swap(false, Ordering::SeqCst) {
          dropped_resend_ref.tell(());
          return false;
        }
        true
      })
    },
    ProducerController::with_resend_first_interval("p", RESEND_FIRST * 10),
  ));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  let drop_next_msg = Arc::new(AtomicBool::new(false));
  let dropped_msg = kit.create_test_probe::<()>();
  let consumer_proxy = spawn_drop_proxy_signaling(
    &kit,
    consumer.clone(),
    Arc::clone(&drop_next_msg),
    Some(dropped_msg.actor_ref().clone()),
  );

  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(consumer_proxy));

  // Send and confirm seq 1, and wait until producer has processed Request(confirmed=1).
  requests.receive_message().send_next_to.tell(10);
  let d1 = deliveries.receive_message();
  assert_eq!((d1.seq_nr, d1.message), (1, 10));
  d1.confirm_to.tell(Confirmed);
  confirmed_first.receive_message();

  // Drop seq 2 in transit, wait for the proxy to drop it, then send seq 3 so
  // consumer detects the gap and sends Resend(2), which our interceptor drops!
  drop_next_msg.store(true, Ordering::SeqCst);
  requests.receive_message().send_next_to.tell(20);
  dropped_msg.receive_message();
  requests.receive_message().send_next_to.tell(30);
  dropped_resend.receive_message();
  deliveries.expect_no_message_within(Duration::ZERO);

  // Advance clock so resending state's Retry timer resends Resend(2) and recovers 2 & 3!
  clock.elapse(&kit, RETRY_MIN + SCHEDULER_TICK);
  let d2 = deliveries.receive_message();
  assert_eq!((d2.seq_nr, d2.message), (2, 20));
  d2.confirm_to.tell(Confirmed);
  let d3 = deliveries.receive_message();
  assert_eq!((d3.seq_nr, d3.message), (3, 30));
  d3.confirm_to.tell(Confirmed);

  kit.shutdown_test_kit();
}

// ProducerControllerSpec.scala:148-184 & #2394: new registration resends only
// the first unconfirmed message on ResendFirst timer until confirmed, and
// confirming first via Ack (not only Request) also triggers resending the rest.
#[test]
fn new_registration_resends_first_on_timer_and_resends_rest_on_ack() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryNewRegTimerAndAck");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let d1_probe = kit.create_test_probe::<Delivery<u64>>();
  let dropped_req2 = kit.create_test_probe::<()>();
  let dropped_ref = dropped_req2.actor_ref().clone();
  let drop_req2 = Arc::new(AtomicBool::new(true));

  // Intercept producer to drop Request(confirmed=2, ...) from consumer2 so only
  // consumer2's PostStop Ack(2) confirms first_seq_nr == 2!
  let producer = kit.spawn(Behaviors::intercept(
    move || {
      let dropped_ref = dropped_ref.clone();
      let drop_req2 = Arc::clone(&drop_req2);
      DebugFilter(move |msg: &str| {
        if msg.contains("Request {") && msg.contains("confirmed: 2,") && drop_req2.swap(false, Ordering::SeqCst) {
          dropped_ref.tell(());
          return false;
        }
        true
      })
    },
    ProducerController::with_resend_first_interval("p", RESEND_FIRST),
  ));
  let consumer1 = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  consumer1.tell(ConsumerController::start(d1_probe.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(consumer1));

  // Send 1 (confirm), send 2 and 3 (unconfirmed).
  requests.receive_message().send_next_to.tell(10);
  let d1 = d1_probe.receive_message();
  d1.confirm_to.tell(Confirmed);
  requests.receive_message().send_next_to.tell(20);
  requests.receive_message().send_next_to.tell(30);

  // Register consumer 2 behind a proxy that drops the initial send of seq 2 (idx 1)
  // and counts every forwarded message.
  let d2_probe = kit.create_test_probe::<Delivery<u64>>();
  let consumer2 = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  consumer2.tell(ConsumerController::start(d2_probe.actor_ref().clone()));
  let p2c_forwarded = Arc::new(AtomicUsize::new(0));
  let p2c_seen_probe = kit.create_test_probe::<usize>();
  let p2c_seen_ref = p2c_seen_probe.actor_ref().clone();
  let p2c_count = Arc::clone(&p2c_forwarded);
  let consumer2_proxy = kit.spawn(Behaviors::receive_message({
    let target = consumer2.clone();
    let seen = Arc::new(AtomicUsize::new(0));
    move |msg: ConsumerController<u64>| {
      let idx = seen.fetch_add(1, Ordering::SeqCst) + 1;
      if idx == 1 {
        p2c_seen_ref.tell(0);
        return Behaviors::same();
      }
      let fwd = p2c_count.fetch_add(1, Ordering::SeqCst) + 1;
      p2c_seen_ref.tell(fwd);
      target.tell(msg);
      Behaviors::same()
    }
  }));

  producer.tell(ProducerController::register_consumer(consumer2_proxy));
  // Wait for initial seq 2 to be dropped; nothing delivered yet.
  assert_eq!(p2c_seen_probe.receive_message(), 0);
  d2_probe.expect_no_message_within(Duration::ZERO);

  // ResendFirst timer fires and resends ONLY seq 2 (first unconfirmed).
  clock.elapse(&kit, RESEND_FIRST + SCHEDULER_TICK);
  assert_eq!(p2c_seen_probe.receive_message(), 1);
  let d2 = d2_probe.receive_message();
  assert_eq!((d2.seq_nr, d2.message), (2, 20));
  assert_eq!(p2c_forwarded.load(Ordering::SeqCst), 1, "only first unconfirmed sent before confirmation");

  // Confirm seq 2: Request(2, ...) is dropped by interceptor, so seq 3 is NOT sent yet.
  d2.confirm_to.tell(Confirmed);
  dropped_req2.receive_message();
  d2_probe.expect_no_message_within(Duration::ZERO);
  assert_eq!(p2c_forwarded.load(Ordering::SeqCst), 1, "remaining unconfirmed still held while Request(2) was lost");

  // Stopping consumer2 sends PostStop Ack(2); producer receives Ack(first_seq_nr == 2)
  // and immediately resends remaining unconfirmed seq 3!
  kit.stop(&consumer2);
  requests.expect_terminated(&consumer2);
  assert_eq!(
    p2c_seen_probe.receive_message(),
    2,
    "Ack confirming first_seq_nr must trigger resending remaining unconfirmed seq 3"
  );

  kit.shutdown_test_kit();
}

// ConsumerControllerSpec.scala:52-88: RegisterConsumer is retried before Start
// (at fixed resendIntervalMin) and when changing to a different ProducerController.
#[test]
fn resends_register_consumer_before_start_and_when_changing_producer() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryResendRegister");
  let requests1 = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer1 = kit.spawn(ProducerController::with_resend_first_interval("p-1", RESEND_FIRST));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  let dropped1 = kit.create_test_probe::<()>();
  let drop_reg1 = Arc::new(AtomicBool::new(true));
  let p1_proxy =
    spawn_drop_proxy_signaling(&kit, producer1.clone(), Arc::clone(&drop_reg1), Some(dropped1.actor_ref().clone()));

  producer1.tell(ProducerController::start(requests1.actor_ref().clone()));
  // Register BEFORE Start; 1st RegisterConsumer is dropped.
  consumer.tell(ConsumerController::register_to_producer_controller(p1_proxy));
  dropped1.receive_message();
  requests1.expect_no_message_within(Duration::ZERO);

  // Advance RETRY_MIN: pre-Start Retry resends RegisterConsumer.
  clock.elapse(&kit, RETRY_MIN + SCHEDULER_TICK);
  requests1.receive_message().send_next_to.tell(10);

  // Now Start consumer and verify seq 1 from p-1 arrives (hold it unconfirmed).
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  let d1 = deliveries.receive_message();
  assert_eq!((d1.producer_id.as_str(), d1.seq_nr, d1.message), ("p-1", 1, 10));

  // Switch to producer 2 while holding delivery from producer 1; drop 1st RegisterConsumer to p-2.
  let requests2 = kit.create_test_probe::<RequestNext<u64>>();
  let producer2 = kit.spawn(ProducerController::with_resend_first_interval("p-2", RESEND_FIRST));
  producer2.tell(ProducerController::start(requests2.actor_ref().clone()));
  let dropped2 = kit.create_test_probe::<()>();
  let drop_reg2 = Arc::new(AtomicBool::new(true));
  let p2_proxy =
    spawn_drop_proxy_signaling(&kit, producer2, Arc::clone(&drop_reg2), Some(dropped2.actor_ref().clone()));

  consumer.tell(ConsumerController::register_to_producer_controller(p2_proxy));
  dropped2.receive_message();
  requests2.expect_no_message_within(Duration::ZERO);
  // Confirm p-1 delivery so consumer becomes idle and Retry timer can fire for p-2.
  d1.confirm_to.tell(Confirmed);

  clock.elapse(&kit, RETRY_MIN + SCHEDULER_TICK);
  requests2.receive_message().send_next_to.tell(200);
  let d2 = deliveries.receive_message();
  assert_eq!((d2.producer_id.as_str(), d2.seq_nr, d2.message), ("p-2", 1, 200));
  d2.confirm_to.tell(Confirmed);

  kit.shutdown_test_kit();
}

// ConsumerControllerSpec.scala:184-215 & ConsumerControllerImpl.scala:233-263:
// Retry timer grows exponentially by 1.5x up to max and resets to min when a
// SequencedMessage arrives.
#[test]
fn retry_timer_backs_off_exponentially_and_resets_on_message() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryRetryBackoff");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let timeout_reqs = kit.create_test_probe::<()>();
  let timeout_ref = timeout_reqs.actor_ref().clone();
  let confirmed_reqs = kit.create_test_probe::<()>();
  let confirmed_ref = confirmed_reqs.actor_ref().clone();

  // Count every via_timeout: true Request arriving at the real ProducerController,
  // and signal when non-timeout Request(confirmed: 1|2) is processed.
  let producer = kit.spawn(Behaviors::intercept(
    move || {
      let timeout_ref = timeout_ref.clone();
      let confirmed_ref = confirmed_ref.clone();
      DebugFilter(move |msg: &str| {
        if msg.contains("Request {") {
          if msg.contains("via_timeout: true") {
            timeout_ref.tell(());
          } else if msg.contains("confirmed: 1,") || msg.contains("confirmed: 2,") {
            confirmed_ref.tell(());
          }
        }
        true
      })
    },
    ProducerController::with_resend_first_interval("p", RESEND_FIRST * 10),
  ));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));

  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer));

  // Deliver and confirm seq 1, and wait for Request(confirmed=1) to reach producer.
  requests.receive_message().send_next_to.tell(10);
  let d1 = deliveries.receive_message();
  d1.confirm_to.tell(Confirmed);
  confirmed_reqs.receive_message();
  timeout_reqs.expect_no_message_within(Duration::ZERO);

  // 1st Retry fires at RETRY_MIN (100ms), then backs off to 150ms.
  clock.elapse(&kit, RETRY_MIN + SCHEDULER_TICK);
  timeout_reqs.receive_message();

  // After another 110ms (< 150ms), 2nd retry must NOT have fired yet!
  clock.elapse(&kit, Duration::from_millis(110));
  timeout_reqs.expect_no_message_within(Duration::ZERO);

  // After another 50ms (total 160ms >= 150ms), 2nd retry fires and interval grows to 225ms.
  clock.elapse(&kit, Duration::from_millis(50));
  timeout_reqs.receive_message();

  // Receiving seq 2 resets retryTimer back to RETRY_MIN (100ms); confirming 2 extends window (half=2)
  // and calls start_retry_timer() at RETRY_MIN.
  requests.receive_message().send_next_to.tell(20);
  let d2 = deliveries.receive_message();
  assert_eq!(d2.seq_nr, 2);
  d2.confirm_to.tell(Confirmed);
  confirmed_reqs.receive_message();
  timeout_reqs.expect_no_message_within(Duration::ZERO);

  // Next retry fires again at RETRY_MIN (100ms), proving backoff was reset!
  clock.elapse(&kit, RETRY_MIN + SCHEDULER_TICK);
  timeout_reqs.receive_message();

  kit.shutdown_test_kit();
}

// ConsumerControllerSpec.scala:382-411: resend of first message is deduplicated
// for the same producer, while first message from a different producer switches.
#[test]
fn deduplicates_resend_of_first_message_but_switches_on_different_producer() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryDedupFirst");
  let requests1 = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer1 = kit.spawn(ProducerController::with_resend_first_interval("p-1", RESEND_FIRST));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  producer1.tell(ProducerController::start(requests1.actor_ref().clone()));
  producer1.tell(ProducerController::register_consumer(consumer.clone()));

  // Hold seq 1 while ResendFirst fires twice -> duplicates while in-flight are dropped.
  requests1.receive_message().send_next_to.tell(10);
  let d1 = deliveries.receive_message();
  assert_eq!((d1.producer_id.as_str(), d1.seq_nr, d1.message), ("p-1", 1, 10));
  clock.elapse(&kit, RESEND_FIRST * 2 + SCHEDULER_TICK);
  d1.confirm_to.tell(Confirmed);
  deliveries.expect_no_message_within(Duration::ZERO);

  // Different producer sends seq 1 (first=true) -> NOT deduplicated, switches and delivers!
  let requests2 = kit.create_test_probe::<RequestNext<u64>>();
  let producer2 = kit.spawn(ProducerController::with_resend_first_interval("p-2", RESEND_FIRST));
  producer2.tell(ProducerController::start(requests2.actor_ref().clone()));
  producer2.tell(ProducerController::register_consumer(consumer));
  requests2.receive_message().send_next_to.tell(99);
  let d2 = deliveries.receive_message();
  assert_eq!((d2.producer_id.as_str(), d2.seq_nr, d2.message), ("p-2", 1, 99));
  d2.confirm_to.tell(Confirmed);

  kit.shutdown_test_kit();
}

// ConsumerControllerSpec.scala:440-485 & ConsumerControllerImpl.scala:396-408:
// when a consumer receives a non-first message before associating (received == 0),
// it clears its stash, sends Resend(0), enters resending, and associates when the
// resent first unconfirmed message arrives.
#[test]
fn recovers_non_first_message_before_association_via_resend_zero() {
  let (mut kit, _clock) = ManualClock::kit("ReliableDeliveryResendZero");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries1 = kit.create_test_probe::<Delivery<u64>>();
  let deliveries2 = kit.create_test_probe::<Delivery<u64>>();

  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let consumer1 = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  let consumer2 = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));

  // Router forwards seq 1 to consumer1, then routes subsequent messages (which have
  // first=false!) to consumer2 before consumer2 has received Start or associated.
  let switch_to_c2 = Arc::new(AtomicBool::new(false));
  let switch_clone = Arc::clone(&switch_to_c2);
  let c1_clone = consumer1.clone();
  let c2_clone = consumer2.clone();
  let router = kit.spawn(Behaviors::receive_message(move |msg: ConsumerController<u64>| {
    if switch_clone.load(Ordering::SeqCst) {
      c2_clone.tell(msg);
    } else {
      c1_clone.tell(msg);
    }
    Behaviors::same()
  }));

  consumer1.tell(ConsumerController::start(deliveries1.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(router));

  // Consumer 1 receives and confirms seq 1; producer now has unconfirmed = [] and first_seq_nr = 1.
  requests.receive_message().send_next_to.tell(10);
  let d1 = deliveries1.receive_message();
  assert_eq!(d1.seq_nr, 1);
  d1.confirm_to.tell(Confirmed);

  // Route seq 2 and seq 3 (both first = false!) to unstarted consumer2.
  switch_to_c2.store(true, Ordering::SeqCst);
  requests.receive_message().send_next_to.tell(20);
  requests.receive_message().send_next_to.tell(30);

  // Now Start consumer2: stashed seq 2 (non-first, received == 0) triggers Resend(0),
  // clears stashed seq 3, producer marks unconfirmed head (seq 2) as first=true and
  // resends 2 and 3, and consumer2 delivers 2 and 3 in order!
  consumer2.tell(ConsumerController::start(deliveries2.actor_ref().clone()));
  let d2 = deliveries2.receive_message();
  assert_eq!((d2.seq_nr, d2.message), (2, 20));
  d2.confirm_to.tell(Confirmed);
  let d3 = deliveries2.receive_message();
  assert_eq!((d3.seq_nr, d3.message), (3, 30));
  d3.confirm_to.tell(Confirmed);

  kit.shutdown_test_kit();
}

// ProducerControllerSpec.scala:186-261: producer restart receives open RequestNext
// and lost Ack for MessageWithConfirmation is recovered by a later Ack or Request.
#[test]
fn producer_restart_continues_and_lost_ack_recovers_on_later_ack_or_request() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryProducerRestartAndLostAck");
  let requests1 = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let replies = kit.create_test_probe::<u64>();
  let dropped_acks = kit.create_test_probe::<()>();
  let dropped_ref = dropped_acks.actor_ref().clone();
  let drop_ack2 = Arc::new(AtomicBool::new(true));
  let drop_ack4 = Arc::new(AtomicBool::new(true));

  // Intercept producer to drop Ack(2) and Ack(4).
  let producer = kit.spawn(Behaviors::intercept(
    move || {
      let dropped_ref = dropped_ref.clone();
      let drop_ack2 = Arc::clone(&drop_ack2);
      let drop_ack4 = Arc::clone(&drop_ack4);
      DebugFilter(move |msg: &str| {
        if msg.contains("Ack {") {
          if msg.contains("seq_nr: 2") && drop_ack2.swap(false, Ordering::SeqCst) {
            dropped_ref.tell(());
            return false;
          }
          if msg.contains("seq_nr: 4") && drop_ack4.swap(false, Ordering::SeqCst) {
            dropped_ref.tell(());
            return false;
          }
        }
        true
      })
    },
    ProducerController::with_resend_first_interval("p", RESEND_FIRST),
  ));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(6, RETRY_MIN, RETRY_MAX));

  producer.tell(ProducerController::start(requests1.actor_ref().clone()));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));

  // Send seq 1 and seq 2 with confirmation; confirm 1.
  requests1
    .receive_message()
    .ask_next_to
    .tell(MessageWithConfirmation { message: 10, reply_to: replies.actor_ref().clone() });
  let d1 = deliveries.receive_message();
  d1.confirm_to.tell(Confirmed);
  assert_eq!(replies.receive_message(), 1);

  requests1
    .receive_message()
    .ask_next_to
    .tell(MessageWithConfirmation { message: 20, reply_to: replies.actor_ref().clone() });
  let d2 = deliveries.receive_message();
  d2.confirm_to.tell(Confirmed);
  dropped_acks.receive_message();
  // Ack(2) was dropped -> no reply for 2 yet!
  replies.expect_no_message_within(Duration::ZERO);

  // Producer restarts while RequestNext(3) is open -> new producer gets RequestNext(3).
  assert_eq!(requests1.receive_message().current_seq_nr, 3);
  let requests2 = kit.create_test_probe::<RequestNext<u64>>();
  producer.tell(ProducerController::start(requests2.actor_ref().clone()));
  let req3 = requests2.receive_message();
  assert_eq!(req3.current_seq_nr, 3);
  req3.ask_next_to.tell(MessageWithConfirmation { message: 30, reply_to: replies.actor_ref().clone() });
  let d3 = deliveries.receive_message();
  d3.confirm_to.tell(Confirmed);
  // Request(3, through=9) triggers confirmation replies for BOTH 2 and 3!
  assert_eq!(replies.receive_message(), 2);
  assert_eq!(replies.receive_message(), 3);

  // Send seq 4 with confirmation; Ack(4) is dropped -> Retry timer Request(4) recovers reply 4.
  requests2
    .receive_message()
    .ask_next_to
    .tell(MessageWithConfirmation { message: 40, reply_to: replies.actor_ref().clone() });
  let d4 = deliveries.receive_message();
  d4.confirm_to.tell(Confirmed);
  dropped_acks.receive_message();
  replies.expect_no_message_within(Duration::ZERO);

  clock.elapse(&kit, RETRY_MIN + SCHEDULER_TICK);
  assert_eq!(replies.receive_message(), 4);

  kit.shutdown_test_kit();
}

// ConsumerControllerImpl.scala:722-738: retryRequest sends the latest
// confirmedSeqNr (not a stale window.confirmed), so an idle consumer does not
// trigger a resend storm for already-confirmed messages.
#[test]
fn idle_consumer_retry_does_not_resend_confirmed_message() {
  let (mut kit, clock) = ManualClock::kit("ReliableDeliveryIdleRetryNoStorm");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  let forwarded = Arc::new(AtomicUsize::new(0));
  let proxy = spawn_counting_proxy(&kit, consumer.clone(), vec![], Arc::clone(&forwarded));

  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(proxy));

  // Window 4 (half=2): confirming 1 and 2 advertises Request, confirming 3 does
  // not extend the window so window.confirmed stays 2 while consumer.confirmed is 3.
  for seq in 1..=3 {
    requests.receive_message().send_next_to.tell(seq * 10);
    let d = deliveries.receive_message();
    assert_eq!(d.seq_nr, seq);
    d.confirm_to.tell(Confirmed);
  }
  let count_before_retry = forwarded.load(Ordering::SeqCst);

  // First retry advertises confirmed=3 so producer clears unconfirmed and does not resend.
  clock.elapse(&kit, RETRY_MIN + SCHEDULER_TICK);
  clock.elapse(&kit, RETRY_MAX + SCHEDULER_TICK);
  assert_eq!(forwarded.load(Ordering::SeqCst), count_before_retry, "idle retry must not resend confirmed seq 3");

  kit.shutdown_test_kit();
}

// ProducerControllerImpl.scala:696-712: a supervised ConsumerController restart
// re-registers with the same ActorRef after messages were already sent.
#[test]
fn supervised_consumer_restart_with_same_actor_ref_resumes_delivery() {
  const REMOTE: &str = "pekko://other@127.0.0.1:2552/user/consumer";
  let (mut kit, _clock) = ManualClock::kit("ReliableDeliverySupervisedRestartSameRef");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();

  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let consumer = kit.spawn(
    Behaviors::supervise(ConsumerController::<u64>::with_retry_intervals(4, RETRY_MIN, RETRY_MAX))
      .on_failure::<IllegalArgumentException>(SupervisorStrategy::restart()),
  );
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));

  // Send and confirm seq 1, then send seq 2 without confirming.
  requests.receive_message().send_next_to.tell(10);
  let d1 = deliveries.receive_message();
  assert_eq!((d1.seq_nr, d1.message), (1, 10));
  d1.confirm_to.tell(Confirmed);
  requests.receive_message().send_next_to.tell(20);
  let d2 = deliveries.receive_message();
  assert_eq!((d2.seq_nr, d2.message), (2, 20));

  // Trigger supervised restart on the same ConsumerController ActorRef.
  let remote_dest: ActorRef<Delivery<u64>> =
    ClassicActorRef::for_remote_path(ActorPath::from_string(REMOTE).expect("valid remote path")).to_typed();
  LoggingTestKit::error_cause::<IllegalArgumentException>().with_message_contains("should be local.").expect(
    kit.system(),
    || {
      consumer.tell(ConsumerController::start(remote_dest));
      consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
      consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
      // Unconfirmed seq 2 must be redelivered with first=true to the restarted controller.
      let redelivered = deliveries.receive_message();
      assert_eq!((redelivered.seq_nr, redelivered.message), (2, 20));
      redelivered.confirm_to.tell(Confirmed);
      // Subsequent seq 3 must also be delivered cleanly.
      requests.receive_message().send_next_to.tell(30);
      let d3 = deliveries.receive_message();
      assert_eq!((d3.seq_nr, d3.message), (3, 30));
      d3.confirm_to.tell(Confirmed);
    },
  );

  kit.shutdown_test_kit();
}

// --- quint-connect MBT replay & negative controls for typed_delivery_retry_contract.qnt ---

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  sent: u64,
  delivered: u64,
  received: u64,
  confirmed: u64,
  first: u64,
  holding: bool,
  lost: u64,
  #[serde(rename = "resentFirst")]
  resent_first: u64,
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
  model_delivered: u64,
  actual_delivered: u64,
  model_received: u64,
  actual_received: u64,
  model_lost: u64,
  actual_lost: u64,
  model_resent_first: u64,
  actual_resent_first: u64,
}

impl PartialEq for Snapshot {
  fn eq(&self, other: &Self) -> bool {
    if self.state == other.state {
      return true;
    }
    let (model, actual) = if self.runtime.is_some() { (other, self) } else { (self, other) };
    if let Some((action, mismatch)) = &actual.runtime {
      mismatch.borrow_mut().get_or_insert(Divergence {
        action: action.clone(),
        model_delivered: model.state.delivered,
        actual_delivered: actual.state.delivered,
        model_received: model.state.received,
        actual_received: actual.state.received,
        model_lost: model.state.lost,
        actual_lost: actual.state.lost,
        model_resent_first: model.state.resent_first,
        actual_resent_first: actual.state.resent_first,
      });
    }
    false
  }
}

impl State<RetryDriver> for Snapshot {
  fn from_driver(driver: &RetryDriver) -> Result<Self> {
    let session = driver.session.as_ref().expect("init before state");
    Ok(Self {
      state: Observation {
        sent: session.sent,
        delivered: session.delivery.as_ref().map_or(0, |d| d.seq_nr),
        received: session.received,
        confirmed: session.confirmed,
        first: session.first,
        holding: session.holding,
        lost: session.lost,
        resent_first: session.resent_first,
      },
      runtime: Some((driver.action.clone(), Rc::clone(&driver.mismatch))),
    })
  }
}

/// The path from the producer to the consumer controller. It can lead to another
/// controller without a registration, lose the next message, and keep messages back.
struct Route {
  target: Mutex<ActorRef<ConsumerController<u64>>>,
  held: Mutex<Option<Vec<ConsumerController<u64>>>>,
  drop_next: AtomicBool,
  forwarded: AtomicUsize,
}

impl Route {
  fn to(consumer: &ActorRef<ConsumerController<u64>>) -> Arc<Self> {
    Arc::new(Self {
      target: Mutex::new(consumer.clone()),
      held: Mutex::new(None),
      drop_next: AtomicBool::new(false),
      forwarded: AtomicUsize::new(0),
    })
  }

  fn proxy(self: &Arc<Self>, dropped: impl Fn() + Send + Sync + 'static) -> Behavior<ConsumerController<u64>> {
    let route = Arc::clone(self);
    Behaviors::receive_message(move |message: ConsumerController<u64>| {
      if route.drop_next.swap(false, Ordering::SeqCst) {
        dropped();
      } else if let Some(message) = route.keep_back(message) {
        let target = route.target.lock().expect("route target").clone();
        target.tell(message);
        route.forwarded.fetch_add(1, Ordering::SeqCst);
      }
      Behaviors::same()
    })
  }

  /// Returns the message when the path is open.
  fn keep_back(&self, message: ConsumerController<u64>) -> Option<ConsumerController<u64>> {
    match self.held.lock().expect("held messages").as_mut() {
      | Some(held) => {
        held.push(message);
        None
      },
      | None => Some(message),
    }
  }

  fn lead_to(&self, consumer: &ActorRef<ConsumerController<u64>>) {
    *self.target.lock().expect("route target") = consumer.clone();
  }

  fn forwarded(&self) -> usize {
    self.forwarded.load(Ordering::SeqCst)
  }

  fn hold(&self) {
    *self.held.lock().expect("held messages") = Some(Vec::new());
  }

  fn held(&self) -> usize {
    self.held.lock().expect("held messages").as_ref().map_or(0, Vec::len)
  }

  /// The sequence number of the oldest message kept back when it is marked as first, else 0.
  fn held_first_seq_nr(&self) -> u64 {
    let held = self.held.lock().expect("held messages");
    let rendered = held.as_ref().and_then(|held| held.first()).map(|message| format!("{message:?}"));
    rendered.filter(|text| text.contains("first: true")).map_or(0, |text| {
      let (_, tail) = text.split_once("seq_nr: ").expect("a sequenced message names its number");
      let digits: String = tail.chars().take_while(char::is_ascii_digit).collect();
      digits.parse().expect("a sequence number")
    })
  }

  /// Hands over the oldest message kept back.
  fn release_first(&self) {
    let message = self.held.lock().expect("held messages").as_mut().expect("a held path").remove(0);
    let target = self.target.lock().expect("route target").clone();
    target.tell(message);
  }

  /// Hands over the messages kept back so far. Later ones are still kept back.
  fn release_held(&self) {
    let messages = self.held.lock().expect("held messages").as_mut().map(mem::take).unwrap_or_default();
    let target = self.target.lock().expect("route target").clone();
    for message in messages {
      target.tell(message);
    }
  }

  /// Opens the path and hands over the messages kept back.
  fn open(&self) {
    let messages = self.held.lock().expect("held messages").take().unwrap_or_default();
    let target = self.target.lock().expect("route target").clone();
    for message in messages {
      target.tell(message);
    }
  }
}

struct RetrySession {
  kit: ActorTestKit,
  clock: Arc<ManualClock>,
  producer: ActorRef<ProducerController<u64>>,
  consumer: ActorRef<ConsumerController<u64>>,
  requests: TestProbe<RequestNext<u64>>,
  deliveries: TestProbe<Delivery<u64>>,
  route: Arc<Route>,
  dropped: TestProbe<()>,
  retired: Vec<TestProbe<Delivery<u64>>>,
  retired_consumer: Option<ActorRef<ConsumerController<u64>>>,
  retired_probe: Option<TestProbe<Delivery<u64>>>,
  retired_delivery: Option<Delivery<u64>>,
  delivery: Option<Delivery<u64>>,
  sent: u64,
  received: u64,
  confirmed: u64,
  first: u64,
  holding: bool,
  lost: u64,
  resent_first: u64,
}

impl RetrySession {
  fn spawn_proxy(kit: &ActorTestKit, route: &Arc<Route>, dropped: &TestProbe<()>) -> ActorRef<ConsumerController<u64>> {
    let dropped = dropped.actor_ref().clone();
    kit.spawn(route.proxy(move || dropped.tell(())))
  }

  fn new() -> Self {
    let (kit, clock) = ManualClock::kit("ReliableDeliveryRetryMbt");
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    let deliveries = kit.create_test_probe::<Delivery<u64>>();
    let dropped = kit.create_test_probe::<()>();
    let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
    let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
    let route = Route::to(&consumer);
    let proxy = Self::spawn_proxy(&kit, &route, &dropped);
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    producer.tell(ProducerController::register_consumer(proxy));
    Self {
      kit,
      clock,
      producer,
      consumer,
      requests,
      deliveries,
      route,
      dropped,
      retired: Vec::new(),
      retired_consumer: None,
      retired_probe: None,
      retired_delivery: None,
      delivery: None,
      sent: 0,
      received: 0,
      confirmed: 0,
      first: 1,
      holding: false,
      lost: 0,
      resent_first: 0,
    }
  }

  fn send(&mut self, drop_in_transit: bool) {
    let req = self.requests.receive_message();
    let seq = self.sent + 1;
    assert_eq!(req.current_seq_nr, seq, "producer requests next sequence");
    self.route.drop_next.store(drop_in_transit, Ordering::SeqCst);
    req.send_next_to.tell(seq * 10);
    self.sent = seq;
    if drop_in_transit {
      self.lost = seq;
      self.dropped.receive_message();
      self.deliveries.expect_no_message_within(Duration::ZERO);
    } else if self.delivery.is_none() && self.lost == 0 {
      let d = self.deliveries.receive_message();
      self.received = d.seq_nr;
      self.delivery = Some(d);
    } else if self.delivery.is_none() && self.lost > 0 && seq > self.lost {
      // Gap detected on arrival of seq > lost: consumer triggers Resend(lost).
      let d = self.deliveries.receive_message();
      self.received = d.seq_nr;
      self.delivery = Some(d);
      self.lost = 0;
    }
  }

  fn confirm(&mut self) {
    let held = self.delivery.take().expect("delivery in flight");
    let n = held.seq_nr;
    held.confirm_to.tell(Confirmed);
    self.confirmed = n;
    let confirmed_first = n == self.first;
    if confirmed_first {
      self.holding = false;
    }
    let triggers_gap = self.lost == n + 1 && self.sent > self.lost;
    let first_ack_resends = confirmed_first && self.lost > n;
    let recovers_lost = triggers_gap || first_ack_resends;
    if (n < self.sent && self.lost != n + 1) || recovers_lost {
      let next = self.deliveries.receive_message();
      self.received = next.seq_nr;
      self.delivery = Some(next);
      self.route.open();
      if recovers_lost {
        self.lost = 0;
      }
    } else {
      self.deliveries.expect_no_message_within(Duration::ZERO);
    }
  }

  fn retry_timer(&mut self) {
    let wait = if self.lost == self.first { RESEND_FIRST } else { RETRY_MAX };
    self.clock.elapse(&self.kit, wait + SCHEDULER_TICK);
    let d = self.deliveries.receive_message();
    self.received = d.seq_nr;
    self.delivery = Some(d);
    self.lost = 0;
  }

  fn replace_consumer(&mut self) {
    self.route.open();
    self.retired_delivery = self.delivery.take();
    let deliveries = self.kit.create_test_probe::<Delivery<u64>>();
    let consumer = self.kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
    let route = Route::to(&consumer);
    let dropped = self.kit.create_test_probe::<()>();
    let proxy = Self::spawn_proxy(&self.kit, &route, &dropped);
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    self.producer.tell(ProducerController::register_consumer(proxy));
    self.route = route;
    self.dropped = dropped;
    self.retired_consumer = Some(mem::replace(&mut self.consumer, consumer));
    if let Some(prev) = self.retired_probe.replace(mem::replace(&mut self.deliveries, deliveries)) {
      self.retired.push(prev);
    }
    let d = self.deliveries.receive_message();
    self.first = d.seq_nr;
    self.received = d.seq_nr;
    self.confirmed = d.seq_nr - 1;
    self.holding = true;
    self.delivery = Some(d);
  }

  fn late_confirm_from_old_consumer(&mut self) {
    if let Some(mut old) = self.retired_delivery.take() {
      old.confirm_to.tell(Confirmed);
      if let Some(probe) = &self.retired_probe {
        while old.seq_nr < self.sent {
          let next = probe.receive_message();
          next.confirm_to.tell(Confirmed);
          old = next;
        }
      }
    }
    if let Some(old_consumer) = self.retired_consumer.take() {
      self.kit.stop(&old_consumer);
    }
    self.deliveries.expect_no_message_within(Duration::ZERO);
  }

  /// Leads the path to a controller that the producer does not know. Two messages, neither of
  /// them first, wait for its `Start`; then the answer to `Resend(0)` is kept back on the path.
  fn reroute_before_association(&mut self) {
    let deliveries = self.kit.create_test_probe::<Delivery<u64>>();
    let consumer = self.kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
    self.route.lead_to(&consumer);
    let forwarded = self.route.forwarded();
    for _ in 0..2 {
      let request = self.requests.receive_message();
      self.sent += 1;
      assert_eq!(request.current_seq_nr, self.sent, "producer requests next sequence");
      request.send_next_to.tell(self.sent * 10);
    }
    self.wait_for("two messages before `Start`", |route| route.forwarded() == forwarded + 2);
    self.route.hold();
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    let former = mem::replace(&mut self.consumer, consumer);
    self.wait_for("the full resend", |route| route.held() == 2);
    self.resent_first = self.route.held_first_seq_nr();
    self.first = self.resent_first;
    // Its last `Ack` would make the producer resend if it came before the full resend
    // (ProducerControllerImpl.scala:529-531).
    self.kit.stop(&former);
    self.retired.push(mem::replace(&mut self.deliveries, deliveries));
    self.expect_quiet();
  }

  fn resent_first_arrives(&mut self) {
    self.route.release_first();
    let delivery = self.deliveries.receive_message();
    self.received = delivery.seq_nr;
    self.delivery = Some(delivery);
    self.resent_first = 0;
  }

  fn confirm_while_rest_is_held(&mut self) {
    let delivery = self.delivery.take().expect("delivery in flight");
    self.confirmed = delivery.seq_nr;
    delivery.confirm_to.tell(Confirmed);
    self.expect_quiet();
  }

  /// Behind a head in flight the rest waits in the stash. The path stays held until the next
  /// confirmation: its resend would hide a controller that never left `resending`.
  fn resent_rest_arrives(&mut self) {
    self.route.release_held();
    if self.delivery.is_none() {
      self.route.open();
      let delivery = self.deliveries.receive_message();
      self.received = delivery.seq_nr;
      self.delivery = Some(delivery);
    }
  }

  /// Runs the actors until nothing is left to do.
  fn settle(&self) {
    settle(&self.kit);
  }

  /// Runs the actors until nothing is left to do, and checks that nothing was delivered.
  fn expect_quiet(&self) {
    self.settle();
    self.deliveries.expect_no_message_within(Duration::ZERO);
  }

  fn wait_for(&self, what: &str, done: impl Fn(&Route) -> bool) {
    self.settle();
    assert!(done(&self.route), "the path did not see {what}");
  }
}

pub(super) fn settle(kit: &ActorTestKit) {
  let system = kit.system().classic().downgrade();
  while system.run_one() {}
}

impl Drop for RetrySession {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

#[derive(Default)]
struct RetryDriver {
  session: Option<RetrySession>,
  action: String,
  mismatch: Mismatch,
}

impl ReplayDriver for RetryDriver {
  type State = Snapshot;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.action.clear();
    self.action.push_str(step.action_taken());
    match step.action_taken() {
      | "init" => self.session = Some(RetrySession::new()),
      | "send" => self.session.as_mut().expect("init").send(false),
      | "sendAndDrop" => self.session.as_mut().expect("init").send(true),
      | "confirm" => self.session.as_mut().expect("init").confirm(),
      | "retryTimer" => self.session.as_mut().expect("init").retry_timer(),
      | "replaceConsumer" => self.session.as_mut().expect("init").replace_consumer(),
      | "lateConfirmFromOldConsumer" => self.session.as_mut().expect("init").late_confirm_from_old_consumer(),
      | "rerouteBeforeAssociation" => self.session.as_mut().expect("init").reroute_before_association(),
      | "resentFirstArrives" => self.session.as_mut().expect("init").resent_first_arrives(),
      | "confirmWhileRestIsHeld" => self.session.as_mut().expect("init").confirm_while_rest_is_held(),
      | "resentRestArrives" => self.session.as_mut().expect("init").resent_rest_arrives(),
      | other => return Err(io::Error::other(format!("unexpected retry action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RetryDriver {
  type State = Snapshot;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn run_retry_mbt(spec: &str, seed: &str, max_steps: usize, driver: RetryDriver) -> Result {
  let gen_config = RunConfig {
    spec: spec.to_owned(),
    main: Some("typed_delivery_retry".to_owned()),
    init: None,
    step: Some("step".to_owned()),
    max_samples: Some(5),
    max_steps: Some(max_steps),
    seed: seed.to_owned(),
  };
  if spec == SPEC && ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config { test_name: "typed_delivery_retry".to_owned(), gen_config }),
      driver,
    )
  } else {
    run_test(driver, Config { test_name: "typed_delivery_retry".to_owned(), gen_config })
  }
}

fn replay_retry_mutant(mutant_name: &str, seed: &str, max_steps: usize, from: &str, to: &str) -> Divergence {
  let driver = RetryDriver::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    let entry_id = format!("typed_delivery_retry_contract/mutant/{mutant_name}");
    ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
      .expect_err("mutant must diverge from runtime")
  } else {
    let source = fs::read_to_string(SPEC).expect("read typed_delivery_retry_contract.qnt");
    assert!(source.contains(from), "mutant target `{from}` not found in {SPEC}");
    let temp = tempfile::Builder::new().suffix(".qnt").tempfile().expect("create temp spec");
    let path = temp.path().to_string_lossy().into_owned();
    fs::write(&path, source.replace(from, to)).expect("write retry mutant");
    run_retry_mbt(&path, seed, max_steps, driver).expect_err("mutant must diverge from runtime")
  };
  let detail = format!("{error:#}");
  assert!(
    detail.contains("State invariant failed") || detail.contains("state invariant failed"),
    "mutant `{from}` -> `{to}` must fail state invariant: {detail}"
  );
  let recorded = mismatch.borrow_mut().take();
  recorded.expect("mutant must record a concrete state divergence")
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn delivery_retry_matches_quint() {
  run_retry_mbt(SPEC, SEED, 20, RetryDriver::default())
    .expect("delivery retry matches typed_delivery_retry_contract.qnt");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_missing_gap_resend() {
  let divergence = replay_retry_mutant(
    "missing_gap_resend",
    SEED,
    20,
    "val triggersGap = lost > 0 and seq > lost and delivered == 0",
    "val triggersGap = false",
  );
  assert_eq!(divergence.action, "send", "gap resend mutant must diverge on send");
  assert_eq!(divergence.model_delivered, 0, "mutant expects no delivery on gap");
  assert_ne!(divergence.actual_delivered, 0, "runtime recovers lost message on gap");
  assert_eq!(divergence.actual_lost, 0, "runtime clears lost after gap resend");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_dropped_unconfirmed_on_late_confirmation() {
  let divergence = replay_retry_mutant(
    "dropped_unconfirmed_on_late_confirmation",
    SEED,
    20,
    "val preservedUnconfirmedFrom = unconfirmedFrom",
    "val preservedUnconfirmedFrom = sent + 1",
  );
  assert_eq!(
    divergence.action, "confirm",
    "dropped-unconfirmed mutant must diverge when replacement consumer confirms first"
  );
  assert_eq!(
    divergence.model_delivered, 0,
    "mutant expects no remaining delivery after late confirmation dropped unconfirmed"
  );
  assert_ne!(divergence.actual_delivered, 0, "runtime delivers remaining unconfirmed message to replacement consumer");
  assert!(
    divergence.actual_received > divergence.model_received,
    "runtime advances received sequence beyond mutant expectation"
  );
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_missing_retry_timer_recovery() {
  let divergence = replay_retry_mutant(
    "missing_retry_timer_recovery",
    SEED,
    20,
    "      delivered' = lost,\n      received' = lost,",
    "      delivered' = 0,\n      received' = received,",
  );
  assert_eq!(divergence.action, "retryTimer", "retry timer mutant must diverge on retryTimer");
  assert_eq!(divergence.model_delivered, 0, "mutant expects no delivery when retry timer fires");
  assert_ne!(divergence.actual_delivered, 0, "runtime delivers lost message when retry timer fires");
  assert_eq!(divergence.actual_lost, 0, "runtime clears lost after retry timer recovery");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_missing_full_resend() {
  let divergence =
    replay_retry_mutant("missing_full_resend", SEED, 20, "val resentHead = headSeq", "val resentHead = 0");
  assert_eq!(divergence.action, "rerouteBeforeAssociation", "the resend mutant must diverge where `Resend(0)` is sent");
  assert_eq!(divergence.model_resent_first, 0, "mutant expects no message marked as first");
  assert_ne!(divergence.actual_resent_first, 0, "runtime resends all from a head marked as first");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_delivery_instead_of_resending() {
  let divergence = replay_retry_mutant(
    "delivery_instead_of_resending",
    SEED,
    20,
    "val deliveredOnArrival = 0",
    "val deliveredOnArrival = headSeq",
  );
  assert_eq!(divergence.action, "rerouteBeforeAssociation", "the mutant must diverge where `resending` is entered");
  assert_ne!(divergence.model_delivered, 0, "mutant delivers the non-first message");
  assert_eq!(divergence.actual_delivered, 0, "runtime waits for the resent first message");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_endless_resending() {
  let divergence = replay_retry_mutant("endless_resending", SEED, 20, "val recovered = headSeq", "val recovered = 0");
  assert_eq!(divergence.action, "resentFirstArrives", "the mutant must diverge where `resending` ends");
  assert_eq!(divergence.model_delivered, 0, "mutant stays in `resending`");
  assert_ne!(divergence.actual_delivered, 0, "runtime delivers the resent first message");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_stash_kept_by_full_resend() {
  let divergence = replay_retry_mutant(
    "stash_kept_by_full_resend",
    SEED,
    20,
    "val nextFromStash = 0",
    "val nextFromStash = delivered + 1",
  );
  assert_eq!(divergence.action, "confirmWhileRestIsHeld", "the mutant must diverge before the rest arrives");
  assert_ne!(divergence.model_delivered, 0, "mutant delivers the stashed message");
  assert_eq!(divergence.actual_delivered, 0, "runtime cleared the stash");
}

const MT_WAIT: Duration = Duration::from_secs(5);
const MT_QUIET: Duration = Duration::from_millis(20);

fn dilated(duration: Duration) -> Duration {
  TestKitSettings::new().dilated(duration)
}

type ThreadsGuardianAction = Box<dyn FnOnce(&mut dyn ActorContext<ThreadsGuardianCmd>) + Send>;

struct ThreadsGuardianCmd(ThreadsGuardianAction);

struct RetryThreadsSession {
  system: ActorSystem<ThreadsGuardianCmd>,
  clock: Arc<ManualClock>,
  terminated: Receiver<()>,
  producer: ActorRef<ProducerController<u64>>,
  consumer: ActorRef<ConsumerController<u64>>,
  requests: Receiver<RequestNext<u64>>,
  deliveries: Receiver<Delivery<u64>>,
  route: Arc<Route>,
  dropped_signal: Receiver<()>,
  retired_consumer: Option<ActorRef<ConsumerController<u64>>>,
  retired_deliveries: Option<Receiver<Delivery<u64>>>,
  retired_delivery: Option<Delivery<u64>>,
  delivery: Option<Delivery<u64>>,
  sent: u64,
  received: u64,
  confirmed: u64,
  first: u64,
  holding: bool,
  lost: u64,
  resent_first: u64,
}

impl RetryThreadsSession {
  fn spawn_on<M: Send + 'static>(system: &ActorSystem<ThreadsGuardianCmd>, behavior: Behavior<M>) -> ActorRef<M> {
    let (tx, rx) = mpsc::channel();
    system.tell(ThreadsGuardianCmd(Box::new(move |ctx| {
      let actor = ctx.spawn_anonymous(behavior);
      let _ = tx.send(actor);
    })));
    rx.recv_timeout(dilated(MT_WAIT)).expect("spawn actor on multi-thread system")
  }

  fn spawn_channel_receiver<M: Send + 'static>(system: &ActorSystem<ThreadsGuardianCmd>) -> (ActorRef<M>, Receiver<M>) {
    let (tx, rx) = mpsc::channel();
    let actor = Self::spawn_on(
      system,
      Behaviors::receive_message(move |msg: M| {
        let _ = tx.send(msg);
        Behaviors::same()
      }),
    );
    (actor, rx)
  }

  fn spawn_proxy(
    system: &ActorSystem<ThreadsGuardianCmd>,
    route: &Arc<Route>,
  ) -> (ActorRef<ConsumerController<u64>>, Receiver<()>) {
    let (dropped_tx, dropped_rx) = mpsc::channel();
    let proxy = Self::spawn_on(
      system,
      route.proxy(move || {
        let _ = dropped_tx.send(());
      }),
    );
    (proxy, dropped_rx)
  }

  fn new() -> Self {
    let clock = Arc::new(ManualClock::default());
    let threads = ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary has threads");
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(ClockSetup::new(clock.clone()))
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(dispatchers);
    let (term_tx, terminated) = mpsc::channel();
    let guardian = Behaviors::receive_with_signal(
      |ctx: &mut dyn ActorContext<ThreadsGuardianCmd>, cmd: ThreadsGuardianCmd| {
        (cmd.0)(ctx);
        Behaviors::same()
      },
      move |_ctx, signal| {
        if *signal == Signal::PostStop {
          let _ = term_tx.send(());
        }
        Behaviors::same()
      },
    );
    let system =
      ActorSystem::with_setup(guardian, "ReliableDeliveryRetryThreadsMbt", Arc::new(ChannelBoundary::new()), setup);

    let (requests_ref, requests) = Self::spawn_channel_receiver::<RequestNext<u64>>(&system);
    let (deliveries_ref, deliveries) = Self::spawn_channel_receiver::<Delivery<u64>>(&system);
    let producer = Self::spawn_on(&system, ProducerController::with_resend_first_interval("p", RESEND_FIRST));
    let consumer = Self::spawn_on(&system, ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
    let route = Route::to(&consumer);
    let (proxy, dropped_signal) = Self::spawn_proxy(&system, &route);

    consumer.tell(ConsumerController::start(deliveries_ref));
    producer.tell(ProducerController::start(requests_ref));
    producer.tell(ProducerController::register_consumer(proxy));

    Self {
      system,
      clock,
      terminated,
      producer,
      consumer,
      requests,
      deliveries,
      route,
      dropped_signal,
      retired_consumer: None,
      retired_deliveries: None,
      retired_delivery: None,
      delivery: None,
      sent: 0,
      received: 0,
      confirmed: 0,
      first: 1,
      holding: false,
      lost: 0,
      resent_first: 0,
    }
  }

  fn expect_no_delivery(&self) {
    match self.deliveries.recv_timeout(dilated(MT_QUIET)) {
      | Err(RecvTimeoutError::Timeout) => {},
      | Ok(unexpected) => panic!("expected no delivery on multi-thread system, got seq_nr={}", unexpected.seq_nr),
      | Err(RecvTimeoutError::Disconnected) => panic!("delivery receiver disconnected unexpectedly"),
    }
  }

  fn send(&mut self, drop_in_transit: bool) {
    let req = self.requests.recv_timeout(dilated(MT_WAIT)).expect("receive RequestNext on multi-thread system");
    let seq = self.sent + 1;
    assert_eq!(req.current_seq_nr, seq, "producer requests next sequence");
    self.route.drop_next.store(drop_in_transit, Ordering::SeqCst);
    req.send_next_to.tell(seq * 10);
    self.sent = seq;
    if drop_in_transit {
      self.lost = seq;
      self.dropped_signal.recv_timeout(dilated(MT_WAIT)).expect("drop proxy observes dropped message");
      assert!(self.deliveries.try_recv().is_err(), "dropped message must not be delivered");
    } else if self.delivery.is_none() && self.lost == 0 {
      let d = self.deliveries.recv_timeout(dilated(MT_WAIT)).expect("receive delivery on multi-thread system");
      self.received = d.seq_nr;
      self.delivery = Some(d);
    } else if self.delivery.is_none() && self.lost > 0 && seq > self.lost {
      let d =
        self.deliveries.recv_timeout(dilated(MT_WAIT)).expect("receive gap-resent delivery on multi-thread system");
      self.received = d.seq_nr;
      self.delivery = Some(d);
      self.lost = 0;
    }
  }

  fn confirm(&mut self) {
    let held = self.delivery.take().expect("delivery in flight");
    let n = held.seq_nr;
    held.confirm_to.tell(Confirmed);
    self.confirmed = n;
    let confirmed_first = n == self.first;
    if confirmed_first {
      self.holding = false;
    }
    let triggers_gap = self.lost == n + 1 && self.sent > self.lost;
    let first_ack_resends = confirmed_first && self.lost > n;
    let recovers_lost = triggers_gap || first_ack_resends;
    if (n < self.sent && self.lost != n + 1) || recovers_lost {
      let next = self.deliveries.recv_timeout(dilated(MT_WAIT)).expect("receive next delivery after confirm");
      self.received = next.seq_nr;
      self.delivery = Some(next);
      self.route.open();
      if recovers_lost {
        self.lost = 0;
      }
    } else {
      self.expect_no_delivery();
    }
  }

  fn elapse_scheduler(&self, mut remaining: Duration) {
    let classic = self.system.classic();
    loop {
      while let TickOutcome::Advanced = classic.advance_scheduler_tick() {}
      if remaining.is_zero() {
        break;
      }
      self.clock.0.fetch_add(SCHEDULER_TICK.as_nanos() as u64, Ordering::Relaxed);
      remaining = remaining.saturating_sub(SCHEDULER_TICK);
    }
  }

  fn retry_timer(&mut self) {
    let wait = if self.lost == self.first { RESEND_FIRST } else { RETRY_MAX };
    self.elapse_scheduler(wait + SCHEDULER_TICK);
    let d =
      self.deliveries.recv_timeout(dilated(MT_WAIT)).expect("receive timer-resent delivery on multi-thread system");
    self.received = d.seq_nr;
    self.delivery = Some(d);
    self.lost = 0;
  }

  fn replace_consumer(&mut self) {
    self.route.open();
    self.retired_delivery = self.delivery.take();
    let (deliveries_ref, deliveries) = Self::spawn_channel_receiver::<Delivery<u64>>(&self.system);
    let consumer = Self::spawn_on(&self.system, ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
    let route = Route::to(&consumer);
    let (proxy, dropped_signal) = Self::spawn_proxy(&self.system, &route);
    consumer.tell(ConsumerController::start(deliveries_ref));
    self.producer.tell(ProducerController::register_consumer(proxy));
    self.route = route;
    self.dropped_signal = dropped_signal;
    self.retired_consumer = Some(mem::replace(&mut self.consumer, consumer));
    self.retired_deliveries = Some(mem::replace(&mut self.deliveries, deliveries));
    let d = self.deliveries.recv_timeout(dilated(MT_WAIT)).expect("receive first delivery on replacement consumer");
    self.first = d.seq_nr;
    self.received = d.seq_nr;
    self.confirmed = d.seq_nr - 1;
    self.holding = true;
    self.delivery = Some(d);
  }

  fn late_confirm_from_old_consumer(&mut self) {
    if let Some(mut old) = self.retired_delivery.take() {
      old.confirm_to.tell(Confirmed);
      if let Some(rx) = &self.retired_deliveries {
        while old.seq_nr < self.sent {
          let next = rx.recv_timeout(dilated(MT_WAIT)).expect("receive remaining delivery on retired consumer");
          next.confirm_to.tell(Confirmed);
          old = next;
        }
      }
    }
    if let Some(old_consumer) = self.retired_consumer.take() {
      self.stop(old_consumer);
    }
    self.expect_no_delivery();
  }

  /// Leads the path to a controller that the producer does not know. Two messages, neither of
  /// them first, wait for its `Start`; then the answer to `Resend(0)` is kept back on the path.
  fn reroute_before_association(&mut self) {
    let (deliveries_ref, deliveries) = Self::spawn_channel_receiver::<Delivery<u64>>(&self.system);
    let consumer = Self::spawn_on(&self.system, ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
    self.route.lead_to(&consumer);
    let forwarded = self.route.forwarded();
    for _ in 0..2 {
      let request = self.requests.recv_timeout(dilated(MT_WAIT)).expect("receive RequestNext on multi-thread system");
      self.sent += 1;
      assert_eq!(request.current_seq_nr, self.sent, "producer requests next sequence");
      request.send_next_to.tell(self.sent * 10);
    }
    self.wait_for("two messages before `Start`", |route| route.forwarded() == forwarded + 2);
    self.route.hold();
    consumer.tell(ConsumerController::start(deliveries_ref));
    let former = mem::replace(&mut self.consumer, consumer);
    self.wait_for("the full resend", |route| route.held() == 2);
    self.resent_first = self.route.held_first_seq_nr();
    self.first = self.resent_first;
    // Its last `Ack` would make the producer resend if it came before the full resend
    // (ProducerControllerImpl.scala:529-531).
    self.stop(former);
    self.deliveries = deliveries;
    self.expect_no_delivery();
  }

  fn resent_first_arrives(&mut self) {
    self.route.release_first();
    let delivery = self.deliveries.recv_timeout(dilated(MT_WAIT)).expect("receive the resent first message");
    self.received = delivery.seq_nr;
    self.delivery = Some(delivery);
    self.resent_first = 0;
  }

  fn confirm_while_rest_is_held(&mut self) {
    let delivery = self.delivery.take().expect("delivery in flight");
    self.confirmed = delivery.seq_nr;
    delivery.confirm_to.tell(Confirmed);
    self.expect_no_delivery();
  }

  /// Behind a head in flight the rest waits in the stash. The path stays held until the next
  /// confirmation: its resend would hide a controller that never left `resending`.
  fn resent_rest_arrives(&mut self) {
    self.route.release_held();
    if self.delivery.is_none() {
      self.route.open();
      let delivery = self.deliveries.recv_timeout(dilated(MT_WAIT)).expect("receive the rest of the full resend");
      self.received = delivery.seq_nr;
      self.delivery = Some(delivery);
    }
  }

  fn stop(&self, consumer: ActorRef<ConsumerController<u64>>) {
    self.system.tell(ThreadsGuardianCmd(Box::new(move |ctx| {
      ctx.stop(&consumer);
    })));
  }

  fn wait_for(&self, what: &str, done: impl Fn(&Route) -> bool) {
    let deadline = Instant::now() + dilated(MT_WAIT);
    while !done(&self.route) {
      assert!(Instant::now() < deadline, "the path did not see {what}");
      thread::yield_now();
    }
  }
}

impl Drop for RetryThreadsSession {
  fn drop(&mut self) {
    self.system.terminate();
    let _ = self.terminated.recv_timeout(dilated(MT_WAIT));
  }
}

#[derive(Default)]
struct RetryThreadsDriver {
  session: Option<RetryThreadsSession>,
  action: String,
  mismatch: Mismatch,
}

impl State<RetryThreadsDriver> for Snapshot {
  fn from_driver(driver: &RetryThreadsDriver) -> Result<Self> {
    let session = driver.session.as_ref().expect("init before state");
    Ok(Self {
      state: Observation {
        sent: session.sent,
        delivered: session.delivery.as_ref().map_or(0, |d| d.seq_nr),
        received: session.received,
        confirmed: session.confirmed,
        first: session.first,
        holding: session.holding,
        lost: session.lost,
        resent_first: session.resent_first,
      },
      runtime: Some((driver.action.clone(), Rc::clone(&driver.mismatch))),
    })
  }
}

impl ReplayDriver for RetryThreadsDriver {
  type State = Snapshot;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.action.clear();
    self.action.push_str(step.action_taken());
    match step.action_taken() {
      | "init" => self.session = Some(RetryThreadsSession::new()),
      | "send" => self.session.as_mut().expect("init").send(false),
      | "sendAndDrop" => self.session.as_mut().expect("init").send(true),
      | "confirm" => self.session.as_mut().expect("init").confirm(),
      | "retryTimer" => self.session.as_mut().expect("init").retry_timer(),
      | "replaceConsumer" => self.session.as_mut().expect("init").replace_consumer(),
      | "lateConfirmFromOldConsumer" => self.session.as_mut().expect("init").late_confirm_from_old_consumer(),
      | "rerouteBeforeAssociation" => self.session.as_mut().expect("init").reroute_before_association(),
      | "resentFirstArrives" => self.session.as_mut().expect("init").resent_first_arrives(),
      | "confirmWhileRestIsHeld" => self.session.as_mut().expect("init").confirm_while_rest_is_held(),
      | "resentRestArrives" => self.session.as_mut().expect("init").resent_rest_arrives(),
      | other => return Err(io::Error::other(format!("unexpected retry action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RetryThreadsDriver {
  type State = Snapshot;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn run_retry_threads_mbt(spec: &str, seed: &str, max_steps: usize, driver: RetryThreadsDriver) -> Result {
  let gen_config = RunConfig {
    spec: spec.to_owned(),
    main: Some("typed_delivery_retry".to_owned()),
    init: None,
    step: Some("step".to_owned()),
    max_samples: Some(5),
    max_steps: Some(max_steps),
    seed: seed.to_owned(),
  };
  if spec == SPEC && ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config { test_name: "typed_delivery_retry".to_owned(), gen_config }),
      driver,
    )
  } else {
    run_test(driver, Config { test_name: "typed_delivery_retry".to_owned(), gen_config })
  }
}

fn replay_retry_threads_mutant(mutant_name: &str, seed: &str, max_steps: usize, from: &str, to: &str) -> Divergence {
  let driver = RetryThreadsDriver::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    let entry_id = format!("typed_delivery_retry_contract/mutant/{mutant_name}");
    ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
      .expect_err("mutant must diverge from runtime")
  } else {
    let source = fs::read_to_string(SPEC).expect("read typed_delivery_retry_contract.qnt");
    assert!(source.contains(from), "mutant target `{from}` not found in {SPEC}");
    let temp = tempfile::Builder::new().suffix(".qnt").tempfile().expect("create temp spec");
    let path = temp.path().to_string_lossy().into_owned();
    fs::write(&path, source.replace(from, to)).expect("write retry mutant");
    run_retry_threads_mbt(&path, seed, max_steps, driver).expect_err("mutant must diverge from runtime")
  };
  let detail = format!("{error:#}");
  assert!(
    detail.contains("State invariant failed") || detail.contains("state invariant failed"),
    "mutant `{from}` -> `{to}` must fail state invariant: {detail}"
  );
  let recorded = mismatch.borrow_mut().take();
  recorded.expect("mutant must record a concrete state divergence")
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn delivery_retry_matches_quint_on_threads() {
  run_retry_threads_mbt(SPEC, SEED, 20, RetryThreadsDriver::default())
    .expect("multi-thread delivery retry matches typed_delivery_retry_contract.qnt");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_missing_gap_resend_on_threads() {
  let divergence = replay_retry_threads_mutant(
    "missing_gap_resend",
    SEED,
    20,
    "val triggersGap = lost > 0 and seq > lost and delivered == 0",
    "val triggersGap = false",
  );
  assert_eq!(divergence.action, "send", "gap resend mutant must diverge on send");
  assert_eq!(divergence.model_delivered, 0, "mutant expects no delivery on gap");
  assert_ne!(divergence.actual_delivered, 0, "runtime recovers lost message on gap");
  assert_eq!(divergence.actual_lost, 0, "runtime clears lost after gap resend");
}
