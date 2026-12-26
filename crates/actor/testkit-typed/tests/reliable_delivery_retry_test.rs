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
  fs, io, mem,
  path::Path,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    mpsc::{self, Receiver, RecvTimeoutError},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef as ClassicActorRef,
    error::IllegalArgumentException,
    setup::{ActorSystemSetup, ClockSetup},
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  adapter::classic::ClassicActorRefOps,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  delivery::{Confirmed, ConsumerController, Delivery, ProducerController, RequestNext},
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

  fn elapse(&self, kit: &ActorTestKit, mut remaining: Duration) {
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

/// Spawns a forwarding proxy for `target` that drops messages whenever
/// `drop_next` is true (resetting it to false on each drop).
fn spawn_drop_proxy<M: Clone + Send + Sync + 'static>(
  kit: &ActorTestKit,
  target: ActorRef<M>,
  drop_next: Arc<AtomicBool>,
) -> ActorRef<M> {
  kit.spawn(Behaviors::receive_message(move |msg: M| {
    if drop_next.swap(false, Ordering::SeqCst) {
      return Behaviors::same();
    }
    target.tell(msg);
    Behaviors::same()
  }))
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
  let deliveries = kit.create_test_probe::<Delivery<u64>>();

  // Producer and consumer with window 4; consumer holds seq 1 while we send 2..=4.
  let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
  let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  producer.tell(ProducerController::register_consumer(consumer));

  requests.receive_message().send_next_to.tell(10);
  let d1 = deliveries.receive_message();
  assert_eq!(d1.seq_nr, 1);

  for seq in 2..=4 {
    requests.receive_message().send_next_to.tell(seq * 10);
  }
  // Confirm all 4 and verify every message arrives in order without loss.
  d1.confirm_to.tell(Confirmed);
  for seq in 2..=4 {
    clock.elapse(&kit, Duration::ZERO);
    let d = deliveries.receive_message();
    assert_eq!((d.seq_nr, d.message), (seq, seq * 10));
    d.confirm_to.tell(Confirmed);
  }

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
      },
      runtime: Some((driver.action.clone(), Rc::clone(&driver.mismatch))),
    })
  }
}

struct RetrySession {
  kit: ActorTestKit,
  clock: Arc<ManualClock>,
  producer: ActorRef<ProducerController<u64>>,
  consumer: ActorRef<ConsumerController<u64>>,
  requests: TestProbe<RequestNext<u64>>,
  deliveries: TestProbe<Delivery<u64>>,
  drop_next: Arc<AtomicBool>,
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
}

impl RetrySession {
  fn new() -> Self {
    let (kit, clock) = ManualClock::kit("ReliableDeliveryRetryMbt");
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    let deliveries = kit.create_test_probe::<Delivery<u64>>();
    let producer = kit.spawn(ProducerController::with_resend_first_interval("p", RESEND_FIRST));
    let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
    let drop_next = Arc::new(AtomicBool::new(false));
    let proxy = spawn_drop_proxy(&kit, consumer.clone(), Arc::clone(&drop_next));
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
      drop_next,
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
    }
  }

  fn send(&mut self, drop_in_transit: bool) {
    let req = self.requests.receive_message();
    let seq = self.sent + 1;
    assert_eq!(req.current_seq_nr, seq, "producer requests next sequence");
    self.drop_next.store(drop_in_transit, Ordering::SeqCst);
    req.send_next_to.tell(seq * 10);
    self.sent = seq;
    if drop_in_transit {
      self.lost = seq;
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
    let first_ack_resends = confirmed_first && self.lost == n + 1;
    let recovers_lost = triggers_gap || first_ack_resends;
    if (n < self.sent && self.lost != n + 1) || recovers_lost {
      let next = self.deliveries.receive_message();
      self.received = next.seq_nr;
      self.delivery = Some(next);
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
    self.retired_delivery = self.delivery.take();
    let deliveries = self.kit.create_test_probe::<Delivery<u64>>();
    let consumer = self.kit.spawn(ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
    let drop_next = Arc::new(AtomicBool::new(false));
    let proxy = spawn_drop_proxy(&self.kit, consumer.clone(), Arc::clone(&drop_next));
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    self.producer.tell(ProducerController::register_consumer(proxy));
    self.drop_next = drop_next;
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
  run_retry_mbt(SPEC, "0x2795", 20, RetryDriver::default())
    .expect("delivery retry matches typed_delivery_retry_contract.qnt");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_missing_gap_resend() {
  let divergence = replay_retry_mutant(
    "missing_gap_resend",
    "0x2795",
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
    "0x2795",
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
  drop_next: Arc<AtomicBool>,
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

  fn spawn_drop_proxy_mt<M: Clone + Send + Sync + 'static>(
    system: &ActorSystem<ThreadsGuardianCmd>,
    target: ActorRef<M>,
    drop_next: Arc<AtomicBool>,
  ) -> (ActorRef<M>, Receiver<()>) {
    let (dropped_tx, dropped_rx) = mpsc::channel();
    let proxy = Self::spawn_on(
      system,
      Behaviors::receive_message(move |msg: M| {
        if drop_next.swap(false, Ordering::SeqCst) {
          let _ = dropped_tx.send(());
          return Behaviors::same();
        }
        target.tell(msg);
        Behaviors::same()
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
    let drop_next = Arc::new(AtomicBool::new(false));
    let (proxy, dropped_signal) = Self::spawn_drop_proxy_mt(&system, consumer.clone(), Arc::clone(&drop_next));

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
      drop_next,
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
    self.drop_next.store(drop_in_transit, Ordering::SeqCst);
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
    let first_ack_resends = confirmed_first && self.lost == n + 1;
    let recovers_lost = triggers_gap || first_ack_resends;
    if (n < self.sent && self.lost != n + 1) || recovers_lost {
      let next = self.deliveries.recv_timeout(dilated(MT_WAIT)).expect("receive next delivery after confirm");
      self.received = next.seq_nr;
      self.delivery = Some(next);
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
    self.retired_delivery = self.delivery.take();
    let (deliveries_ref, deliveries) = Self::spawn_channel_receiver::<Delivery<u64>>(&self.system);
    let consumer = Self::spawn_on(&self.system, ConsumerController::with_retry_intervals(4, RETRY_MIN, RETRY_MAX));
    let drop_next = Arc::new(AtomicBool::new(false));
    let (proxy, dropped_signal) = Self::spawn_drop_proxy_mt(&self.system, consumer.clone(), Arc::clone(&drop_next));
    consumer.tell(ConsumerController::start(deliveries_ref));
    self.producer.tell(ProducerController::register_consumer(proxy));
    self.drop_next = drop_next;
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
      self.system.tell(ThreadsGuardianCmd(Box::new(move |ctx| {
        ctx.stop(&old_consumer);
      })));
    }
    self.expect_no_delivery();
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
  run_retry_threads_mbt(SPEC, "0x2795", 20, RetryThreadsDriver::default())
    .expect("multi-thread delivery retry matches typed_delivery_retry_contract.qnt");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_missing_gap_resend_on_threads() {
  let divergence = replay_retry_threads_mutant(
    "missing_gap_resend",
    "0x2795",
    20,
    "val triggersGap = lost > 0 and seq > lost and delivered == 0",
    "val triggersGap = false",
  );
  assert_eq!(divergence.action, "send", "gap resend mutant must diverge on send");
  assert_eq!(divergence.model_delivered, 0, "mutant expects no delivery on gap");
  assert_ne!(divergence.actual_delivered, 0, "runtime recovers lost message on gap");
  assert_eq!(divergence.actual_lost, 0, "runtime clears lost after gap resend");
}
