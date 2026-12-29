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

//! Replays the contract for a message that cannot be read once on the producer and consumer controllers,
//! under a supervisor that resumes (#3168).

use std::{
  mem::take,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behaviors, SupervisorStrategy},
  delivery::{Confirmed, ConsumerController, Delivery, ProducerController, ProducerControllerSettings, RequestNext},
};
use fraktor_testkit_itf::replay::ReplayDriver;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, Step,
};
use serde::Deserialize;

use super::{
  reliable_delivery_chunked_test::{order_serialization, Order, UnreadableOnce},
  reliable_delivery_path::{number, Inbox, NEVER, TICK},
  reliable_delivery_retry_test::{settle, DebugFilter, ManualClock},
  reliable_delivery_walk::{
    cached, divergences, mutant_copy, replay_cached, replay_cached_mutant, Divergence, Snapshot, Walk, WalkDriver,
  },
};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_delivery_failed_read_contract.qnt";
const SEED: &str = "0x3168";
const SHORTEST: Duration = Duration::from_millis(200);
const LONGEST: Duration = Duration::from_millis(450);
/// All intervals of the model are multiples of it.
const PART: u128 = 50;

/// What a retry sends to the producer controller.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Retry {
  NotRetried,
  Registered,
  Asked(u64),
}

/// The part of the model's state that shows at the producer controller, at the consumer and on the clock.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Seen {
  delivered: u64,
  waited: u64,
  retry: Retry,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  state: Seen,
}

/// The message with sequence `seq` is one byte that stands for `seq`.
struct FailedReadWalk {
  kit: ActorTestKit,
  clock: Arc<ManualClock>,
  requests: Inbox<RequestNext<Order>>,
  deliveries: Inbox<Delivery<Order>>,
  delivery: Option<Delivery<Order>>,
  /// The retries that reached the producer controller.
  retries: Arc<Mutex<Vec<Retry>>>,
  unreadable_once: UnreadableOnce,
  sent: u8,
  waited: u64,
  retry: Retry,
}

impl FailedReadWalk {
  fn send(&mut self, readable: bool) {
    self.sent += 1;
    let message = vec![self.sent];
    if !readable {
      self.unreadable_once.lock().expect("unreadable bytes").replace(message.clone());
    }
    let mut request = self.requests.take().expect("a request for a message");
    // A new registration asks again for the same message.
    while let Some(later) = self.requests.take() {
      request = later;
    }
    assert_eq!(request.current_seq_nr, u64::from(self.sent), "sequence requested next");
    request.send_next_to.tell(Order(message));
    settle(&self.kit);
  }

  fn confirm(&mut self) {
    self.delivery.take().expect("a delivery in flight").confirm_to.tell(Confirmed);
    settle(&self.kit);
  }

  /// Lets time pass until a retry reaches the producer controller. The time leaves out the ticks by
  /// which the scheduler is late.
  fn wait_for_retry(&mut self) {
    let mut passed = Duration::ZERO;
    while passed < LONGEST * 2 {
      self.clock.elapse(&self.kit, TICK);
      settle(&self.kit);
      passed += TICK;
      let mut retries = take(&mut *self.retries.lock().expect("retries"));
      if let Some(retry) = retries.pop() {
        assert!(retries.is_empty(), "several retries at once: {retries:?}");
        self.waited = u64::try_from(passed.as_millis() / PART * PART).expect("milliseconds");
        self.retry = retry;
        return;
      }
    }
  }
}

impl Walk for FailedReadWalk {
  type Observation = Observation;

  fn begin() -> Self {
    let unreadable_once = UnreadableOnce::default();
    let setup = ActorSystemSetup::empty().with_setup(order_serialization(Arc::clone(&unreadable_once)));
    let (kit, clock) = ManualClock::kit_with("ReliableDeliveryFailedReadMbt", setup);
    let requests = Inbox::new(&kit);
    let deliveries = Inbox::new(&kit);
    let retries = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&retries);
    let settings =
      ProducerControllerSettings { chunk_large_messages_bytes: 2, resend_first_interval: NEVER, ..Default::default() };
    let producer: ActorRef<ProducerController<Order>> = kit.spawn(Behaviors::intercept(
      move || {
        let seen = Arc::clone(&seen);
        DebugFilter(move |message: &str| {
          if message.contains("Register(") {
            seen.lock().expect("retries").push(Retry::Registered);
          } else if message.contains("via_timeout: true") {
            seen.lock().expect("retries").push(Retry::Asked(number(message, "confirmed: ")));
          }
          true
        })
      },
      ProducerController::with_settings("p", settings),
    ));
    producer.tell(ProducerController::start(requests.actor_ref.clone()));
    let controller = ConsumerController::with_retry_intervals(20, SHORTEST, LONGEST);
    let consumer = kit.spawn(Behaviors::supervise(controller).on_failure_any(SupervisorStrategy::resume()));
    consumer.tell(ConsumerController::start(deliveries.actor_ref.clone()));
    consumer.tell(ConsumerController::register_to_producer_controller(producer));
    settle(&kit);
    assert_eq!(take(&mut *retries.lock().expect("retries")), [Retry::Registered], "the registration itself");
    Self {
      kit,
      clock,
      requests,
      deliveries,
      delivery: None,
      retries,
      unreadable_once,
      sent: 0,
      waited: 0,
      retry: Retry::NotRetried,
    }
  }

  fn perform(&mut self, action: &str) -> bool {
    (self.waited, self.retry) = (0, Retry::NotRetried);
    match action {
      | "readableArrives" | "readableIsHeld" => self.send(true),
      | "unreadableArrives" | "unreadableIsHeld" => self.send(false),
      | "confirm" => self.confirm(),
      | "retryFires" => self.wait_for_retry(),
      | _ => return false,
    }
    if self.delivery.is_none() {
      self.delivery = self.deliveries.take();
    }
    true
  }

  fn observe(&self) -> Observation {
    let delivered = self.delivery.as_ref().map_or(0, |delivery| {
      assert_eq!(delivery.message.0, [u8::try_from(delivery.seq_nr).expect("a short walk")]);
      delivery.seq_nr
    });
    Observation { state: Seen { delivered, waited: self.waited, retry: self.retry.clone() } }
  }
}

impl Drop for FailedReadWalk {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

impl Driver for WalkDriver<FailedReadWalk> {
  type State = Snapshot<Observation>;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn config(spec: &str) -> Config<RunConfig> {
  Config {
    test_name: "typed_delivery_failed_read_contract".to_owned(),
    gen_config: RunConfig {
      spec: spec.to_owned(),
      main: Some("typed_delivery_failed_read_contract".to_owned()),
      init: None,
      step: Some("walk".to_owned()),
      max_samples: Some(12),
      max_steps: Some(24),
      seed: SEED.to_owned(),
    },
  }
}

fn run_mbt(spec: &str, driver: WalkDriver<FailedReadWalk>) -> Result {
  let config = config(spec);
  if cached() {
    return replay_cached(&config, driver);
  }
  run_test(driver, config)
}

fn assert_rejects_mutants(spec: &str, name: &str, from: &str, to: &str, driver: WalkDriver<FailedReadWalk>) -> Result {
  if cached() {
    return replay_cached_mutant(spec, name, driver);
  }
  let copy = mutant_copy(spec, from, to);
  run_mbt(copy.path().to_str().expect("a UTF-8 path"), driver)
}

fn mutant(name: &str, from: &str, to: &str) -> Vec<Divergence<Observation>> {
  let (driver, judge) = WalkDriver::judging();
  let replayed = assert_rejects_mutants(SPEC, name, from, to, driver);
  divergences(replayed, &judge)
}

/// The interval has grown to 450 ms when the message arrives that cannot be read.
///
/// `ConsumerControllerImpl.scala:308` resets the timer before `:498-504` reads the message, and
/// `:233-266` keeps the interval outside the state that a resume goes back to.
#[test]
fn a_failed_read_leaves_the_retry_interval_reset() {
  let mut walk = FailedReadWalk::begin();
  for action in ["readableArrives", "confirm", "retryFires", "retryFires"] {
    assert!(walk.perform(action));
  }
  assert_eq!(walk.observe().state, Seen { delivered: 0, waited: 300, retry: Retry::Asked(1) });
  assert!(walk.perform("unreadableArrives"));
  assert_eq!(walk.observe().state, Seen { delivered: 0, waited: 0, retry: Retry::NotRetried });
  assert!(walk.perform("retryFires"));
  assert_eq!(walk.observe().state, Seen { delivered: 2, waited: 200, retry: Retry::Asked(1) });
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn failed_reads_match_quint() {
  run_mbt(SPEC, WalkDriver::<FailedReadWalk>::default())
    .expect("a failed read matches typed_delivery_failed_read_contract.qnt");
}

// ConsumerControllerImpl.scala:601-604, StashBufferImpl.scala:204-212
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_failed_read_that_undoes_the_confirmation() {
  for divergence in mutant(
    "confirmation_undone",
    "val failed = failToRead(done)",
    "val failed = failToRead({ ...done, confirmed: s.confirmed })",
  ) {
    let (model, actual) = (divergence.model.state, divergence.actual.state);
    assert_eq!((divergence.action.as_str(), model.waited), ("retryFires", actual.waited));
    let (Retry::Asked(undone), Retry::Asked(kept)) = (&model.retry, &actual.retry) else {
      panic!("both retries ask with a confirmation: {model:?} {actual:?}");
    };
    assert!(undone < kept, "the runtime keeps the confirmation before the failure: {undone} {kept}");
  }
}

// ConsumerControllerImpl.scala:233-266, 308
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_failed_read_that_keeps_the_retry_interval() {
  for divergence in mutant(
    "interval_kept",
    "{ ...s, unread: true, interval: SHORTEST }",
    "{ ...s, unread: true, interval: s.interval }",
  ) {
    let (model, actual) = (divergence.model.state, divergence.actual.state);
    assert_eq!((divergence.action.as_str(), &model.retry), ("retryFires", &actual.retry));
    assert!([300, 450].contains(&model.waited), "the mutant waits for the grown interval: {model:?}");
    assert_eq!(actual.waited, 200, "the runtime waits for the shortest interval");
  }
}
