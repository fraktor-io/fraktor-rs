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

//! `quint-connect` replay of `typed_delivery_retry_interval_contract.qnt` on a real consumer
//! controller: when its `Retry` timer fires (#2394).

use std::{
  cell::RefCell,
  fs, io,
  path::Path,
  rc::Rc,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::Behaviors,
  delivery::{Confirmed, ConsumerController, Delivery, ProducerController, RequestNext},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::reliable_delivery_retry_test::{settle, DebugFilter, ManualClock};

const SPEC: &str = "../typed/specs/interface/typed_delivery_retry_interval_contract.qnt";
const SEED: &str = "0x2394";
const MIN: Duration = Duration::from_millis(200);
const MAX: Duration = Duration::from_millis(450);
/// The step of the clock. All intervals of the model are multiples of it.
const PART: Duration = Duration::from_millis(50);
const TICK: Duration = Duration::from_millis(10);
/// Far beyond any interval, so that the producer sends nothing by itself.
const NEVER: Duration = Duration::from_secs(3600);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  waited: u64,
  confirmed: u64,
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  model: Observation,
  actual: Observation,
}

type Mismatch = Rc<RefCell<Option<Divergence>>>;

#[derive(Debug, Deserialize)]
#[serde(from = "Observation")]
struct Snapshot {
  state: Observation,
  runtime: Option<(String, Mismatch)>,
}

impl From<Observation> for Snapshot {
  fn from(state: Observation) -> Self {
    Self { state, runtime: None }
  }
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
        model: model.state.clone(),
        actual: actual.state.clone(),
      });
    }
    false
  }
}

impl State<IntervalDriver> for Snapshot {
  fn from_driver(driver: &IntervalDriver) -> Result<Self> {
    let session = driver.session.as_ref().expect("init before state");
    Ok(Self {
      state: Observation { waited: session.waited, confirmed: session.confirmed },
      runtime: Some((driver.action.clone(), Rc::clone(&driver.mismatch))),
    })
  }
}

struct IntervalSession {
  kit: ActorTestKit,
  clock: Arc<ManualClock>,
  consumer: ActorRef<ConsumerController<u64>>,
  requests: TestProbe<RequestNext<u64>>,
  deliveries: TestProbe<Delivery<u64>>,
  /// The retries that reached the producer controller.
  retries: Arc<AtomicU64>,
  waited: u64,
  confirmed: u64,
}

impl IntervalSession {
  fn new() -> Self {
    let (kit, clock) = ManualClock::kit("ReliableDeliveryRetryIntervalMbt");
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    let deliveries = kit.create_test_probe::<Delivery<u64>>();
    let retries = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&retries);
    let producer = kit.spawn(Behaviors::intercept(
      move || {
        let seen = Arc::clone(&seen);
        DebugFilter(move |message: &str| {
          if message.contains("Register(") || message.contains("via_timeout: true") {
            seen.fetch_add(1, Ordering::SeqCst);
          }
          true
        })
      },
      ProducerController::with_resend_first_interval("p", NEVER),
    ));
    let consumer = kit.spawn(ConsumerController::with_retry_intervals(4, MIN, MAX));
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    consumer.tell(ConsumerController::register_to_producer_controller(producer));
    settle(&kit);
    assert_eq!(retries.swap(0, Ordering::SeqCst), 1, "the registration itself reached the producer");
    Self { kit, clock, consumer, requests, deliveries, retries, waited: 0, confirmed: 0 }
  }

  /// Lets time pass until a retry reaches the producer or `limit` is over. Returns the time that
  /// it took, without the ticks by which the scheduler is late, or 0 for no retry.
  fn wait_for_retry(&self, limit: Duration) -> u64 {
    let mut passed = Duration::ZERO;
    while passed < limit {
      self.clock.elapse(&self.kit, TICK);
      settle(&self.kit);
      passed += TICK;
      match self.retries.swap(0, Ordering::SeqCst) {
        | 0 => {},
        | 1 => return u64::try_from(passed.as_millis() / PART.as_millis() * PART.as_millis()).expect("milliseconds"),
        | several => panic!("{several} retries at once"),
      }
    }
    0
  }

  fn start(&self) {
    self.consumer.tell(ConsumerController::start(self.deliveries.actor_ref().clone()));
    settle(&self.kit);
  }

  fn message_is_confirmed(&mut self) {
    let request = self.requests.receive_message();
    request.send_next_to.tell(request.current_seq_nr);
    let delivery = self.deliveries.receive_message();
    delivery.confirm_to.tell(Confirmed);
    settle(&self.kit);
    self.confirmed = delivery.seq_nr;
  }
}

impl Drop for IntervalSession {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

#[derive(Default)]
struct IntervalDriver {
  session: Option<IntervalSession>,
  action: String,
  mismatch: Mismatch,
}

impl ReplayDriver for IntervalDriver {
  type State = Snapshot;

  fn step(&mut self, step: &dyn StepView) -> Result {
    step.action_taken().clone_into(&mut self.action);
    if self.action == "init" {
      self.session = Some(IntervalSession::new());
      return Ok(());
    }
    let session = self.session.as_mut().expect("init before a step");
    session.waited = 0;
    match self.action.as_str() {
      | "partPasses" => session.waited = session.wait_for_retry(PART),
      | "retryFires" => session.waited = session.wait_for_retry(MAX * 2),
      | "start" => session.start(),
      | "messageIsConfirmed" => session.message_is_confirmed(),
      | other => return Err(io::Error::other(format!("unexpected interval action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for IntervalDriver {
  type State = Snapshot;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn config(spec: &str) -> Config<RunConfig> {
  Config {
    test_name: "typed_delivery_retry_interval".to_owned(),
    gen_config: RunConfig {
      spec: spec.to_owned(),
      main: Some("typed_delivery_retry_interval".to_owned()),
      init: None,
      step: Some("step".to_owned()),
      max_samples: Some(5),
      max_steps: Some(20),
      seed: SEED.to_owned(),
    },
  }
}

fn cached() -> bool {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache
}

fn replay_mutant(name: &str, from: &str, to: &str) -> Divergence {
  let driver = IntervalDriver::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error = if cached() {
    let entry = format!("typed_delivery_retry_interval_contract/mutant/{name}");
    ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
  } else {
    let source = fs::read_to_string(SPEC).expect("read the interval contract");
    assert!(source.contains(from), "mutant target `{from}` not found in {SPEC}");
    let temp = tempfile::Builder::new().suffix(".qnt").tempfile().expect("create temp spec");
    fs::write(temp.path(), source.replace(from, to)).expect("write interval mutant");
    run_test(driver, config(&temp.path().to_string_lossy()))
  }
  .expect_err("mutant must diverge from runtime");
  let recorded = mismatch.borrow_mut().take();
  recorded.unwrap_or_else(|| panic!("mutant must record a state divergence: {error:#}"))
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn retry_interval_matches_quint() {
  let driver = IntervalDriver::default();
  let replayed = if cached() {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config(SPEC), driver)
  } else {
    run_test(driver, config(SPEC))
  };
  replayed.expect("the retry interval matches typed_delivery_retry_interval_contract.qnt");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_growth_before_start() {
  let divergence = replay_mutant("growth_before_start", "val growing = started", "val growing = true");
  assert_eq!(divergence.action, "retryFires");
  assert_eq!(divergence.model.confirmed, 0, "the consumer has not been started");
  assert!(divergence.model.waited > divergence.actual.waited, "mutant waits longer than the runtime: {divergence:?}");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_start_that_keeps_the_timer() {
  let divergence =
    replay_mutant("start_keeps_the_timer", "val elapsedAfterStart = 0", "val elapsedAfterStart = elapsed");
  assert_eq!(divergence.action, "retryFires");
  assert_eq!((divergence.model.waited, divergence.actual.waited), (150, 200), "runtime starts the timer anew");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_extended_window_that_keeps_the_timer() {
  let divergence = replay_mutant(
    "extended_window_keeps_the_timer",
    "val restarts = interval != MIN or extendsWindow",
    "val restarts = interval != MIN",
  );
  assert_eq!(divergence.action, "retryFires");
  assert_eq!((divergence.model.waited, divergence.actual.waited), (150, 200), "runtime starts the timer anew");
}
