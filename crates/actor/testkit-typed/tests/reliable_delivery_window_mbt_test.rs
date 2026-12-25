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

//! Real-path `quint-connect` MBT replays and exact-divergence negative controls
//! for `typed_delivery_window_contract.qnt` (#2615).

use std::{
  cell::RefCell,
  fs, io, mem,
  panic::{catch_unwind, AssertUnwindSafe},
  path::Path,
  rc::Rc,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  error::IllegalArgumentException,
  setup::{ActorSystemSetup, ClockSetup},
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behaviors, SupervisorStrategy},
  delivery::{Confirmed, ConsumerController, Delivery, ProducerController, RequestNext},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestKitSettings};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../typed/specs/interface/typed_delivery_window_contract.qnt";
const SCHEDULER_TICK: Duration = Duration::from_millis(10);
const RETRY_MIN: Duration = Duration::from_millis(100);
const RETRY_MAX: Duration = Duration::from_millis(500);

#[derive(Default)]
struct WindowClock(AtomicU64);

impl Clock for WindowClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::Relaxed))
  }
}

impl WindowClock {
  fn kit(name: &str) -> (ActorTestKit, Arc<Self>) {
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

fn spawn_supervised_consumer(kit: &ActorTestKit, size: u32) -> ActorRef<ConsumerController<u64>> {
  let behavior = Behaviors::supervise(ConsumerController::with_retry_intervals(size, RETRY_MIN, RETRY_MAX))
    .on_failure::<IllegalArgumentException>(SupervisorStrategy::stop());
  kit.spawn(behavior)
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WindowObservation {
  window_size: u64,
  sent: u64,
  delivered: u64,
  confirmed: u64,
  consumer_failed: bool,
}

#[derive(Debug)]
struct WindowDivergence {
  action: String,
  model_failed: bool,
  actual_failed: bool,
}

type WindowMismatch = Rc<RefCell<Option<WindowDivergence>>>;

#[derive(Debug, Deserialize)]
#[serde(from = "WindowObservation")]
struct WindowSnapshot {
  state: WindowObservation,
  runtime: Option<(String, WindowMismatch)>,
}

impl From<WindowObservation> for WindowSnapshot {
  fn from(state: WindowObservation) -> Self {
    Self { state, runtime: None }
  }
}

impl PartialEq for WindowSnapshot {
  fn eq(&self, other: &Self) -> bool {
    if self.state == other.state {
      return true;
    }
    let (model, actual) = if self.runtime.is_some() { (other, self) } else { (self, other) };
    if let Some((action, mismatch)) = &actual.runtime {
      mismatch.borrow_mut().get_or_insert(WindowDivergence {
        action: action.clone(),
        model_failed: model.state.consumer_failed,
        actual_failed: actual.state.consumer_failed,
      });
    }
    false
  }
}

impl State<WindowDriver> for WindowSnapshot {
  fn from_driver(driver: &WindowDriver) -> Result<Self> {
    let session = driver.session.as_ref().expect("init before state");
    Ok(Self {
      state: WindowObservation {
        window_size: session.window_size,
        sent: session.sent,
        delivered: session.delivery.as_ref().map_or(0, |d| d.seq_nr),
        confirmed: session.confirmed,
        consumer_failed: session.consumer_failed,
      },
      runtime: Some((driver.action.clone(), Rc::clone(&driver.mismatch))),
    })
  }
}

struct WindowSession {
  kit: ActorTestKit,
  clock: Arc<WindowClock>,
  producer: ActorRef<ProducerController<u64>>,
  consumer: ActorRef<ConsumerController<u64>>,
  watcher: TestProbe<()>,
  requests: TestProbe<RequestNext<u64>>,
  deliveries: TestProbe<Delivery<u64>>,
  retired: Vec<ActorRef<ConsumerController<u64>>>,
  retired_probes: Vec<TestProbe<Delivery<u64>>>,
  delivery: Option<Delivery<u64>>,
  window_size: u64,
  sent: u64,
  confirmed: u64,
  consumer_failed: bool,
}

impl WindowSession {
  fn new(window_size: u32) -> Self {
    let (kit, clock) = WindowClock::kit("ReliableDeliveryWindowMbt");
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    let deliveries = kit.create_test_probe::<Delivery<u64>>();
    let watcher = kit.create_test_probe::<()>();
    let producer = kit.spawn(ProducerController::create("p-window"));
    let consumer = spawn_supervised_consumer(&kit, window_size);
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    Self {
      kit,
      clock,
      producer,
      consumer,
      watcher,
      requests,
      deliveries,
      retired: Vec::new(),
      retired_probes: Vec::new(),
      delivery: None,
      window_size: u64::from(window_size),
      sent: 0,
      confirmed: 0,
      consumer_failed: false,
    }
  }

  fn poll_failed(&mut self, wait: Duration) -> bool {
    if self.consumer_failed {
      return true;
    }
    let scaled = TestKitSettings::new().dilated(wait);
    if catch_unwind(AssertUnwindSafe(|| self.watcher.expect_terminated_within(&self.consumer, scaled))).is_ok() {
      self.consumer_failed = true;
    }
    self.consumer_failed
  }

  fn send(&mut self) {
    let req = self.requests.receive_message();
    let seq = self.sent + 1;
    assert_eq!(req.current_seq_nr, seq, "producer requests next sequence");
    req.send_next_to.tell(seq);
    self.sent = seq;
    if self.delivery.is_none() {
      let d = self.deliveries.receive_message();
      self.delivery = Some(d);
    }
  }

  fn confirm(&mut self) {
    let held = self.delivery.take().expect("delivery in flight");
    let n = held.seq_nr;
    held.confirm_to.tell(Confirmed);
    self.confirmed = n;
    if self.window_size == 0 {
      assert!(self.poll_failed(Duration::from_millis(200)), "window 0 must fail consumer on first confirmation");
      return;
    }
    if n < self.sent {
      let next = self.deliveries.receive_message();
      self.delivery = Some(next);
    } else {
      self.poll_failed(Duration::from_millis(30));
    }
  }

  fn replace_with_window_one(&mut self) {
    drop(self.delivery.take());
    let deliveries = self.kit.create_test_probe::<Delivery<u64>>();
    let consumer = spawn_supervised_consumer(&self.kit, 1);
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    consumer.tell(ConsumerController::register_to_producer_controller(self.producer.clone()));
    let old_consumer = mem::replace(&mut self.consumer, consumer);
    let old_probe = mem::replace(&mut self.deliveries, deliveries);
    self.retired.push(old_consumer);
    self.retired_probes.push(old_probe);
    self.window_size = 1;
    self.confirmed = 0;
    self.consumer_failed = false;
    let first = self.deliveries.receive_message();
    assert_eq!(first.seq_nr, 1, "replacement consumer receives first unconfirmed seq 1");
    self.delivery = Some(first);
  }

  fn retry_request(&mut self) {
    self.clock.elapse(&self.kit, RETRY_MAX + SCHEDULER_TICK);
    self.poll_failed(Duration::from_millis(50));
  }
}

impl Drop for WindowSession {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

#[derive(Default)]
struct WindowDriver {
  session: Option<WindowSession>,
  action: String,
  mismatch: WindowMismatch,
}

impl ReplayDriver for WindowDriver {
  type State = WindowSnapshot;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.action.clear();
    self.action.push_str(step.action_taken());
    match step.action_taken() {
      | "init" => self.session = Some(WindowSession::new(4)),
      | "initWindowZero" => self.session = Some(WindowSession::new(0)),
      | "send" => self.session.as_mut().expect("init").send(),
      | "confirm" => self.session.as_mut().expect("init").confirm(),
      | "replaceWithWindowOne" => self.session.as_mut().expect("init").replace_with_window_one(),
      | "retryRequest" => self.session.as_mut().expect("init").retry_request(),
      | "idleAfterFailure" => {
        assert!(self.session.as_ref().expect("init").consumer_failed, "idleAfterFailure only after consumer failure");
      },
      | other => return Err(io::Error::other(format!("unexpected window action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for WindowDriver {
  type State = WindowSnapshot;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn run_window_mbt(
  spec: &str,
  init: &str,
  step: &str,
  seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: WindowDriver,
) -> Result {
  let gen_config = RunConfig {
    spec: spec.to_owned(),
    main: Some("typed_delivery_window".to_owned()),
    init: Some(init.to_owned()),
    step: Some(step.to_owned()),
    max_samples: Some(max_samples),
    max_steps: Some(max_steps),
    seed: seed.to_owned(),
  };
  let config = Config { test_name: "typed_delivery_window".to_owned(), gen_config };
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    return ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver);
  }
  run_test(driver, config)
}

#[expect(
  clippy::too_many_arguments,
  reason = "test helper forwards Quint replay parameters plus deterministic cache mutant name"
)]
fn replay_window_mutant(
  mutant_name: &str,
  init: &str,
  step: &str,
  seed: &str,
  max_samples: usize,
  max_steps: usize,
  from: &str,
  to: &str,
) -> WindowDivergence {
  let driver = WindowDriver::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    let entry_id = format!("typed_delivery_window_contract/mutant/{mutant_name}");
    ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
      .expect_err("mutant must diverge from runtime")
  } else {
    let source = fs::read_to_string(SPEC).expect("read typed_delivery_window_contract.qnt");
    assert!(source.contains(from), "mutant target `{from}` not found in {SPEC}");
    let temp = tempfile::Builder::new().suffix(".qnt").tempfile().expect("create temp spec");
    let path = temp.path().to_string_lossy().into_owned();
    fs::write(&path, source.replace(from, to)).expect("write window mutant");
    run_window_mbt(&path, init, step, seed, max_samples, max_steps, driver)
      .expect_err("mutant must diverge from runtime")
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
fn delivery_window_zero_matches_quint() {
  run_window_mbt(SPEC, "initWindowZero", "stepZero", "0x2615", 1, 5, WindowDriver::default())
    .expect("window 0 delivery matches typed_delivery_window_contract.qnt");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_window_zero_confirm_guard_mutant() {
  let divergence = replay_window_mutant(
    "window_zero_confirm_guard",
    "initWindowZero",
    "stepZero",
    "0x2615",
    1,
    5,
    "val advertises = confirmedFirst or extendsWindow",
    "val advertises = (confirmedFirst and n <= consumerThrough) or extendsWindow",
  );
  assert_eq!(divergence.action, "confirm", "window 0 guard mutant must diverge on confirm");
  assert!(!divergence.model_failed, "mutant expects window 0 confirm not to fail");
  assert!(divergence.actual_failed, "runtime fails consumer controller on window 0 confirm");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn delivery_window_one_replacement_matches_quint() {
  run_window_mbt(SPEC, "init", "step", "0x2616", 12, 12, WindowDriver::default())
    .expect("window 1 replacement matches typed_delivery_window_contract.qnt");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_missing_retry_request_precondition_mutant() {
  let divergence = replay_window_mutant(
    "missing_retry_request_precondition",
    "init",
    "step",
    "0x2616",
    12,
    12,
    "val fails = confirmed > consumerThrough",
    "val fails = false",
  );
  assert_eq!(divergence.action, "retryRequest", "retry precondition mutant must diverge on retryRequest");
  assert!(!divergence.model_failed, "mutant expects retryRequest past window not to fail");
  assert!(divergence.actual_failed, "runtime fails consumer controller on invalid retryRequest");
}
