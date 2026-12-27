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

//! Real-path `quint-connect` replay + specific-divergence negative controls for
//! `unfold_resource_detached_cleanup_contract.qnt` (#2749).

use std::{
  cell::Cell,
  env,
  future::Future,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{lazy_future_unfold::UnfoldResourceSourceAsync, SourceStage},
  shape::InletId,
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, replay_cached_runs, replay_mbt, Mutant};

const SPEC: &str =
  concat!(env!("CARGO_MANIFEST_DIR"), "/specs/interface/unfold_resource_detached_cleanup_contract.qnt");

/// The runs with their number of states.
const RUNS: &[(&str, usize)] = &[
  ("cancelAndWakeUnderLockClosesWithoutReentrancyTest", 5),
  ("cancelAndSystemDropStillClosesTest", 5),
  ("restsAfterTheWakeTest", 6),
  ("restsAfterTheSystemDropTest", 6),
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  res_open: bool,
  read_pending: bool,
  stage_cancelled: bool,
  wake_reentrant: bool,
  close_ran: bool,
}

thread_local! {
  /// Whether this thread is waking the read while it holds the lock of the gate.
  static WAKES_UNDER_LOCK: Cell<bool> = const { Cell::new(false) };
}

#[derive(Default)]
struct GateInner {
  ready: bool,
  waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct SharedGate {
  inner: Arc<Mutex<GateInner>>,
  reentrant: Arc<AtomicBool>,
}

struct GateFuture {
  gate: SharedGate,
  pending: Arc<AtomicBool>,
}

/// The read is over once it has ended or was dropped.
impl Drop for GateFuture {
  fn drop(&mut self) {
    self.pending.store(false, Ordering::SeqCst);
  }
}

impl Future for GateFuture {
  type Output = Result<Option<i32>, StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if WAKES_UNDER_LOCK.get() {
      self.gate.reentrant.store(true, Ordering::SeqCst);
      return Poll::Ready(Ok(None));
    }
    // Another thread may still hold the lock around its wake.
    let mut guard = self.gate.inner.lock().expect("gate");
    if guard.ready {
      Poll::Ready(Ok(None))
    } else {
      guard.waker = Some(cx.waker().clone());
      Poll::Pending
    }
  }
}

struct CancelSink;

impl InHandler for CancelSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _ = cx.grab::<i32>(InletId::new(0))?;
    Ok(())
  }
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|v| v.parse::<f64>().ok())
    .filter(|v| v.is_finite() && *v > 0.0)
    .unwrap_or(1.0);
  duration.mul_f64(factor)
}

fn start_pooled(name: &str) -> ActorSystem {
  let boundary = Arc::new(ChannelBoundary::new());
  let dispatchers = [
    (DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().expect("default")),
    (INTERNAL_DISPATCHER_ID, boundary.internal_dispatcher_executor_factory().expect("internal")),
  ]
  .into_iter()
  .fold(Dispatchers::with_defaults(), |all, (id, factory)| all.with_executor(id, factory, Throughput::new(5)));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, boundary, setup)
}

#[derive(Default)]
struct CleanupDriver {
  system: Option<ActorSystem>,
  supervisor: Option<StreamSupervisor>,
  graph: Option<GraphInterpreter>,
  gate: SharedGate,
  res_open: Arc<AtomicBool>,
  read_pending: Arc<AtomicBool>,
  stage_cancelled: bool,
  close_ran: Arc<AtomicBool>,
}

impl CleanupDriver {
  fn start_stage(&mut self) {
    let system = start_pooled("UnfoldDetachedMbt");
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let res_open = self.res_open.clone();
    let read_pending = self.read_pending.clone();
    let close_ran = self.close_ran.clone();
    let gate = self.gate.clone();

    let stage = UnfoldResourceSourceAsync::new(
      move || {
        let open = res_open.clone();
        Box::pin(async move {
          open.store(true, Ordering::SeqCst);
          Ok(42_u32)
        })
      },
      move |_r: &u32| {
        read_pending.store(true, Ordering::SeqCst);
        Box::pin(GateFuture { gate: gate.clone(), pending: read_pending.clone() })
      },
      move |_r: u32| {
        let closed = close_ran.clone();
        Box::pin(async move {
          closed.store(true, Ordering::SeqCst);
          Ok(())
        })
      },
    );
    let env = MaterializationEnv::empty().with_supervisor(supervisor.clone());
    let attrs = Attributes::none();
    let (src_logic, _) = stage.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).expect("src");
    let mut sink_logic = StageLogic::new(vec![0], vec![]);
    sink_logic.set_in_handler(0, Box::new(CancelSink));
    let mut graph =
      GraphInterpreter::new(vec![src_logic, sink_logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    graph.init();
    graph.execute(100);
    self.system = Some(system);
    self.supervisor = Some(supervisor);
    self.graph = Some(graph);
  }
}

impl ReplayDriver for CleanupDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "CreateResource" => {
        self.start_stage();
        let graph = self.graph.as_mut().expect("graph");
        let _ = graph.run_async_inputs(16, 100);
        graph.execute(100);
      },
      | "StartRead" => {
        let graph = self.graph.as_mut().expect("graph");
        graph
          .with_stage_context(1, |cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol))
          .expect("stage")
          .expect("pull");
        let _ = graph.run_async_inputs(16, 100);
        graph.execute(100);
      },
      | "CancelWhileReading" => {
        let graph = self.graph.as_mut().expect("graph");
        graph.try_abort(StreamError::from_message("cancel"));
        self.stage_cancelled = true;
      },
      | "WakeReadUnderLock" => {
        // Hold the shared mutex across `waker.wake()` — the pre-fix inline runner would re-enter
        // `GateFuture::poll` on the same thread and set `wake_reentrant = true` (or deadlock).
        {
          let mut guard = self.gate.inner.lock().expect("gate");
          guard.ready = true;
          if let Some(waker) = guard.waker.take() {
            WAKES_UNDER_LOCK.set(true);
            waker.wake();
            WAKES_UNDER_LOCK.set(false);
          }
        }
        let deadline = Instant::now() + dilated(Duration::from_secs(3));
        while !self.close_ran.load(Ordering::SeqCst) && Instant::now() < deadline {
          thread::sleep(dilated(Duration::from_millis(2)));
        }
      },
      | "DropSystemWhileReading" => {
        self.graph.take();
        self.supervisor.take();
        self.system.take();
        drop(self.gate.inner.lock().expect("gate").waker.take());
        let deadline = Instant::now() + dilated(Duration::from_secs(3));
        while !self.close_ran.load(Ordering::SeqCst) && Instant::now() < deadline {
          thread::sleep(dilated(Duration::from_millis(2)));
        }
      },
      // The stage has stopped and the read is over: nothing is done, and the state is compared again.
      | "Idle" => {},
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(Observation {
      res_open: self.res_open.load(Ordering::SeqCst),
      read_pending: self.read_pending.load(Ordering::SeqCst),
      stage_cancelled: self.stage_cancelled,
      wake_reentrant: self.gate.reentrant.load(Ordering::SeqCst),
      close_ran: self.close_ran.load(Ordering::SeqCst),
    })
  }
}

impl Driver for CleanupDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<CleanupDriver> for Observation {
  fn from_driver(driver: &CleanupDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unfold_resource_detached_cleanup_replays_all_runs() {
  replay_mbt(SPEC, RUNS, CleanupDriver::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn unfold_resource_detached_cleanup_follows_the_cached_runs() {
  replay_cached_runs("unfold_resource_detached_cleanup_contract", RUNS, CleanupDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unfold_resource_detached_cleanup_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugInlineWakeUnderLockReenters",
      run: "cancelAndWakeUnderLockWitnessTest",
      edits: &[(
        "s' = { ...s, readPending: false, wakeReentrant: false, closeRan: true },",
        "s' = { ...s, readPending: false, wakeReentrant: true, closeRan: true },",
      )],
      violates: ("noReentrantWake", "wakeReadUnderLock"),
      diverges: "cancelAndWakeUnderLockWitnessTest step 4 WakeReadUnderLock.wakeReentrant: expected true, got false",
    },
    Mutant {
      name: "BugDropDiscardsClose",
      run: "cancelAndSystemDropWitnessTest",
      edits: &[(
        "s' = { ...s, readPending: false, closeRan: true },",
        "s' = { ...s, readPending: false, closeRan: false },",
      )],
      violates: ("cleanupRunsAfterWake", "dropSystemWhileReading"),
      diverges: "cancelAndSystemDropWitnessTest step 4 DropSystemWhileReading.closeRan: expected false, got true",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, CleanupDriver::default);
}
