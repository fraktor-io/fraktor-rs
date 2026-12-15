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

//! Replays the timeout exit runs of `specs/coordinated_shutdown_system.qnt`
//! on an actor system, on a host with a wait clock and on one without (#144).
//!
//! The binary links its own host, whose wait clock each replay switches on or
//! off before it creates its system; the replays hold one lock, so no other
//! replay reads the clock meanwhile.

use std::collections::hash_map::RandomState;
use std::collections::{BTreeSet, VecDeque};
use std::hash::{BuildHasher, Hasher};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  CoordinatedShutdownConfig, CoordinatedShutdownId, CoordinatedShutdownSettings, ShutdownPhaseConfig, UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, TerminationFuture};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::{
  define_execution_host, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload, ProcessExit,
  ThreadFactory,
};
use serde::Deserialize;

/// A host whose wait clock a replay switches on or off explicitly.
struct ReplayHost {
  wait_clock: AtomicBool,
}

static HOST: ReplayHost = ReplayHost { wait_clock: AtomicBool::new(true) };
static NEXT_CONTEXT: AtomicUsize = AtomicUsize::new(1);
static WAIT_CLOCK_ORIGIN: OnceLock<Instant> = OnceLock::new();
static REPLAYS: Mutex<()> = Mutex::new(());

thread_local! {
  static CONTEXT: usize = NEXT_CONTEXT.fetch_add(1, Ordering::Relaxed);
}

impl ExecutionHost for ReplayHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(CONTEXT.with(|id| *id))
  }

  fn wait_time(&self) -> Option<Duration> {
    self.wait_clock.load(Ordering::Acquire).then(|| WAIT_CLOCK_ORIGIN.get_or_init(Instant::now).elapsed())
  }

  fn random_u64(&self) -> u64 {
    RandomState::new().build_hasher().finish()
  }
}

impl DeadlineTimer for ReplayHost {
  fn schedule_after(&self, _delay: Duration, _decide: DeadlineDecision) -> DeadlineJob {
    panic!("the timeout exit replays schedule no ask deadline")
  }
}

define_execution_host!(HOST, deadlines);

/// The state `coordinated_shutdown_system.qnt` keeps for the timeout exit.
#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  exit_code: i64,
  wait_clock: bool,
  timeout_first: bool,
  terminated: bool,
  process_exited: bool,
  exited_code: i64,
  exited_before_termination: bool,
  run_done: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  system: Model,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  // The timeout waiter exists only with `blocking-api`.
  #[cfg(feature = "blocking-api")]
  #[serde(default)]
  exit_process_on_phase_timeout_test: Vec<Step>,
  exit_process_waits_without_wait_clock_test: Vec<Step>,
}

/// Terminated, exited, exit code, exited before termination, run done.
type Observed = (bool, bool, i64, bool, bool);

/// Records the exit code and whether the system had terminated when it came.
#[derive(Default)]
struct OrderedProcessExit {
  when_terminated: OnceLock<TerminationFuture>,
  exit: Mutex<Option<(i32, bool)>>,
}

impl ProcessExit for OrderedProcessExit {
  fn exit(&self, exit_code: i32) {
    let terminated = self.when_terminated.get().is_some_and(TerminationFuture::is_completed);
    *self.exit.lock().unwrap() = Some((exit_code, !terminated));
  }
}

/// Runs each thread's task on the caller, before the caller goes on.
struct InlineThreadFactory;

impl ThreadFactory for InlineThreadFactory {
  fn spawn(&self, task: Box<dyn FnOnce() + Send>) {
    task();
  }
}

struct ReplayBoundary {
  queue: Mutex<VecDeque<Envelope>>,
  exit: Arc<OrderedProcessExit>,
}

impl ShardBoundary for ReplayBoundary {
  fn thread_factory(&self, _system_name: &str) -> Option<Arc<dyn ThreadFactory>> {
    Some(Arc::new(InlineThreadFactory))
  }

  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    Some(Arc::clone(&self.exit) as Arc<dyn ProcessExit>)
  }

  fn post(&self, envelope: Envelope) {
    self.queue.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().unwrap().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().unwrap().is_empty()
  }

  fn close(&self) {
    self.queue.lock().unwrap().clear();
  }
}

/// Replays a run with the host's wait clock set as the model's, and returns
/// the first step whose state departs from the model.
fn replay(steps: &[Step]) -> Result<(), (String, Observed, Observed)> {
  let first = steps[0].system;
  HOST.wait_clock.store(first.wait_clock, Ordering::Release);
  let mut config = CoordinatedShutdownConfig {
    exit_process: true,
    exit_code: i32::try_from(first.exit_code).unwrap(),
    ..CoordinatedShutdownConfig::default()
  };
  if first.timeout_first {
    let phase = ShutdownPhaseConfig {
      depends_on: BTreeSet::new(),
      timeout: Some(Duration::ZERO),
      recover: Some(true),
      enabled: Some(true),
    };
    config.phases.insert(String::from("actor-system-terminate"), phase);
  }
  let exit = Arc::new(OrderedProcessExit::default());
  let boundary = ReplayBoundary { queue: Mutex::new(VecDeque::new()), exit: Arc::clone(&exit) };
  let setup = ActorSystemSetup::empty().with_setup(CoordinatedShutdownSettings::try_from(config).unwrap());
  let mut system = ActorSystem::with_setup("timeoutExitReplay", Arc::new(boundary), setup);
  assert!(exit.when_terminated.set(system.when_terminated()).is_ok());
  let co = system.register_extension(&CoordinatedShutdownId).unwrap();
  for step in steps {
    match step.action.as_str() {
      | "runCustom" => drop(co.run(UnknownReason)),
      | action if action.starts_with("init") => {},
      | action => panic!("unrecognized action {action}"),
    }
    system.run_until_idle();
    let recorded = *exit.exit.lock().unwrap();
    let (exited_code, before) = recorded.map_or((0, false), |(code, before)| (i64::from(code), before));
    let run_done = co.shutdown_reason().is_some() && co.run(UnknownReason).is_completed();
    let actual = (system.when_terminated().is_completed(), recorded.is_some(), exited_code, before, run_done);
    let m = step.system;
    let model = (m.terminated, m.process_exited, m.exited_code, m.exited_before_termination, m.run_done);
    if actual != model {
      return Err((step.action.clone(), model, actual));
    }
  }
  Ok(())
}

#[test]
fn timeout_exit_replays_with_and_without_a_wait_clock() {
  let _replays = REPLAYS.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  let traces: Traces =
    itf::from_str(include_str!("../../fraktor-actor/tests/coordinated_shutdown_system_traces.json")).unwrap();
  #[cfg(feature = "blocking-api")]
  replay(&traces.exit_process_on_phase_timeout_test).unwrap();
  replay(&traces.exit_process_waits_without_wait_clock_test).unwrap();
}

#[test]
fn timeout_exit_replay_rejects_a_waiter_that_ignores_the_wait_clock() {
  let _replays = REPLAYS.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  let traces: Traces =
    itf::from_str(include_str!("../../fraktor-actor/tests/coordinated_shutdown_system_ignores_wait_clock_traces.json"))
      .unwrap();
  let (action, model, actual) = replay(&traces.exit_process_waits_without_wait_clock_test).unwrap_err();
  assert_eq!(action, "runCustom", "the run is the first step the mutant changes");
  assert!(model.3 && !actual.3, "the mutant exits before termination, the system does not");
  assert_eq!((model.0, model.1, model.2, model.4), (actual.0, actual.1, actual.2, actual.4));
}
