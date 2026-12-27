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

//! 1:1 model-based tests replaying `specs/pool_drain_idle.qnt` against a
//! real [`Executor`] (#2242, #2486).
//!
//! Every action changes the executor's own state as the system does, and
//! each context the model names is a real thread of its own:
//!
//! - `startTerminate`: queues an internal task on the executor's
//!   [`InternalTaskExecutor`](super::super::internal_task_executor::InternalTaskExecutor).
//! - `workerPopInternal`: a worker thread drains the queue; the task it pops
//!   stays in flight on that thread until `workerFinishInternal`.
//! - `callerDrainQueued`: the test thread drains the queue itself.
//! - `workerFinishTerminationDeferred` / `workerCompleteDeferred`: a thread
//!   holds a deferred termination completion
//!   (`SharedTables::enter_deferred_completion`) between the two.
//! - `otherBeginsMove` / `otherFinishesMove`: a thread holds a run
//!   ([`InRunGuard::try_enter`]) between the two, as the ticket of a pinned
//!   executor does while the end waits to close (#2486).
//! - `callerRunEnd`: snapshots the executor's completion epoch.
//! - `callerCheckDrain`: reads `SharedTables::pool_drain_decision`, which
//!   `terminate_and_run` reads after each drive.
//!
//! The threads stop only on their own channels; the product code has no hook
//! for the test. After each action the decision the executor answers is
//! checked against the decision of the model's counters, so a state the
//! executor does not see as the model does fails at that row.

use alloc::{boxed::Box, format, string::String};
use core::time::Duration;

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_kernel_domain::executor::{PoolDrainDecision, PoolDrainInput};
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::ChannelBoundary;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::executor::executor_value::Executor;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_mutants_with_start, dilated, run_mbt, TraceMutant};

use std::io;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread::{self, JoinHandle};
const SPEC: &str = "../../crates/actor/kernel/specs/impl/pool_drain_idle_impl.qnt";
const SEED: &str = "0x2242";
const SAMPLES: usize = 120;
const STEPS: usize = 12;
const WAIT: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PoolDrainIdleState {
  queue_len: i64,
  in_flight: i64,
  deferred: i64,
  completed_epoch: i64,
  observed_epoch: i64,
  has_driven: bool,
  terminate_requested: bool,
  terminate_started: bool,
  termination_completed: bool,
  caller_returned: bool,
  other_moving: bool,
  last_action: String,
  last_decision: String,
}

/// Where a queued internal task stops once a worker thread pops it: it
/// reports that it runs and waits to be let go.
type TaskHold = Arc<spin::Mutex<Option<(Sender<()>, Receiver<()>)>>>;

/// A real thread that holds something on its own context until the test
/// thread lets it go.
struct Held {
  release: Option<Sender<()>>,
  handle: Option<JoinHandle<()>>,
}

impl Held {
  /// Spawns `hold` on a thread of its own and returns once it reports that
  /// it holds.
  fn spawn(hold: impl FnOnce(Sender<()>, Receiver<()>) + Send + 'static) -> Result<Self> {
    let (started_tx, started) = channel::<()>();
    let (release, release_rx) = channel::<()>();
    let handle = thread::spawn(move || hold(started_tx, release_rx));
    started
      .recv_timeout(dilated(WAIT))
      .map_err(|error| io::Error::other(format!("the thread did not hold: {error}")))?;
    Ok(Self { release: Some(release), handle: Some(handle) })
  }

  /// Lets the thread go and waits until it has let go of what it held.
  fn finish(mut self) {
    self.let_go();
  }

  fn let_go(&mut self) {
    if let Some(release) = self.release.take() {
      let _sent = release.send(());
    }
    if let Some(handle) = self.handle.take() {
      let _joined = handle.join();
    }
  }
}

impl Drop for Held {
  fn drop(&mut self) {
    self.let_go();
  }
}

struct PoolDrainIdleDriver {
  executor: Arc<Executor>,
  task_hold: TaskHold,
  worker: Option<Held>,
  deferred_holder: Option<Held>,
  other_run: Option<Held>,
  observed: u64,
  queue_len: i64,
  in_flight: i64,
  deferred: i64,
  completed_epoch: i64,
  observed_epoch: i64,
  has_driven: bool,
  terminate_requested: bool,
  terminate_started: bool,
  termination_completed: bool,
  caller_returned: bool,
  other_moving: bool,
  last_action: &'static str,
  last_decision: &'static str,
}

impl Default for PoolDrainIdleDriver {
  fn default() -> Self {
    let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "PoolDrainIdle")));
    let executor = Arc::new(Executor::new(root, Arc::new(ChannelBoundary::new())));
    executor.run_until_idle();
    let observed = executor.pool_drain_epoch();
    Self {
      executor,
      task_hold: Arc::new(spin::Mutex::new(None)),
      worker: None,
      deferred_holder: None,
      other_run: None,
      observed,
      queue_len: 0,
      in_flight: 0,
      deferred: 0,
      completed_epoch: 0,
      observed_epoch: 0,
      has_driven: false,
      terminate_requested: false,
      terminate_started: false,
      termination_completed: false,
      caller_returned: false,
      other_moving: false,
      last_action: "init",
      last_decision: "none",
    }
  }
}

fn decision_name(decision: PoolDrainDecision) -> &'static str {
  match decision {
    | PoolDrainDecision::DrainQueued => "DrainQueued",
    | PoolDrainDecision::WaitForWorkers => "WaitForWorkers",
    | PoolDrainDecision::Redrive => "Redrive",
    | PoolDrainDecision::Idle => "Idle",
  }
}

fn missing(what: &str) -> io::Error {
  io::Error::other(format!("no {what} to let go"))
}

impl PoolDrainIdleDriver {
  /// Queues an internal task that stops on a worker thread that pops it.
  fn queue_task(&self) {
    let hold = Arc::clone(&self.task_hold);
    self
      .executor
      .internal_task_executor()
      .execute(Box::new(move || {
        let taken = hold.lock().take();
        if let Some((started, release)) = taken {
          let _sent = started.send(());
          let _released = release.recv();
        }
      }))
      .expect("the executor takes the task");
  }

  /// A worker thread drains the queue and keeps the task it popped in flight.
  fn pop_on_worker(&mut self) -> Result<()> {
    let executor = Arc::clone(&self.executor);
    let hold = Arc::clone(&self.task_hold);
    self.worker = Some(Held::spawn(move |started, release| {
      *hold.lock() = Some((started, release));
      executor.drain_internal_tasks();
    })?);
    Ok(())
  }

  fn hold_deferred_completion(&mut self) -> Result<()> {
    let executor = Arc::clone(&self.executor);
    self.deferred_holder = Some(Held::spawn(move |started, release| {
      let completion = executor.enter_deferred_completion();
      let _sent = started.send(());
      let _released = release.recv();
      drop(completion);
    })?);
    Ok(())
  }

  fn hold_other_run(&mut self) -> Result<()> {
    let executor = Arc::clone(&self.executor);
    self.other_run = Some(Held::spawn(move |started, release| {
      executor.inner.with(|s| s.driving_termination_callbacks = true);
      let _sent = started.send(());
      let _released = release.recv();
      executor.inner.with(|s| s.driving_termination_callbacks = false);
    })?);
    Ok(())
  }

  /// Checks the decision the executor answers against the decision of the
  /// model's counters, with the staleness the executor's epoch shows.
  fn check_executor(&self) -> Result<()> {
    let stale = self.executor.pool_drain_epoch() != self.observed;
    let expected = PoolDrainDecision::decide(PoolDrainInput {
      work_waits: self.queue_len > 0,
      inside_own_work: false,
      live_work: 0,
      in_flight_workers: usize::try_from(self.in_flight).expect("non-negative in_flight"),
      deferred_completions: usize::try_from(self.deferred).expect("non-negative deferred"),
      end_held: self.other_moving,
      end_left: false,
      end_due: false,
      completed_since_drive: stale,
    });
    let actual = self.executor.pool_drain_decision(self.observed);
    if actual == expected {
      Ok(())
    } else {
      Err(
        io::Error::other(format!(
          "after `{}` the executor decides {actual:?} where the model's state decides {expected:?}",
          self.last_action
        ))
        .into(),
      )
    }
  }
}

impl ReplayDriver for PoolDrainIdleDriver {
  type State = PoolDrainIdleState;

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    match step.action_taken() {
      | "init" | "initWith" | "initIgnoreInFlight" | "initIgnoreDeferred" | "initIgnoreEpoch" | "initIgnoreMoving" => {
        *self = Self::default();
      },
      | "startTerminate" => {
        self.queue_task();
        self.queue_len += 1;
        self.terminate_requested = true;
        self.last_action = "startTerminate";
      },
      | "workerPopInternal" => {
        self.pop_on_worker()?;
        self.queue_len -= 1;
        self.in_flight += 1;
        self.last_action = "workerPopInternal";
      },
      | "workerFinishInternal" => {
        self.worker.take().ok_or_else(|| missing("worker"))?.finish();
        self.in_flight -= 1;
        self.completed_epoch += 1;
        self.terminate_started = true;
        self.last_action = "workerFinishInternal";
      },
      | "callerDrainQueued" => {
        self.executor.drain_internal_tasks();
        self.queue_len -= 1;
        self.has_driven = false;
        self.terminate_started = true;
        self.last_action = "callerDrainQueued";
        self.last_decision = "DrainQueued";
      },
      | "workerFinishTerminationDeferred" => {
        self.hold_deferred_completion()?;
        self.deferred = 1;
        self.last_action = "workerFinishTerminationDeferred";
      },
      | "workerCompleteDeferred" => {
        self.deferred_holder.take().ok_or_else(|| missing("deferred completion"))?.finish();
        self.deferred -= 1;
        self.completed_epoch += 1;
        self.termination_completed = true;
        self.last_action = "workerCompleteDeferred";
      },
      | "callerRunEnd" => {
        self.observed = self.executor.pool_drain_epoch();
        self.observed_epoch = self.completed_epoch;
        self.has_driven = true;
        if self.terminate_started && self.deferred == 0 && !self.other_moving {
          self.termination_completed = true;
        }
        self.last_action = "callerRunEnd";
      },
      | "callerCheckDrain" => {
        let decision = self.executor.pool_drain_decision(self.observed);
        self.has_driven = false;
        self.caller_returned = decision == PoolDrainDecision::Idle;
        self.last_decision = decision_name(decision);
        self.last_action = "callerCheckDrain";
      },
      | "otherBeginsMove" => {
        self.hold_other_run()?;
        self.other_moving = true;
        self.last_action = "otherBeginsMove";
      },
      | "otherFinishesMove" => {
        self.other_run.take().ok_or_else(|| missing("run of another context"))?.finish();
        self.other_moving = false;
        self.termination_completed = true;
        self.last_action = "otherFinishesMove";
      },
      | "stutter" => {
        self.last_action = "stutter";
      },
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    }
    self.check_executor()
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for PoolDrainIdleDriver {
  type State = PoolDrainIdleState;

  fn step(&mut self, step: &Step) -> Result<()> {
    ReplayDriver::step(self, step)
  }
}

impl State<PoolDrainIdleDriver> for PoolDrainIdleState {
  fn from_driver(driver: &PoolDrainIdleDriver) -> Result<Self> {
    Ok(Self {
      queue_len: driver.queue_len,
      in_flight: driver.in_flight,
      deferred: driver.deferred,
      completed_epoch: driver.completed_epoch,
      observed_epoch: driver.observed_epoch,
      has_driven: driver.has_driven,
      terminate_requested: driver.terminate_requested,
      terminate_started: driver.terminate_started,
      termination_completed: driver.termination_completed,
      caller_returned: driver.caller_returned,
      other_moving: driver.other_moving,
      last_action: String::from(driver.last_action),
      last_decision: String::from(driver.last_decision),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pool_drain_idle_matches_quint_spec() {
  run_mbt(
    stringify!(pool_drain_idle_matches_quint_spec),
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    PoolDrainIdleDriver::default(),
  );
}

type Mutant = TraceMutant<'static, PoolDrainIdleState>;

fn ignore_in_flight_differs(model: &PoolDrainIdleState, rust: &PoolDrainIdleState) -> bool {
  model.last_action == "callerCheckDrain"
    && model.queue_len == 0
    && model.in_flight > 0
    && model.last_decision != "WaitForWorkers"
    && rust.last_decision == "WaitForWorkers"
}

fn ignore_deferred_differs(model: &PoolDrainIdleState, rust: &PoolDrainIdleState) -> bool {
  model.last_action == "callerCheckDrain"
    && model.queue_len == 0
    && model.deferred > 0
    && model.last_decision != "WaitForWorkers"
    && rust.last_decision == "WaitForWorkers"
}

fn ignore_epoch_differs(model: &PoolDrainIdleState, rust: &PoolDrainIdleState) -> bool {
  model.last_action == "callerCheckDrain"
    && model.queue_len == 0
    && model.in_flight == 0
    && model.deferred == 0
    && model.completed_epoch != model.observed_epoch
    && model.last_decision == "Idle"
    && rust.last_decision == "Redrive"
    && model.caller_returned
    && !rust.caller_returned
}

fn ignore_moving_differs(model: &PoolDrainIdleState, rust: &PoolDrainIdleState) -> bool {
  model.last_action == "callerCheckDrain"
    && model.queue_len == 0
    && model.in_flight == 0
    && model.deferred == 0
    && model.other_moving
    && model.last_decision != "WaitForWorkers"
    && rust.last_decision == "WaitForWorkers"
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pool_drain_idle_rejects_each_mutant() {
  assert_rejects_mutants_with_start(
    stringify!(pool_drain_idle_matches_quint_spec),
    SPEC,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant {
        name: "ignore-in-flight",
        from: "initWith(\"fixed\")",
        to: "initWith(\"ignoreInFlight\")",
        differs: ignore_in_flight_differs,
      },
      Mutant {
        name: "ignore-deferred",
        from: "initWith(\"fixed\")",
        to: "initWith(\"ignoreDeferred\")",
        differs: ignore_deferred_differs,
      },
      Mutant {
        name: "ignore-epoch",
        from: "initWith(\"fixed\")",
        to: "initWith(\"ignoreEpoch\")",
        differs: ignore_epoch_differs,
      },
      Mutant {
        name: "ignore-moving",
        from: "initWith(\"fixed\")",
        to: "initWith(\"ignoreMoving\")",
        differs: ignore_moving_differs,
      },
    ],
    |step| {
      matches!(
        step.action_taken(),
        "init" | "initWith" | "initIgnoreInFlight" | "initIgnoreDeferred" | "initIgnoreEpoch" | "initIgnoreMoving"
      )
    },
    PoolDrainIdleDriver::default,
  );
}
