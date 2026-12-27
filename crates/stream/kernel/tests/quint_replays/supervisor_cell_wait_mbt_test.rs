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

//! Replays `specs/impl/supervisor_cell_wait_impl.qnt` on real stages that register a function reference with their
//! `StreamSupervisor` (#2773).
//!
//! The stage is created on a thread of its own, so it goes through the wait of `StreamSupervisor::await_cell`. Two
//! dispatchers whose work can be held back decide when `/system` starts the supervisor and when the supervisor answers.

use std::{
  sync::{
    mpsc::{self, Receiver, RecvTimeoutError},
    Arc,
  },
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, extension::ExtensionCreationTimeout, setup::ActorSystemSetup},
  dispatch::Throughput,
};
use fraktor_actor_port::execution_host;
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, FailureMatcher},
  attributes::{Attributes, DispatcherAttribute},
  error::MaterializerError,
  materializer::SystemMaterializer,
  operators::OverflowStrategy,
  stage_actor::{StageActorError, StreamSupervisor},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  gated_executor::GatedExecutor,
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
  },
  system_materializer_guardian_mbt_test::{dilated, wait_until},
};

const SPEC: &str = "specs/impl/supervisor_cell_wait_impl.qnt";
const CACHE: &str = "supervisor_cell_wait_impl";

/// The runs of the spec, with their numbers of states.
const RUNS: &[(&str, usize)] = &[
  ("theLookAtTheCellWakesTheCallerTest", 5),
  ("theCallerReturnsAfterTheAnswerTest", 5),
  ("theCallerGivesUpAfterTheLimitTest", 5),
  ("aStartedSupervisorNeedsNoWaitTest", 3),
  ("theCallerRunsTheParentTest", 2),
  ("aSupervisorThatNeverStartsAnswersAtOnceTest", 3),
];

const MUTANTS: &[(&str, &str)] = &[
  // The caller sleeps, because nothing has started the supervisor.
  (
    "mutantCallDoesNotWaitTest",
    "step 1 Call.seen: expected {\"caller\":{\"tag\":\"TimedOut\"},\"supervisor\":{\"tag\":\"Unstarted\"}}, \
     got {\"caller\":{\"tag\":\"Asleep\"},\"supervisor\":{\"tag\":\"Unstarted\"}}",
  ),
  // Only the answer ends this call before the limit: there will never be a cell to find.
  (
    "mutantCallMissesTheAnswerTest",
    "step 1 Call.seen: expected {\"caller\":{\"tag\":\"TimedOut\"},\"supervisor\":{\"tag\":\"NeverStarted\"}}, \
     got {\"caller\":{\"tag\":\"ShutDown\"},\"supervisor\":{\"tag\":\"NeverStarted\"}}",
  ),
  // The supervisor cannot answer yet, so only the look at the cell ends this call before the limit.
  (
    "mutantLookIsLeftOutTest",
    "step 3 WakeByLook.seen: expected {\"caller\":{\"tag\":\"TimedOut\"},\"supervisor\":{\"tag\":\"Started\"}}, \
     got {\"caller\":{\"tag\":\"Reference\"},\"supervisor\":{\"tag\":\"Started\"}}",
  ),
  (
    "mutantAnswerWakesNobodyTest",
    "step 4 WakeByAnswer.seen: expected {\"caller\":{\"tag\":\"TimedOut\"},\"supervisor\":{\"tag\":\"Started\"}}, \
     got {\"caller\":{\"tag\":\"Reference\"},\"supervisor\":{\"tag\":\"Started\"}}",
  ),
  // The caller gives up at the limit.
  (
    "mutantTimeOutIsIgnoredTest",
    "step 2 TimeOut.seen: expected {\"caller\":{\"tag\":\"Asleep\"},\"supervisor\":{\"tag\":\"Unstarted\"}}, \
     got {\"caller\":{\"tag\":\"TimedOut\"},\"supervisor\":{\"tag\":\"Unstarted\"}}",
  ),
];

/// The dispatcher of the supervisor on threads.
const SUPERVISOR_DISPATCHER: &str = "held-supervisor-dispatcher";

/// How long a caller that should sleep is watched. It is far below the short limit.
const WATCHED: Duration = Duration::from_millis(100);

/// How long the driver waits for a caller that should return. It is far below the long limit.
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Parent {
  Held,
  ByCaller,
  Ending,
}

/// The creation timeout of the system.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Limit {
  Short,
  Long,
}

impl Limit {
  fn duration(self) -> Duration {
    dilated(match self {
      | Self::Short => Duration::from_secs(2),
      | Self::Long => Duration::from_secs(60),
    })
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Supervisor {
  Unstarted,
  Started,
  NeverStarted,
}

/// What the last call for a stage does, or what it gave.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Caller {
  Idle,
  Asleep,
  Reference,
  TimedOut,
  ShutDown,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  seen: Seen,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  caller: Caller,
  supervisor: Supervisor,
}

/// Creates the stage of an actor source, which registers its reference at once, and says what came of it.
fn create_stage(supervisor: &StreamSupervisor, limit: Duration) -> Caller {
  let source =
    ActorRefSource::<i32>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 2, OverflowStrategy::Fail);
  let begun = Instant::now();
  let refused = match source.try_create_logic(0, &Attributes::defaults(), supervisor) {
    | Ok((_logic, reference)) => {
      assert_eq!(reference.path().parent(), supervisor.actor_ref().path(), "the reference is below the supervisor");
      return Caller::Reference;
    },
    | Err(refused) => refused,
  };
  if refused.downcast_ref() == Some(&MaterializerError::ShutDown) {
    return Caller::ShutDown;
  }
  assert_eq!(refused.downcast_ref(), Some(&StageActorError::SupervisorTimedOut(limit)));
  assert!(begun.elapsed() >= limit, "the caller gave up after {:?}, before the limit", begun.elapsed());
  Caller::TimedOut
}

/// A system with one supervisor, and the stage that is created last.
struct World {
  system: ActorSystem,
  supervisor: StreamSupervisor,
  limit: Duration,
  /// The dispatchers of `/system` and of the supervisor, on a host with threads.
  threads: Option<(GatedExecutor, GatedExecutor)>,
  parent_is_held: bool,
  caller: Caller,
  call: Option<(JoinHandle<()>, Receiver<Caller>)>,
}

impl World {
  fn new(parent: Parent, limit: Limit) -> Self {
    let host = execution_host();
    assert!(host.wait_time().is_some() && host.new_wait_signal().is_some(), "the caller can sleep on a signal");
    let limit = limit.duration();
    if parent == Parent::Held {
      Self::on_threads(limit)
    } else {
      Self::by_hand(parent, limit)
    }
  }

  fn on_threads(limit: Duration) -> Self {
    let (internal, own) = (GatedExecutor::new(), GatedExecutor::new());
    let dispatchers =
      internal.dispatchers().with_executor(SUPERVISOR_DISPATCHER, Arc::new(own.clone()), Throughput::new(5));
    let setup = internal.setup().with_setup(dispatchers).with_setup(ExtensionCreationTimeout::new(limit));
    let system = ActorSystem::with_setup("SupervisorCellWait", Arc::new(ChannelBoundary::new()), setup);
    internal.hold();
    own.hold();
    let attributes = Attributes::none().and_attribute(DispatcherAttribute::new(SUPERVISOR_DISPATCHER));
    let supervisor = StreamSupervisor::start_with_attributes(&system, &attributes).expect("supervisor");
    let threads = Some((internal, own));
    Self { system, supervisor, limit, threads, parent_is_held: true, caller: Caller::Idle, call: None }
  }

  fn by_hand(parent: Parent, limit: Duration) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(ExtensionCreationTimeout::new(limit));
    let mut system = ActorSystem::with_setup("SupervisorCellWaitByHand", Arc::new(ChannelBoundary::new()), setup);
    let materializers = SystemMaterializer::get(&system);
    system.run_until_idle();
    if parent == Parent::Ending {
      let sibling = materializers.materializer().supervisor().expect("supervisor").actor_ref().path();
      system.stop(&system.resolve_actor_ref(&sibling.parent()));
      // `/system` hands the stop to its child, which has it ahead of `Supervise` then.
      assert!(system.run_one(), "/system has a child to stop");
    }
    let created = materializers.create_additional_system_materializer().expect("the guardian takes a child");
    let supervisor = created.supervisor().expect("supervisor").clone();
    Self { system, supervisor, limit, threads: None, parent_is_held: false, caller: Caller::Idle, call: None }
  }

  fn call(&mut self) {
    let (returned, result) = mpsc::channel();
    let (supervisor, limit) = (self.supervisor.clone(), self.limit);
    let caller = thread::spawn(move || returned.send(create_stage(&supervisor, limit)).expect("the driver listens"));
    self.call = Some((caller, result));
    self.caller = Caller::Asleep;
    self.receive(if self.parent_is_held { WATCHED } else { PATIENCE });
  }

  /// Notes what the call gives within `patience`.
  fn receive(&mut self, patience: Duration) {
    let Some((_, result)) = &self.call else { return };
    match result.recv_timeout(dilated(patience)) {
      | Ok(caller) => {
        self.caller = caller;
        self.join();
      },
      | Err(RecvTimeoutError::Disconnected) => self.join(),
      | Err(RecvTimeoutError::Timeout) => {},
    }
  }

  fn join(&mut self) {
    if let Some((caller, _)) = self.call.take() {
      caller.join().expect("the caller does not panic");
    }
  }

  fn start_supervisor(&mut self) {
    let (internal, _) = self.threads.as_ref().expect("a parent on a thread");
    internal.release();
    self.parent_is_held = false;
    wait_until(|| self.supervisor() == Supervisor::Started, "the parent starts the supervisor");
  }

  fn let_supervisor_answer(&self) {
    let (_, own) = self.threads.as_ref().expect("a supervisor on a thread");
    own.release();
  }

  fn supervisor(&self) -> Supervisor {
    let actor = self.supervisor.actor_ref();
    // By hand the look at the cell runs the parent, which only the caller may do.
    if self.threads.is_none() && self.caller == Caller::Idle {
      Supervisor::Unstarted
    } else if self.system.downgrade().drive_until_started(actor) {
      Supervisor::Started
    } else if actor.is_terminated() {
      Supervisor::NeverStarted
    } else {
      Supervisor::Unstarted
    }
  }
}

impl Drop for World {
  /// A mutant can end its walk while the caller sleeps, which then needs the supervisor.
  fn drop(&mut self) {
    if let Some((internal, own)) = &self.threads {
      internal.release();
      own.release();
    }
    if let Some((caller, _)) = self.call.take() {
      drop(caller.join());
    }
    drop(self.system.terminate_and_run());
  }
}

#[derive(Default)]
struct CellWait(Option<World>);

impl ReplayDriver for CellWait {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.0 = Some(World::new(pick(step, "parent"), pick(step, "limit")));
      return Ok(());
    }
    let world = self.0.as_mut().expect("`Init` comes first");
    match step.action_taken() {
      | "Call" => world.call(),
      | "ParentRuns" => world.start_supervisor(),
      | "SupervisorAnswers" => world.let_supervisor_answer(),
      | "WakeByLook" | "WakeByAnswer" | "TimeOut" => world.receive(PATIENCE),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let world = self.0.as_ref().expect("`Init` comes first");
    Ok(Observation { seen: Seen { caller: world.caller, supervisor: world.supervisor() } })
  }
}

impl Driver for CellWait {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<CellWait> for Observation {
  fn from_driver(driver: &CellWait) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervisor_cell_wait_follows_the_runs() {
  replay_mbt(SPEC, RUNS, CellWait::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn supervisor_cell_wait_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, MUTANTS, CellWait::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn supervisor_cell_wait_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, CellWait::default);
}

#[test]
fn supervisor_cell_wait_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, CellWait::default);
}
