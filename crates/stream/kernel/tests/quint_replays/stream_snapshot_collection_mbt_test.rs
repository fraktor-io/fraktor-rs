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

//! Real-path `quint-connect` replay of `specs/interface/stream_snapshot_collection_contract.qnt`:
//! streams that run in `ActorGraphInterpreter` actors, asked through their `StreamSupervisor`.

use std::{
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::SchedulerSettings, ActorSystem},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props, UnhandledMessage,
  },
  event::EventClass,
  message::Message,
  timing::timeout::Timeout,
};
use fraktor_actor_port::Clock;
use fraktor_stream_kernel::{
  async_time::ManualClock,
  kernel::{
    interpreter::GraphInterpreter,
    materializer::{InterpreterSnapshot, MaterializerState, StreamMaterializer, StreamSnapshot, SystemMaterializer},
    stage::{callback::AsyncCallback, StageLogic},
    stage_actor::{StreamSupervisor, StreamSupervisorCommand, StreamSupervisorReply},
  },
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/stream_snapshot_collection_contract.qnt";
const TICK: Duration = Duration::from_millis(100);
/// The timeout of `MaterializerState`, which the first question takes too.
const TIMEOUT: Duration = Duration::from_secs(10);
/// The ask of the first question outlives the collector, so that the collector ends the question.
const PATIENCE: Duration = Duration::from_secs(3600);

const RUNS: &[(&str, usize)] = &[
  ("noStreamAnswersAtOnceTest", 2),
  ("stoppedStageIsSeenTest", 5),
  ("stoppedStreamIsGoneTest", 7),
  ("stopOfSilentChildAnswersTest", 5),
  ("collectorIsNotAskedTest", 6),
  ("timeoutFailsTheQuestionTest", 6),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "StaticTopologyMutant",
    run: "stoppedStageIsSeenTest",
    edits: &[(
      "val live: Seen = { streams: whole + partial, stopped: partial }",
      "val live: Seen = { streams: whole + partial, stopped: 0 }",
    )],
    violates: ("inv_answer_is_live", "askSecond"),
    diverges: "stoppedStageIsSeenTest step 4 AskSecond.second: expected {\"answer\":{\"stopped\":0,\"streams\":1},\"phase\":\"Answered\"}, got {\"answer\":{\"stopped\":1,\"streams\":1},\"phase\":\"Answered\"}",
  },
  Mutant {
    name: "UnknownChildIsAwaitedMutant",
    run: "collectorIsNotAskedTest",
    edits: &[("second' = waitFor(silent, live),", "second' = waitFor(silent.union(Set(3)), live),")],
    violates: ("inv_waits_for_silent_children", "askSecond"),
    diverges: "collectorIsNotAskedTest step 5 SilentOneStops.second: expected {\"answer\":{\"stopped\":0,\"streams\":0},\"phase\":\"Waiting\"}, got {\"answer\":{\"stopped\":0,\"streams\":1},\"phase\":\"Answered\"}",
  },
  Mutant {
    name: "StoppedChildIsAwaitedMutant",
    run: "stopOfSilentChildAnswersTest",
    edits: &[("waitFor(q.waits.exclude(Set(id)), q.seen)", "waitFor(q.waits, q.seen)")],
    violates: ("inv_waits_for_silent_children", "silentStops"),
    diverges: "stopOfSilentChildAnswersTest step 4 SilentOneStops.first: expected {\"answer\":{\"stopped\":0,\"streams\":0},\"phase\":\"Waiting\"}, got {\"answer\":{\"stopped\":0,\"streams\":1},\"phase\":\"Answered\"}",
  },
  Mutant {
    name: "TimeoutGivesPartialAnswerMutant",
    run: "timeoutFailsTheQuestionTest",
    edits: &[("q.with(\"phase\", \"Failed\")", "q.with(\"phase\", \"Answered\").with(\"answer\", q.seen)")],
    violates: ("inv_success_is_complete", "timeoutEnds"),
    diverges: "timeoutFailsTheQuestionTest step 4 TimeoutEnds.first: expected {\"answer\":{\"stopped\":0,\"streams\":1},\"phase\":\"Answered\"}, got {\"answer\":{\"stopped\":0,\"streams\":0},\"phase\":\"Failed\"}",
  },
];

/// A child of the supervisor that never answers.
struct SilentActor;

impl Actor for SilentActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Seen {
  streams: i64,
  stopped: i64,
}

impl Seen {
  fn of(snapshots: &[StreamSnapshot]) -> Self {
    let stopped = snapshots.iter().flat_map(StreamSnapshot::active_interpreters).map(|interpreter| match interpreter {
      | InterpreterSnapshot::Running { logics, stopped_logics, .. } => {
        assert_eq!(logics.len(), 2, "a stopped stage stays a logic of its stream");
        stopped_logics.len()
      },
      | InterpreterSnapshot::Uninitialized { .. } => panic!("the stream runs"),
    });
    Self { stopped: stopped.sum::<usize>() as i64, streams: snapshots.len() as i64 }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Query {
  phase: String,
  answer: Seen,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Observation {
  first: Query,
  second: Query,
}

type Answer = Pin<Box<dyn Future<Output = Result<Vec<StreamSnapshot>, String>>>>;

enum Question {
  Idle,
  Waiting(Answer),
  Settled(Result<Seen, String>),
}

impl Question {
  fn poll(&mut self) {
    if let Self::Waiting(answer) = self {
      if let Poll::Ready(result) = answer.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        *self = Self::Settled(result.map(|snapshots| Seen::of(&snapshots)));
      }
    }
  }

  fn observe(&self) -> Query {
    let (phase, answer) = match self {
      | Self::Idle => ("Idle", Seen::default()),
      | Self::Waiting(_) => ("Waiting", Seen::default()),
      | Self::Settled(Ok(seen)) => ("Answered", *seen),
      | Self::Settled(Err(error)) => {
        assert_eq!(error, "Didn't get replies from all stream actors within the timeout of 10000 ms");
        ("Failed", Seen::default())
      },
    };
    Query { phase: phase.into(), answer }
  }
}

struct Stream {
  actor: ActorRef,
  stop_stage: AsyncCallback<()>,
}

struct World {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  supervisor: StreamSupervisor,
  materializer: StreamMaterializer,
  whole: Vec<Stream>,
  partial: Vec<Stream>,
  silent: [Option<ActorRef>; 2],
  first: Question,
  second: Question,
  started: usize,
}

impl World {
  fn new() -> Self {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(64))
      .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
    let mut system = ActorSystem::with_setup("StreamSnapshotCollectionMbt", Arc::new(ChannelBoundary::new()), setup);
    let materializer = SystemMaterializer::get(&system).materializer().clone();
    let supervisor = materializer.supervisor().expect("supervisor").clone();
    system.run_until_idle();
    Self {
      system,
      clock,
      supervisor,
      materializer,
      whole: Vec::new(),
      partial: Vec::new(),
      silent: [None, None],
      first: Question::Idle,
      second: Question::Idle,
      started: 0,
    }
  }

  fn start_stream(&mut self) {
    let mut stopping = StageLogic::new(vec![], vec![]);
    let stop_stage = stopping.async_callback(|cx, ()| {
      cx.complete_stage();
      Ok(())
    });
    let mut running = StageLogic::new(vec![], vec![]);
    for stage in [&mut stopping, &mut running] {
      stage.set_pre_start(|cx| {
        cx.set_keep_going(true);
        Ok(())
      });
    }
    let interpreter = GraphInterpreter::new(vec![stopping, running], vec![]);
    let actor = self.materializer.materialize_interpreter(interpreter, None).expect("a stream");
    self.whole.push(Stream { actor, stop_stage });
  }

  fn start_silent(&mut self, slot: usize) {
    self.started += 1;
    let name = format!("silent-{}", self.started);
    self.silent[slot] = Some(self.supervisor.actor_of(Props::new(|| SilentActor), &name).expect("a silent child"));
  }

  fn stop_silent(&mut self, slot: usize) {
    self.system.stop(&self.silent[slot].take().expect("a silent child"));
  }

  fn ask_first(&self) -> Question {
    let question = StreamSupervisorCommand::GetChildrenSnapshots(TIMEOUT);
    let ask = self.supervisor.actor_ref().ask_with_status(question, Timeout::new(PATIENCE));
    Question::Waiting(Box::pin(async move {
      let message = ask.await.map_err(|error| error.to_string())?;
      match message.downcast_ref::<StreamSupervisorReply>() {
        | Some(StreamSupervisorReply::ChildrenSnapshots(snapshots)) => Ok(snapshots.clone()),
        | other => panic!("unexpected answer {other:?}"),
      }
    }))
  }

  /// Asks twice at once, by the materializer and by its system: both get the same answer.
  fn ask_second(&self) -> Question {
    let by_materializer = MaterializerState::stream_snapshots(&self.materializer).expect("a supervisor");
    let by_system = MaterializerState::stream_snapshots_of_system(&self.system).expect("the system materializer");
    let supervisor = self.supervisor.actor_ref().path().to_string();
    Question::Waiting(Box::pin(async move {
      let snapshots = by_materializer.await.map_err(|error| error.to_string())?;
      assert_eq!(by_system.await.map_err(|error| error.to_string())?, snapshots);
      assert!(snapshots.iter().all(|stream| stream.path().starts_with(&supervisor)), "{snapshots:?}");
      Ok(snapshots)
    }))
  }

  fn end_timeout(&mut self) {
    let mut passed = Duration::ZERO;
    while passed <= TIMEOUT {
      self.clock.advance(TICK);
      passed += TICK;
      self.system.run_until_idle();
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "StreamStarts" => self.start_stream(),
      | "StageStops" => {
        let stream = self.whole.pop().expect("a stream whose stages all run");
        stream.stop_stage.invoke(());
        self.partial.push(stream);
      },
      | "StreamStops" => self.system.stop(&self.partial.pop().expect("a stream with a stopped stage").actor),
      | "SilentOneStarts" => self.start_silent(0),
      | "SilentTwoStarts" => self.start_silent(1),
      | "SilentOneStops" => self.stop_silent(0),
      | "SilentTwoStops" => self.stop_silent(1),
      | "AskFirst" => self.first = self.ask_first(),
      | "AskSecond" => self.second = self.ask_second(),
      | "TimeoutEnds" => self.end_timeout(),
      | other => panic!("unexpected action {other}"),
    }
    self.system.run_until_idle();
    self.first.poll();
    self.second.poll();
  }
}

#[derive(Default)]
struct SnapshotDriver(Option<World>);

impl ReplayDriver for SnapshotDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.0 = Some(World::new()),
      | action => self.0.as_mut().expect("initialized").apply(action),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let world = self.0.as_ref().expect("initialized");
    Ok(Observation { first: world.first.observe(), second: world.second.observe() })
  }
}

impl State<SnapshotDriver> for Observation {
  fn from_driver(driver: &SnapshotDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for SnapshotDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn stream_snapshot_collection_replays_all_runs() {
  replay_mbt(SPEC, RUNS, SnapshotDriver::default);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn stream_snapshot_collection_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, SnapshotDriver::default);
}

/// The answers alone do not show it: the second collector would end right after the first.
#[test]
fn a_running_collector_is_not_asked_for_a_snapshot() {
  let mut world = World::new();
  let unhandled = Arc::new(Mutex::new(Vec::new()));
  let seen = Arc::clone(&unhandled);
  let probe = world.system.function_ref("unhandled", move |_: Option<&ActorRef>, message: Message| {
    if let Some(event) = message.downcast_ref::<UnhandledMessage>() {
      seen.lock().expect("unhandled").push(event.recipient().path().to_string());
    }
  });
  assert!(world.system.event_stream().subscribe(Some(probe), EventClass::of::<UnhandledMessage>()));
  for action in ["SilentOneStarts", "AskFirst", "AskSecond", "SilentOneStops"] {
    world.apply(action);
  }

  assert_eq!((world.first.observe().phase.as_str(), world.second.observe().phase.as_str()), ("Answered", "Answered"));
  assert!(unhandled.lock().expect("unhandled").is_empty(), "{unhandled:?} got a question");
}

#[test]
fn a_question_to_a_stopped_supervisor_fails_and_does_not_hang() {
  let mut world = World::new();
  world.start_stream();
  world.system.run_until_idle();
  world.materializer.shutdown();
  world.system.run_until_idle();

  let mut answer = MaterializerState::stream_snapshots(&world.materializer).expect("a supervisor");
  world.end_timeout();

  let answer = Pin::new(&mut answer).poll(&mut Context::from_waker(Waker::noop()));
  assert!(matches!(answer, Poll::Ready(Err(_))), "{answer:?}");
}
