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

//! Replays `specs/interface/switch_map_contract.qnt` on a running [`SwitchStage`] behind a `map` that
//! creates the inner sources. The main stream, the receiver and the inner sources do only what the spec
//! says, and what they see is read at their own ports.

use std::{
  panic,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, MutexGuard,
  },
};

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::{GraphFragment, GraphStage},
  operators::{switch_map::SwitchStage, MapStage},
  shape::{Inlet, Outlet},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_run_mutants, replay_cached_runs, replay_mbt},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/switch_map_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("lastSubstreamCompletesStageTest", 9),
  ("waitingSourceCompletesTheStreamTest", 4),
  ("switchCancelsPreviousTest", 5),
  ("switchDropsTheWaitingElementTest", 6),
  ("emptySourceSwitchTest", 5),
  ("mainFailureCancelsSubstreamTest", 4),
  ("mapFailureCancelsSubstreamTest", 4),
  ("substreamFailureBubblesUpTest", 4),
  ("lateSubstreamFailureBubblesUpTest", 5),
  ("brokenSourceFailsTheStreamTest", 4),
  ("downstreamCancelCancelsSubstreamTest", 4),
  ("downstreamCancelReachesAHoldingSourceTest", 4),
  ("overtakenElementIsDroppedTest", 5),
  ("staleCompletionKeepsCurrentTest", 5),
  ("onlyAnEmptySourceTest", 2),
  ("emptySourceEndsTheStreamAtOnceTest", 4),
  ("emptySourceBetweenSourcesTest", 7),
  ("downstreamCancelBehindAnEmptySourceTest", 4),
  ("sourceMadeOfEmptyIsRunTest", 3),
];

/// Each defect of the spec with the first field in which the stage differs from it. The first four are
/// #3621: a source that waits for its element was not told that the stage had let it go. The last two are
/// #3641: the stage ran `Source.empty`, or it could leave out more than that one source.
const MUTANTS: &[(&str, &str)] = &[
  ("bugSwitchKeepsPreviousTest", "step 2 MainPush.open: expected 2, got 1"),
  ("bugFailWithoutCancelTest", "step 2 MainFail.asked: expected true, got false"),
  ("bugLeaveWithoutCancelTest", "step 2 DownstreamCancel.asked: expected true, got false"),
  ("bugMapFailureKeepsPreviousTest", "step 2 MapFails.asked: expected true, got false"),
  ("bugBrokenSourceIsIgnoredTest", r#"step 2 MainPushBroken.main: expected {"tag":"Open"}, got {"tag":"Cancelled"}"#),
  ("bugEmitStaleElementTest", "step 2 OvertakenElement.got: expected 1, got 0"),
  ("bugStaleFinishRemovesCurrentTest", "step 2 OvertakenFinish.asked: expected false, got true"),
  ("bugCompleteWithActiveSubstreamTest", "step 2 MainFinish.asked: expected false, got true"),
  ("bugNoRepullAfterSwitchTest", "step 1 MainPush.mainAsked: expected false, got true"),
  ("bugRunsTheEmptySourceTest", "step 2 MainPushEmptyLast.atOnce: expected false, got true"),
  ("bugLeavesOutASourceMadeOfEmptyTest", "step 2 MainPushMadeOfEmptyLast.atOnce: expected true, got false"),
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Running,
  Completed,
  Failed,
  Left,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Main {
  Open,
  Ended,
  Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  got: usize,
  last: u32,
  phase: Phase,
  main: Main,
  main_asked: bool,
  open: usize,
  asked: bool,
  at_once: bool,
}

fn error() -> StreamError {
  StreamError::from_message("a failure")
}

/// What the function of the user makes of an element of the main stream. The next source of the test has
/// the number of the element.
const EMPTY: u32 = 100;
const BROKEN: u32 = 101;
const PANICKING: u32 = 102;
const FAILING_FUNCTION: u32 = 103;
const MADE_OF_EMPTY: u32 = 104;

type Sources = Arc<Mutex<Vec<PortUser>>>;

fn lock(sources: &Sources) -> MutexGuard<'_, Vec<PortUser>> {
  sources.lock().expect("sources")
}

fn source_of(user: &PortUser) -> Source<u32> {
  Source::from_graph(GraphFragment::from_stage(user.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))))
}

fn create(sources: &Sources, element: u32) -> Result<Source<u32>, StreamError> {
  match element {
    | EMPTY => Ok(Source::empty()),
    | MADE_OF_EMPTY => Ok(Source::empty().named("made")),
    | BROKEN => Ok(Source::from_graph(GraphFragment::from_stage(BrokenStage(error)))),
    | PANICKING => {
      Ok(Source::from_graph(GraphFragment::from_stage(BrokenStage(|| panic::resume_unwind(Box::new("a panic"))))))
    },
    | FAILING_FUNCTION => Err(error()),
    | _ => {
      let user = PortUser::default();
      lock(sources).push(user.clone());
      Ok(source_of(&user))
    },
  }
}

/// A source whose logic cannot be created (`FailingInnerMat`, `FlowSwitchSpec.scala:122-131`).
struct BrokenStage(fn() -> StreamError);

impl GraphStage for BrokenStage {
  type Mat = NotUsed;
  type Shape = Outlet<u32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    _: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    Err((self.0)())
  }
}

struct Bench {
  system: RestingSystem,
  main: PortUser,
  receiver: PortUser,
  sources: Sources,
  /// How many elements the receiver has asked for.
  requests: usize,
  /// The receiver saw the completion in the step in which the main stream ended.
  at_once: Arc<AtomicBool>,
}

impl Bench {
  fn start(system: RestingSystem) -> Self {
    let (main, receiver, sources) = (PortUser::default(), PortUser::default(), Sources::default());
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    let created = sources.clone();
    source_of(&main)
      .via_stage(MapStage::try_new(move |element| create(&created, element)))
      .via_stage(SwitchStage::new())
      .to(sink)
      .run(&system.materializer)
      .expect("a running stream");
    let mut bench = Self { system, main, receiver, sources, requests: 0, at_once: Arc::default() };
    bench.system.rest();
    bench
  }

  fn current(&self) -> PortUser {
    lock(&self.sources).last().expect("an inner source").clone()
  }

  fn push(&self) {
    let next = lock(&self.sources).len() + 1;
    self.main.act(Act::Give(u32::try_from(next).expect("a small number")));
  }

  /// The main stream does `acts` and then completes. The look at the receiver waits in the island from before
  /// that step on, so it comes behind the step and in front of any source that the step has started. The main
  /// stage stays for it.
  fn end_main(&self, acts: Vec<Act>) {
    let (main, receiver, at_once) = (self.main.clone(), self.receiver.clone(), self.at_once.clone());
    let look = move || at_once.store(receiver.sight().input_end == Some("completed"), Ordering::SeqCst);
    let queue_look = move || main.act(Act::All(vec![Act::Call(Box::new(look)), Act::KeepGoing(false)]));
    let step = [Act::KeepGoing(true), Act::Call(Box::new(queue_look))].into_iter().chain(acts).chain([Act::Complete]);
    self.main.act(Act::All(step.collect()));
  }

  fn act(&mut self, action: &str) {
    match action {
      | "MainPush" => self.push(),
      | "MainPushEmpty" => self.main.act(Act::Give(EMPTY)),
      | "MainPushEmptyLast" => self.end_main(vec![Act::Give(EMPTY)]),
      | "MainPushMadeOfEmptyLast" => self.end_main(vec![Act::Give(MADE_OF_EMPTY)]),
      | "MainPushBroken" => self.main.act(Act::Give(BROKEN)),
      | "MapFails" => self.main.act(Act::Give(FAILING_FUNCTION)),
      // The system does not rest in between, so on one thread the element or the completion is under way
      // when the stage switches.
      | "OvertakenElement" => {
        self.current().act(Act::Give(self.number()));
        self.push();
      },
      | "OvertakenFinish" => {
        self.current().act(Act::Complete);
        self.push();
      },
      | "SubPush" => self.current().act(Act::Give(self.number())),
      | "SubFinish" => self.current().act(Act::Complete),
      | "SubFail" => self.current().act(Act::Fail(error())),
      | "MainFinish" => self.end_main(Vec::new()),
      | "MainFail" => self.main.act(Act::Fail(error())),
      | "DownstreamPull" => {
        self.requests += 1;
        self.receiver.act(Act::Ask);
      },
      | "DownstreamCancel" => self.receiver.act(Act::CancelWithoutCause),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  /// The number of the current source, which it gives as its element.
  fn number(&self) -> u32 {
    u32::try_from(lock(&self.sources).len()).expect("a small number")
  }

  fn seen(&self) -> Seen {
    let sources = lock(&self.sources);
    let open: Vec<bool> =
      sources.iter().map(PortUser::sight).filter(|source| source.output_end.is_none()).map(|s| s.asked).collect();
    let (main, receiver) = (self.main.sight(), self.receiver.sight());
    assert!(receiver.got <= self.requests, "the receiver got an element that it has not asked for");
    Seen {
      got: receiver.got,
      last: receiver.last,
      phase: match receiver.input_end {
        | None => Phase::Running,
        | Some("completed") => Phase::Completed,
        | Some("failed") => Phase::Failed,
        | Some(_) => Phase::Left,
      },
      main: match main.output_end {
        | None => Main::Open,
        | Some("ended") => Main::Ended,
        | Some(_) => Main::Cancelled,
      },
      main_asked: main.output_end.is_none() && main.asked,
      open: open.len(),
      asked: open.contains(&true),
      at_once: self.at_once.load(Ordering::SeqCst),
    }
  }
}

struct Switching {
  threads: bool,
  bench: Option<Bench>,
}

impl Switching {
  fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Switching {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system));
    } else {
      self.bench.as_mut().expect("a run starts with `Init`").act(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run starts with `Init`").seen())
  }
}

impl Driver for Switching {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Switching> for Seen {
  fn from_driver(driver: &Switching) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Switching {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_map_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Switching::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_map_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Switching::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn switch_map_follows_the_cached_runs() {
  replay_cached_runs("switch_map_contract", RUNS, Switching::on_this_thread);
}

#[test]
fn switch_map_follows_the_cached_runs_on_threads() {
  replay_cached_runs("switch_map_contract", RUNS, Switching::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_map_rejects_the_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, Switching::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_map_rejects_the_mutants_on_threads() {
  assert_rejects_run_mutants(SPEC, MUTANTS, Switching::on_threads);
}

/// A panic while the source is materialized ends the stream like an error, and the waiting source stops.
#[test]
fn a_panicking_source_fails_the_stage() {
  for system in [RestingSystem::on_this_thread(), RestingSystem::on_threads()] {
    let mut bench = Bench::start(system);
    bench.act("MainPush");
    bench.main.act(Act::Give(PANICKING));
    bench.system.rest();
    let seen = bench.seen();
    assert_eq!((seen.phase, seen.main, seen.open), (Phase::Failed, Main::Cancelled, 0));
  }
}

/// The materializer shuts down while a source waits for its element, and the stream lets go of the source
/// and of the function that has created it.
#[test]
fn an_abrupt_end_releases_the_function() {
  for system in [RestingSystem::on_this_thread(), RestingSystem::on_threads()] {
    let mut bench = Bench::start(system);
    bench.act("MainPush");
    let sources = bench.sources.clone();
    drop(bench);
    assert_eq!(Arc::strong_count(&sources), 1, "the stream has let go of the function");
  }
}
