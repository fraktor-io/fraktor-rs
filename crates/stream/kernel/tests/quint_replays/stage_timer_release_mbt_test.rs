// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/interface/stage_timer_release_contract.qnt`: ends the timed stages of a graph, and a graph that
//! never ran, in the ways of the spec, and reads which timers and handlers are left. An actor hosts the graph, or its
//! owner fires the timers.

use std::{
  collections::BTreeSet,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerHandler, TimerKey},
  error::StreamError,
  fusing::GraphInterpreterShell,
  interpreter::GraphInterpreter,
  stage::{callback::AsyncCallback, StageContext, StageLogic},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use super::{
  log_records::LogRecords,
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  owned_graph::OwnedGraph,
  stage_timer_tasks_test::{Island, SOURCE},
};

const SPEC: &str = "specs/interface/stage_timer_release_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("aStageThatCompletesLeavesNoTimerTest", 3),
  ("aStageWhoseTimerThrowsLeavesNoTimerTest", 3),
  ("everyPartOfAStageGoesBehindPanicsTest", 3),
  ("aHandlerGoesBehindTheExceptionOfItsTimerTest", 3),
  ("aTimerThatHasFiredFailsNoStageTest", 3),
  ("aShutdownGoesOnBehindPanicsTest", 2),
  ("anEndedGraphKeepsItsPanicTest", 2),
  ("aDroppedGraphKeepsItsPanicTest", 2),
  ("noTwoPanicsMeetInAnEndedGraphTest", 2),
  ("noTwoPanicsMeetInADroppedGraphTest", 2),
];

/// Without an actor a timer waits in a queue and has no task whose cancellation could panic.
const TASK_RUNS: &[(&str, usize)] = &[("oneBrittleTaskKeepsNothingTest", 2)];

const HELD: &str = "      held: s.seen.held.filter(p => not(stages.contains(stageOf(p)))),\n";
const FAILED: &str = "s.seen.failedStops.union(stages.filter(st => failing(s, st, spent) != Set()))";
const STOPPED: &str = "      escaped: 0,\n      met: 0,\n";
const ABANDONED: &str = "    seen: { held: Set(), failedStops: Set(), escaped: 0, met: 0 },\n";

/// What `deliver` did for a graph without an actor: the handler was still out when `onTimer` had ended its stage.
const HIDDEN: Mutant<'_> = Mutant {
  name: "BugAThrowingTimerHidesItsHandler",
  run: "aHandlerGoesBehindTheExceptionOfItsTimerTest",
  edits: &[(
    FAILED,
    "s.seen.failedStops.union(stages.filter(st => spent == Set() and failing(s, st, spent) != Set()))",
  )],
  violates: ("aFailedReleaseIsAFailureOfItsStage", "stopStage"),
  diverges: r#"aHandlerGoesBehindTheExceptionOfItsTimerTest step 1 StopStage.failedStops: expected [], got [{"tag":"A"}]"#,
};

const MUTANTS: &[Mutant<'_>] = &[
  HIDDEN,
  Mutant {
    name: "BugAPanicKeepsTheRestOfTheStage",
    run: "oneBrittleTaskKeepsNothingTest",
    edits: &[(
      HELD,
      "      held: s.seen.held.filter(p => not(stages.contains(stageOf(p)))\n        \
       or (failing(s, stageOf(p), spent) != Set() and not(s.brittle.contains(p)))),\n",
    )],
    violates: ("aStoppedStageHoldsNothing", "stopStage"),
    diverges: r#"oneBrittleTaskKeepsNothingTest step 1 StopStage.held: expected [{"tag":"TaskA2"},{"tag":"HandlerA"},{"tag":"TaskB"},{"tag":"HandlerB"}], got [{"tag":"TaskB"},{"tag":"HandlerB"}]"#,
  },
  Mutant {
    name: "BugTheNeighbourLosesItsTimers",
    run: "aStageThatCompletesLeavesNoTimerTest",
    edits: &[(HELD, "      held: if (stages == Set()) s.seen.held else Set(),\n")],
    violates: ("aSurvivorKeepsItsTimers", "stopStage"),
    diverges: r#"aStageThatCompletesLeavesNoTimerTest step 1 StopStage.held: expected [], got [{"tag":"TaskB"},{"tag":"HandlerB"}]"#,
  },
  Mutant {
    name: "BugAFailedReleaseIsSilent",
    run: "everyPartOfAStageGoesBehindPanicsTest",
    edits: &[(FAILED, "s.seen.failedStops")],
    violates: ("aFailedReleaseIsAFailureOfItsStage", "stopStage"),
    diverges: r#"everyPartOfAStageGoesBehindPanicsTest step 1 StopStage.failedStops: expected [], got [{"tag":"A"}]"#,
  },
  // What the registry did before #3901: the first panic unwinds through the drop of the whole collection.
  Mutant {
    name: "BugTwoPanicsOfAStageMeet",
    run: "everyPartOfAStageGoesBehindPanicsTest",
    edits: &[(
      STOPPED,
      "      escaped: 0,\n      met: stages.fold(0, (n, st) => {\n        \
       val parts = failing(s, st, spent).size()\n        if (parts > 1) n + parts - 1 else n\n      }),\n",
    )],
    violates: ("noTwoPanicsMeet", "stopStage"),
    diverges: "everyPartOfAStageGoesBehindPanicsTest step 1 StopStage.met: expected 2, got 0",
  },
  Mutant {
    name: "BugAPanicLeavesAnAbandonedGraph",
    run: "anEndedGraphKeepsItsPanicTest",
    edits: &[(
      ABANDONED,
      "    seen: {\n      held: Set(), failedStops: Set(),\n      \
       escaped: if (s.seen.held.intersect(s.brittle) != Set()) 1 else 0, met: 0,\n    },\n",
    )],
    violates: ("noPanicLeavesTheGraph", "abandon"),
    diverges: "anEndedGraphKeepsItsPanicTest step 1 Abandon.escaped: expected 1, got 0",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Part {
  TaskA1,
  TaskA2,
  HandlerA,
  TaskB,
  HandlerB,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Stage {
  A,
  B,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Ending {
  Completes,
  Fails,
  TimerThrows,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Leaving {
  Ended,
  Dropped,
}

const STAGES: [Stage; 2] = [Stage::A, Stage::B];
/// The tasks with their stages and their delays, by which the scheduler knows them.
const TASKS: [(Part, Stage, Duration); 3] = [
  (Part::TaskA1, Stage::A, Duration::from_millis(11)),
  (Part::TaskA2, Stage::A, Duration::from_millis(12)),
  (Part::TaskB, Stage::B, Duration::from_millis(13)),
];

impl Stage {
  const fn handler(self) -> Part {
    match self {
      | Self::A => Part::HandlerA,
      | Self::B => Part::HandlerB,
    }
  }

  const fn label(self) -> &'static str {
    match self {
      | Self::A => "timed-a",
      | Self::B => "timed-b",
    }
  }

  /// The delay of the timer that throws.
  const fn first_delay(self) -> Duration {
    match self {
      | Self::A => TASKS[0].2,
      | Self::B => TASKS[2].2,
    }
  }
}

/// The part of the state of the spec that the replay reads from the graph.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  held: BTreeSet<Part>,
  failed_stops: BTreeSet<Stage>,
  escaped: usize,
  met: usize,
}

/// The parts whose release panics, while the graph is under test.
struct Brittle {
  parts: BTreeSet<Part>,
  armed: AtomicBool,
  /// The handlers that are not dropped yet.
  handlers: Mutex<BTreeSet<Part>>,
  met: AtomicUsize,
}

impl Brittle {
  /// Panics for a brittle part. While another panic unwinds it is counted instead, because it would end the process.
  fn release(&self, part: Part) {
    if !self.armed.load(Ordering::SeqCst) || !self.parts.contains(&part) {
      return;
    }
    if thread::panicking() {
      self.met.fetch_add(1, Ordering::SeqCst);
    } else {
      panic!("the release of {part:?}");
    }
  }
}

struct Throwing {
  part: Part,
  brittle: Arc<Brittle>,
}

impl TimerHandler for Throwing {
  fn on_timer(&mut self, _: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    panic!("the exception of onTimer")
  }
}

impl Drop for Throwing {
  fn drop(&mut self) {
    self.brittle.handlers.lock().unwrap().remove(&self.part);
    self.brittle.release(self.part);
  }
}

/// A graph that runs.
trait Running {
  fn stop(&mut self, stage: Stage, ending: Ending);

  fn shut_down(&mut self);

  /// Whether the timer of `task` still waits.
  fn holds(&self, task: usize) -> bool;

  fn records(&self) -> &LogRecords;
}

/// An island whose timers are tasks of a scheduler.
struct Hosted {
  island: Island,
  ends: Vec<AsyncCallback<Ending>>,
  records: LogRecords,
}

impl Running for OwnedGraph {
  fn stop(&mut self, stage: Stage, ending: Ending) {
    match ending {
      | Ending::TimerThrows => assert_eq!(self.fire_at(stage.first_delay()), 1, "one timer of {stage:?} is due"),
      | Ending::Fails => self.on(stage as usize, |_| Err(StreamError::from_message("the stage fails"))),
      | Ending::Completes => self.on(stage as usize, |cx| {
        cx.complete_stage();
        Ok(())
      }),
    }
  }

  fn shut_down(&mut self) {
    self.finish();
  }

  fn holds(&self, task: usize) -> bool {
    self.timers.slot(TASKS[task].1 as usize, key(task)).is_some_and(|slot| slot.is_active())
  }

  fn records(&self) -> &LogRecords {
    &self.records
  }
}

/// The graph before its materialization has succeeded.
struct Unstarted {
  shell: GraphInterpreterShell,
  timers: StageTimerRegistry,
}

enum Graph {
  Running(Box<dyn Running>),
  Unstarted(Option<Box<Unstarted>>),
}

type Start = fn(&Arc<Brittle>) -> Box<dyn Running>;

struct Releasing {
  start: Start,
  graph: Graph,
  brittle: Arc<Brittle>,
  escaped: usize,
}

impl Drop for Releasing {
  /// What a run leaves goes without a panic.
  fn drop(&mut self) {
    self.brittle.armed.store(false, Ordering::SeqCst);
  }
}

fn timed_stage(timers: &StageTimerRegistry, index: usize, stage: Stage, brittle: &Arc<Brittle>) -> StageLogic {
  let mut logic = StageLogic::new(vec![], vec![]);
  logic.set_label(stage.label());
  logic.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  timers.install(&mut logic, index, Box::new(Throwing { part: stage.handler(), brittle: brittle.clone() }));
  logic
}

const fn key(task: usize) -> TimerKey {
  TimerKey::new(task as _)
}

/// Schedules every timer of `stage`.
fn schedule(timers: &StageTimerRegistry, index: usize, stage: Stage) {
  for (task, (_, _, delay)) in TASKS.into_iter().enumerate().filter(|(_, (_, owner, _))| *owner == stage) {
    timers.stage_timers(index).schedule_once(key(task), delay).expect("wait for the time of the timer");
  }
}

/// The stages whose end was logged as a failure, and the number of all other errors: the panic of a release that
/// leaves the graph fails its actor.
fn errors(records: &LogRecords) -> (BTreeSet<Stage>, usize) {
  let errors: Vec<_> = records.all().into_iter().filter(|record| record.level == LogLevel::Error).collect();
  let failed = |stage: &Stage| {
    let start = format!("Error during postStop in [{}]", stage.label());
    errors.iter().filter(|record| record.message.starts_with(&start)).count()
  };
  let others = errors.len() - STAGES.iter().map(failed).sum::<usize>();
  (STAGES.into_iter().filter(|stage| failed(stage) > 0).collect(), others)
}

fn on_an_actor(brittle: &Arc<Brittle>) -> Box<dyn Running> {
  Box::new(Hosted::new(brittle))
}

fn by_its_owner(brittle: &Arc<Brittle>) -> Box<dyn Running> {
  Box::new(OwnedGraph::start(|timers| {
    let timed = |stage: Stage| {
      schedule(timers, stage as usize, stage);
      timed_stage(timers, stage as usize, stage, brittle)
    };
    STAGES.map(timed).into()
  }))
}

impl Hosted {
  fn new(brittle: &Arc<Brittle>) -> Self {
    let mut ends = Vec::new();
    let mut island = Island::start_with(|timers, _, tasks| {
      for (part, _, delay) in TASKS {
        let brittle = brittle.clone();
        tasks.when_cancelled(delay, move || brittle.release(part));
      }
      let stages = STAGES.map(|stage| {
        let index = SOURCE + stage as usize;
        let mut logic = timed_stage(timers, index, stage, brittle);
        schedule(timers, index, stage);
        ends.push(logic.async_callback(|cx, ending| match ending {
          | Ending::Fails => Err(StreamError::from_message("the stage fails")),
          | _ => {
            cx.complete_stage();
            Ok(())
          },
        }));
        logic
      });
      (stages.into(), vec![])
    });
    let records = LogRecords::attach(&mut island.system);
    Self { island, ends, records }
  }
}

impl Running for Hosted {
  fn stop(&mut self, stage: Stage, ending: Ending) {
    if matches!(ending, Ending::TimerThrows) {
      self.island.run(stage.first_delay());
    } else {
      self.ends[stage as usize].invoke(ending);
      self.island.settle();
    }
  }

  fn shut_down(&mut self) {
    self.island.materializer.shutdown();
    self.island.settle();
  }

  fn holds(&self, task: usize) -> bool {
    self.island.tasks.live(TASKS[task].2) > 0
  }

  fn records(&self) -> &LogRecords {
    &self.records
  }
}

impl Unstarted {
  fn new(brittle: &Arc<Brittle>) -> Self {
    let timers = StageTimerRegistry::new(SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))));
    let stages = STAGES.map(|stage| timed_stage(&timers, stage as usize, stage, brittle));
    let shell = GraphInterpreterShell::with_interpreter(1, "unstarted", GraphInterpreter::new(stages.into(), vec![]))
      .with_timers(timers.clone());
    Self { shell, timers }
  }

  fn leave(self, leaving: Leaving) {
    let Self { mut shell, timers } = self;
    match leaving {
      | Leaving::Ended => shell.try_abort(StreamError::from_message("the materialization fails")),
      | Leaving::Dropped => {
        drop(shell);
        drop(timers);
      },
    }
  }
}

impl Releasing {
  fn new(start: Start, started: bool, parts: BTreeSet<Part>) -> Self {
    let brittle = Arc::new(Brittle {
      parts,
      armed: AtomicBool::new(true),
      handlers: Mutex::new(STAGES.map(Stage::handler).into()),
      met: AtomicUsize::new(0),
    });
    let graph = if started {
      Graph::Running(start(&brittle))
    } else {
      Graph::Unstarted(Some(Box::new(Unstarted::new(&brittle))))
    };
    Self { start, graph, brittle, escaped: 0 }
  }

  /// Runs `end` on the graph and notes a panic that leaves it.
  fn run(&mut self, end: impl FnOnce(&mut dyn Running)) {
    let Graph::Running(graph) = &mut self.graph else { panic!("the graph runs") };
    self.escaped += usize::from(catch_unwind(AssertUnwindSafe(|| end(&mut **graph))).is_err());
  }

  fn abandon(&mut self, leaving: Leaving) {
    let Graph::Unstarted(graph) = &mut self.graph else { panic!("the graph has not started") };
    let graph = graph.take().expect("the graph is left once");
    self.escaped += usize::from(catch_unwind(AssertUnwindSafe(|| graph.leave(leaving))).is_err());
  }
}

impl ReplayDriver for Releasing {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => *self = Self::new(self.start, pick(step, "started"), pick(step, "brittle")),
      | "StopStage" => {
        let (stage, ending) = (pick(step, "stage"), pick(step, "ending"));
        self.run(|graph| graph.stop(stage, ending));
      },
      | "ShutDown" => self.run(|graph| graph.shut_down()),
      | "Abandon" => self.abandon(pick(step, "leaving")),
      // The model has ended: the state is only compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let mut held = self.brittle.handlers.lock().unwrap().clone();
    let (mut failed_stops, mut escaped) = (BTreeSet::new(), self.escaped);
    if let Graph::Running(running) = &self.graph {
      held.extend((0..TASKS.len()).filter(|task| running.holds(*task)).map(|task| TASKS[task].0));
      let (failed, others) = errors(running.records());
      failed_stops = failed;
      escaped += others;
    }
    Ok(Seen { held, failed_stops, escaped, met: self.brittle.met.load(Ordering::SeqCst) })
  }
}

impl Driver for Releasing {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Releasing> for Seen {
  fn from_driver(driver: &Releasing) -> QuintResult<Self> {
    driver.observe_state()
  }
}

/// The first action builds the graph of the run, which `start` starts.
fn unstarted(start: Start) -> impl Fn() -> Releasing {
  move || Releasing::new(start, false, BTreeSet::new())
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_timer_release_replays_the_runs() {
  replay_mbt(SPEC, RUNS, unstarted(on_an_actor));
  replay_mbt(SPEC, TASK_RUNS, unstarted(on_an_actor));
  replay_mbt(SPEC, RUNS, unstarted(by_its_owner));
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn stage_timer_release_follows_the_cached_runs() {
  replay_cached_runs("stage_timer_release_contract", RUNS, unstarted(on_an_actor));
  replay_cached_runs("stage_timer_release_contract", TASK_RUNS, unstarted(on_an_actor));
  replay_cached_runs("stage_timer_release_contract", RUNS, unstarted(by_its_owner));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_timer_release_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, unstarted(on_an_actor));
  assert_rejects_mutants(SPEC, &[HIDDEN], unstarted(by_its_owner));
}
