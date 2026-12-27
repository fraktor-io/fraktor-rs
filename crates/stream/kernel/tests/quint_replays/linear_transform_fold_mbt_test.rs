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

//! Replay linear transformations and accumulators on a live graph interpreter.

use crate::accumulator_probe::Probe;
use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};
use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    attributes::Attributes, dsl::Flow, graph_ops::GraphFlow, operators::AccumulateStage,
    supervision::SupervisionDecider, traversal::NotUsed,
  },
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};
use std::io;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

const SPEC: &str = "specs/interface/linear_transform_fold_contract.qnt";
const RUNS: &[(&str, usize)] = &[
  ("foldResumeKeepsPartialMutationTest", 5),
  ("foldRestartDiscardsPartialMutationTest", 5),
  ("foldWhileResumeKeepsPartialMutationTest", 4),
  ("scanResumeKeepsPartialMutationTest", 5),
  ("reduceResumeKeepsPartialMutationTest", 5),
  ("statefulMapResumeKeepsPartialMutationTest", 5),
  ("statefulMapRestartDiscardsPartialMutationTest", 5),
  ("statefulMapStopClosesPartialMutationTest", 3),
  ("transformAndCollectTest", 4),
  ("collectFirstAndWhileTest", 3),
  ("collectWhileStopsOnMissTest", 3),
  ("scanEmitsZeroThenStepsTest", 5),
  ("foldAndReduceTest", 4),
  ("reduceNonEmptyAndEmptyTest", 4),
  ("statefulMapLifecycleTest", 3),
  ("statefulMapTwoInputsTest", 4),
  ("emptyReduceTest", 2),
  ("emptyFoldTest", 2),
  ("foldWhileTest", 4),
  ("emptyScanTest", 3),
  ("scanResumeKeepsAccTest", 5),
  ("scanRestartReemitsZeroTest", 4),
  ("scanStopFailsTest", 3),
  ("foldResumeKeepsAccTest", 4),
  ("foldRestartResetsToZeroTest", 4),
  ("foldStopFailsTest", 2),
  ("foldWhileResumeTest", 4),
  ("foldWhileRestartTest", 4),
  ("foldWhileStopTest", 2),
  ("reduceResumeKeepsAccTest", 5),
  ("reduceRestartEmptyFailsTest", 4),
  ("reduceRestartThenStepTest", 5),
  ("reduceStopTest", 3),
  ("statefulMapResumeNoCloseTest", 4),
  ("statefulMapRestartClosesAndResetsTest", 5),
  ("statefulMapStopEmitsTailAndFailsTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugResumeRollsBackPartialMutation",
    run: "foldResumeKeepsPartialMutationTest",
    edits: &[("| Resume => s", "| Resume => { ...s, hasAcc: state.hasAcc, accValue: state.accValue }")],
    violates: ("resumePreservesState", "superviseFail"),
    diverges: "foldResumeKeepsPartialMutationTest step 2 SuperviseFail.accValue: expected 12, got 16",
  },
  Mutant {
    name: "BugFoldRestartKeepsPartialMutation",
    run: "foldRestartDiscardsPartialMutationTest",
    edits: &[("| Restart => restarted(s)", "| Restart => if (mutated and s.operator == Fold) s else restarted(s)")],
    violates: ("restartClearsState", "superviseFail"),
    diverges: "foldRestartDiscardsPartialMutationTest step 2 SuperviseFail.accValue: expected 16, got 10",
  },
  Mutant {
    name: "BugFilterMissSkipsPull",
    run: "transformAndCollectTest",
    edits: &[
      (
        "pullPending: true },\n    lastAction' = TransformStep",
        "pullPending: matched },\n    lastAction' = TransformStep",
      ),
      (".then(transformStep(false)).then(transformStep(true)).then(finish)", ".then(transformStep(false))"),
    ],
    violates: ("filterMissAlwaysRepulls", "transformStep"),
    diverges: "transformAndCollectTest step 1 TransformStep.pullPending: expected false, got true",
  },
  Mutant {
    name: "BugCollectFirstEmitsTwice",
    run: "collectFirstAndWhileTest",
    edits: &[(
      "outCount: 1, phase: Completed, pullPending: false },\n    lastAction' = CollectFirstMatch",
      "outCount: 2, phase: Running, pullPending: true },\n    lastAction' = CollectFirstMatch",
    )],
    violates: ("collectFirstAtMostOneOut", "collectFirstMatch"),
    diverges: "collectFirstAndWhileTest step 2 CollectFirstMatch.outCount: expected 2, got 1",
  },
  Mutant {
    name: "BugScanSkipsZero",
    run: "scanEmitsZeroThenStepsTest",
    edits: &[(
      "ready(state, Scan),\n    state' = { ...state,",
      "ready(state, Scan),\n    state' = { ...state, emittedZero: false,",
    )],
    violates: ("scanEmitsZeroBeforeElements", "scanStep"),
    diverges: "scanEmitsZeroThenStepsTest step 2 ScanStep.emittedZero: expected false, got true",
  },
  Mutant {
    name: "BugFoldCompletesWithoutOutput",
    run: "emptyFoldTest",
    edits: &[(
      "phase: Completed, pullPending: false, outCount: 1 }",
      "phase: Completed, pullPending: false, outCount: 0 }",
    )],
    violates: ("foldEmitsExactlyOnceOnComplete", "foldComplete"),
    diverges: "emptyFoldTest step 1 FoldComplete.outCount: expected 0, got 1",
  },
  Mutant {
    name: "BugReduceCompletesEmpty",
    run: "emptyReduceTest",
    edits: &[("phase: if (state.hasAcc) Completed else Failed", "phase: Completed")],
    violates: ("reduceEmptyAlwaysFails", "reduceComplete"),
    diverges: "emptyReduceTest step 1 ReduceComplete.phase: expected {\"tag\":\"Completed\"}, got {\"tag\":\"Failed\"}",
  },
  Mutant {
    name: "BugStatefulMapDropsOnCompleteTail",
    run: "statefulMapLifecycleTest",
    edits: &[(
      "closeCount: state.closeCount + 1, statefulTailEmitted: true",
      "closeCount: state.closeCount + 1, statefulTailEmitted: false",
    )],
    violates: ("statefulMapTailEmittedAtComplete", "statefulMapComplete"),
    diverges: "statefulMapLifecycleTest step 2 StatefulMapComplete.statefulTailEmitted: expected false, got true",
  },
  Mutant {
    name: "BugScanRestartOmitsSeed",
    run: "scanRestartReemitsZeroTest",
    edits: &[("if (s.operator == Scan) s.outCount + 1 else reset.outCount", "reset.outCount")],
    violates: ("restartClearsState", "superviseFail"),
    diverges: "scanRestartReemitsZeroTest step 3 SuperviseFail.outCount: expected 2, got 3",
  },
  Mutant {
    name: "BugFoldResumeResetsAcc",
    run: "foldResumeKeepsAccTest",
    edits: &[("| Resume => s", "| Resume => if (s.operator == Fold) { ...s, accValue: ZERO } else s")],
    violates: ("resumePreservesState", "superviseFail"),
    diverges: "foldResumeKeepsAccTest step 2 SuperviseFail.accValue: expected 10, got 12",
  },
  Mutant {
    name: "BugReduceRestartKeepsAcc",
    run: "reduceRestartEmptyFailsTest",
    edits: &[("hasAcc: seeded(s.operator)", "hasAcc: seeded(s.operator) or s.operator == Reduce")],
    violates: ("restartClearsState", "superviseFail"),
    diverges: "reduceRestartEmptyFailsTest step 2 SuperviseFail.hasAcc: expected true, got false",
  },
  Mutant {
    name: "BugStatefulMapResumeClosesState",
    run: "statefulMapResumeNoCloseTest",
    edits: &[(
      "| Resume => s",
      "| Resume => if (s.operator == StatefulMap) { ...s, closeCount: s.closeCount + 1 } else s",
    )],
    violates: ("resumePreservesState", "superviseFail"),
    diverges: "statefulMapResumeNoCloseTest step 2 SuperviseFail.closeCount: expected 1, got 0",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Strategy {
  Stop,
  Resume,
  Restart,
}

impl Strategy {
  fn decider(self) -> SupervisionDecider {
    match self {
      | Self::Stop => SupervisionDecider::stopping(),
      | Self::Resume => SupervisionDecider::resuming(),
      | Self::Restart => SupervisionDecider::restarting(),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Running,
  Completed,
  Failed,
}

const ZERO: i32 = 10;
const GOOD: i32 = 2;
const STOP_FOLD: i32 = 3;
const PARTIAL_FAIL: i32 = 4;
const BAD: i32 = -1;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Operator {
  MapFilterCollect,
  CollectFirst,
  CollectWhile,
  Scan,
  Fold,
  FoldWhile,
  Reduce,
  StatefulMap,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  operator: Operator,
  strategy: Strategy,
  phase: Phase,
  in_count: usize,
  out_count: usize,
  emitted_zero: bool,
  has_acc: bool,
  acc_value: i32,
  close_count: usize,
  pull_pending: bool,
  stateful_tail_emitted: bool,
}

fn update(sum: &mut i32, n: i32) -> Result<(), io::Error> {
  if n == BAD {
    return Err(io::Error::other("bad input"));
  }
  *sum += n;
  if n == PARTIAL_FAIL {
    return Err(io::Error::other("failed after partial mutation"));
  }
  Ok(())
}

fn operator_flow(op: Operator, strategy: Strategy, closed: Arc<AtomicUsize>) -> Flow<i32, i32, NotUsed> {
  let flow = FlowWithContext::<i32, i32, ()>::as_source_with_context(|_| ());
  let matched = |n: i32| (n > 0).then_some(n * 10);
  let elements = |flow: FlowWithContext<i32, i32, ()>| flow.as_flow().via(Flow::from_function(|(n, ())| n));
  let stage = match op {
    | Operator::MapFilterCollect => return elements(flow.collect(matched)),
    | Operator::CollectFirst => return elements(flow.collect_first(matched)),
    | Operator::CollectWhile => return elements(flow.collect_while(matched)),
    | Operator::Scan => AccumulateStage::try_scan(ZERO, update),
    | Operator::Fold => AccumulateStage::try_fold(ZERO, update),
    | Operator::FoldWhile => AccumulateStage::try_fold_while(ZERO, |sum| Ok(sum % 2 == 0), update),
    | Operator::Reduce => AccumulateStage::try_reduce(update),
    | Operator::StatefulMap => AccumulateStage::try_stateful_map(
      || Ok(0),
      |sum, n| {
        update(sum, n)?;
        Ok(*sum)
      },
      move |sum| {
        closed.fetch_add(1, Ordering::Relaxed);
        Ok::<_, io::Error>(Some(-sum - 1))
      },
    ),
  };
  Flow::from_graph(GraphFlow::from_flow_stage(stage))
    .add_attributes(Attributes::supervision_strategy(strategy.decider()))
}

struct Bench {
  operator: Operator,
  strategy: Strategy,
  closed: Arc<AtomicUsize>,
  probe: Probe<i32, i32>,
  inputs: Vec<i32>,
  pull_pending: bool,
}

impl Bench {
  fn start(operator: Operator, strategy: Strategy) -> Self {
    let closed = Arc::new(AtomicUsize::new(0));
    let mut probe = Probe::new(&operator_flow(operator, strategy, closed.clone()), true);
    if operator != Operator::Scan {
      probe.request();
    }
    let pull_pending = probe.pulled();
    Self { operator, strategy, closed, probe, inputs: vec![], pull_pending }
  }

  fn drive(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "ScanEmitZero" => self.probe.request(),
      | "Finish" | "FoldComplete" | "ReduceComplete" | "StatefulMapComplete" => self.probe.finish(),
      | "Idle" => {},
      | name => {
        let n = match name {
          | "TransformStep" => {
            if pick(step, "matched") {
              GOOD
            } else {
              BAD
            }
          },
          | "CollectFirstMatch" | "ScanStep" | "FoldStep" | "ReduceStep" | "StatefulMapStep" => GOOD,
          | "FoldStop" => STOP_FOLD,
          | "CollectWhileMiss" => BAD,
          | "SuperviseFail" => {
            if pick(step, "mutated") {
              PARTIAL_FAIL
            } else {
              BAD
            }
          },
          | _ => panic!("unknown action {name}"),
        };
        self.probe.push(n);
        self.inputs.push(n);
      },
    }
    self.pull_pending = self.probe.pulled();
  }

  // Complete a second materialization to read a retained value through its output
  // or closing callback. Under Stop, replay with Resume so a final failing input
  // still reveals whether the callback mutated the accumulator before failing.
  fn final_value(&self, phase: Phase) -> Option<i32> {
    let strategy =
      if phase == Phase::Failed && self.strategy == Strategy::Stop { Strategy::Resume } else { self.strategy };
    let mut probe = Probe::new(&operator_flow(self.operator, strategy, Arc::default()), true);
    probe.request();
    for &n in &self.inputs {
      probe.push(n);
    }
    if self.operator == Operator::Scan {
      probe.push(0);
    } else {
      probe.finish();
    }
    let signals = probe.signals.lock().unwrap();
    if let Some(error) = &signals.error {
      assert!(error.contains("reduce over empty stream"), "{error}");
    }
    signals.values.last().copied()
  }

  fn seen(&self) -> Seen {
    let signals = self.probe.signals.lock().unwrap();
    let phase = if signals.completed {
      Phase::Completed
    } else if signals.error.is_some() {
      Phase::Failed
    } else {
      Phase::Running
    };
    let last = signals.values.last().copied();
    let tail = self.operator == Operator::StatefulMap && last.is_some_and(|n| n < 0);
    let acc = match self.operator {
      | Operator::Fold | Operator::FoldWhile | Operator::Reduce => {
        if phase == Phase::Completed {
          last
        } else {
          self.final_value(phase)
        }
      },
      | Operator::Scan => {
        if self.inputs.is_empty() {
          Some(ZERO)
        } else {
          self.final_value(phase)
        }
      },
      | Operator::StatefulMap => {
        let encoded = if phase == Phase::Running { self.final_value(phase) } else { last };
        encoded.map(|n| -n - 1).filter(|n| *n != 0)
      },
      | _ => None,
    };
    Seen {
      operator: self.operator,
      strategy: self.strategy,
      phase,
      in_count: self.inputs.len(),
      out_count: signals.values.len(),
      emitted_zero: self.operator == Operator::Scan && signals.values.first() == Some(&ZERO),
      has_acc: acc.is_some(),
      acc_value: acc.unwrap_or_default(),
      close_count: self.closed.load(Ordering::Relaxed),
      pull_pending: self.pull_pending,
      stateful_tail_emitted: tail,
    }
  }
}

#[derive(Default)]
struct Replay(Option<Bench>);

impl ReplayDriver for Replay {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      self.0 = Some(Bench::start(pick(step, "operator"), pick(step, "strategy")));
    } else {
      self.0.as_mut().expect("Start").drive(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Seen> {
    Ok(self.0.as_ref().expect("Start").seen())
  }
}

impl Driver for Replay {
  type State = Seen;
  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }
  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Seen {
  fn from_driver(driver: &Replay) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn linear_transform_fold_runs_replay() {
  replay_mbt(SPEC, RUNS, Replay::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn linear_transform_fold_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Replay::default);
}
