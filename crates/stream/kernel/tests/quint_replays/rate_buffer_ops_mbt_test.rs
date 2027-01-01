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

//! Replay buffering, batching, conflation and expansion on a live graph interpreter.

use std::{
  panic::panic_any,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
};

use crate::accumulator_probe::{Probe, IN};
use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::Flow,
  error::{BufferOverflowError, StreamError},
  graph_ops::GraphFlow,
  operators::{expand::ExpandStage, BatchStage, BufferStage, FlowStage, OverflowStrategy, TypedFlowStage},
  stage::{CreateContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

const SPEC: &str = "specs/interface/rate_buffer_ops_contract.qnt";
const RUNS: &[(&str, usize)] = &[
  ("batchAggregateResumeKeepsPartialMutationTest", 5),
  ("batchAggregateRestartDropsPartialMutationTest", 5),
  ("batchAggregateStopKeepsPartialMutationTest", 3),
  ("conflateAggregateResumeKeepsPartialMutationTest", 5),
  ("conflateAggregateRestartDropsPartialMutationTest", 5),
  ("conflateAggregateStopKeepsPartialMutationTest", 3),
  ("bufferBackpressureAndDrainTest", 9),
  ("bufferFailsTest", 4),
  ("bufferDropsHeadTest", 5),
  ("bufferDropsTailTest", 5),
  ("bufferDropsAllTest", 4),
  ("batchDeferAndReseedTest", 5),
  ("batchHeavySeedTest", 4),
  ("conflateZeroCostTest", 5),
  ("expandPullAndCompleteTest", 4),
  ("expandWaitsForPullBeforeCompleteTest", 4),
  ("expandExhaustsIteratorTest", 5),
  ("batchAggregateResumePreservesBudgetTest", 4),
  ("batchAggregateRestartDropsAggTest", 3),
  ("batchAggregateStopFailsTest", 3),
  ("conflateAggregateResumeKeepsAggTest", 5),
  ("conflateAggregateRestartResetsAggTest", 3),
  ("conflateAggregateStopTest", 3),
  ("batchPendingFlushStopTest", 4),
  ("batchCostStopTest", 3),
  ("batchSeedStopTest", 2),
  ("conflateSeedStopTest", 2),
  ("batchPendingFlushResumeTest", 4),
  ("batchCostResumeTest", 3),
  ("batchSeedResumeTest", 2),
  ("conflateSeedResumeTest", 2),
  ("batchPendingFlushRestartTest", 4),
  ("batchCostRestartTest", 3),
  ("batchSeedRestartTest", 2),
  ("conflateSeedRestartTest", 2),
  ("batchUpstreamFailureTest", 5),
  ("conflateUpstreamFailureTest", 3),
  ("bufferUpstreamFailureTest", 3),
  ("expandUpstreamFailureTest", 3),
  ("batchCompletesWithNothingHeldTest", 3),
  ("batchCompletesAfterHeldBatchTest", 6),
  ("batchCompletesAfterPendingElementTest", 7),
  ("batchCompletesAfterReseedTest", 6),
  ("batchDrainSeedStopTest", 5),
  ("batchDrainSeedResumeTest", 5),
  ("batchDrainSeedRestartTest", 5),
  ("conflateCompletesWithNothingHeldTest", 5),
  ("conflateCompletesAfterHeldAggregateTest", 6),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugBatchAggregateResumeRollsBackPartialMutation",
    run: "batchAggregateResumeKeepsPartialMutationTest",
    edits: &[(
      "failed(updated),\n    lastAction' = BatchPushAggregateFail",
      "failed(if (state.strategy == Resume) state else updated),\
       \n    lastAction' = BatchPushAggregateFail",
    )],
    violates: ("resumeKeepsBatch", "batchPushAggregateFail"),
    diverges: "batchAggregateResumeKeepsPartialMutationTest step 2 BatchPushAggregateFail.aggMutated: \
               expected false, got true",
  },
  Mutant {
    name: "BugConflateAggregateResumeRollsBackPartialMutation",
    run: "conflateAggregateResumeKeepsPartialMutationTest",
    edits: &[(
      "failed(updated),\n    lastAction' = ConflatePushAggregateFail",
      "failed(if (state.strategy == Resume) state else updated),\
       \n    lastAction' = ConflatePushAggregateFail",
    )],
    violates: ("resumeKeepsBatch", "conflatePushAggregateFail"),
    diverges: "conflateAggregateResumeKeepsPartialMutationTest step 2 ConflatePushAggregateFail.aggMutated: \
               expected false, got true",
  },
  Mutant {
    name: "BugBatchAggregateRestartKeepsPartialMutation",
    run: "batchAggregateRestartDropsPartialMutationTest",
    edits: &[(
      "failed(updated),\n    lastAction' = BatchPushAggregateFail",
      "if (state.strategy == Restart) { ...failed(updated), aggMutated: updated.aggMutated } else failed(updated),\
       \n    lastAction' = BatchPushAggregateFail",
    )],
    violates: ("failuresRespectStrategy", "batchPushAggregateFail"),
    diverges: "batchAggregateRestartDropsPartialMutationTest step 2 BatchPushAggregateFail.aggMutated: \
               expected true, got false",
  },
  Mutant {
    name: "BugBufferEnqueueWhenOutAvailable",
    run: "bufferBackpressureAndDrainTest",
    edits: &[
      ("{ ...state, outAvailable: false }", "{ ...state, bufLen: 1, outAvailable: false }"),
      (".then(bufEnqueue).then(bufEnqueue).then(bufUpstreamComplete).then(bufPull).then(bufPull).then(idle)", ""),
    ],
    violates: ("bufferDirectPassthrough", "bufPushDirect"),
    diverges: "bufferBackpressureAndDrainTest step 2 BufPushDirect.bufLen: expected 1, got 0",
  },
  Mutant {
    name: "BugBackpressurePullsWhenFull",
    run: "bufferBackpressureAndDrainTest",
    edits: &[("not(rejected) and (state.overflow != Backpressure or queued < BUFFER_CAP)", "not(rejected)")],
    violates: ("backpressureStopsPullWhenFull", "bufEnqueue"),
    diverges: "bufferBackpressureAndDrainTest step 4 BufEnqueue.inPulled: expected true, got false",
  },
  Mutant {
    name: "BugBufferCompleteDropsQueued",
    run: "bufferBackpressureAndDrainTest",
    edits: &[
      ("phase: if (state.bufLen == 0) Completed else Running", "phase: Completed"),
      (".then(bufPull).then(bufPull).then(idle)", ""),
    ],
    violates: ("bufferDrainsBeforeComplete", "bufUpstreamComplete"),
    diverges: "bufferBackpressureAndDrainTest step 5 BufUpstreamComplete.phase: \
               expected {\"tag\":\"Completed\"}, got {\"tag\":\"Running\"}",
  },
  Mutant {
    name: "BugBatchDropsPendingOnFlush",
    run: "batchDeferAndReseedTest",
    edits: &[
      ("hasAgg: state.hasPending", "hasAgg: false"),
      (".then(batchPullFlush).then(batchPullFlush)", ".then(batchPullFlush)"),
    ],
    violates: ("batchPreservesPendingOnFlush", "batchPullFlush"),
    diverges: "batchDeferAndReseedTest step 3 BatchPullFlush.hasAgg: expected false, got true",
  },
  Mutant {
    name: "BugConflatePullKeepsDemand",
    run: "conflateZeroCostTest",
    edits: &[("hasAgg: false, outAvailable: false", "hasAgg: false, outAvailable: true")],
    violates: ("conflateNeverBackpressures", "conflatePull"),
    diverges: "conflateZeroCostTest step 4 ConflatePull.outAvailable: expected true, got false",
  },
  Mutant {
    name: "BugExpandStaysRunning",
    run: "expandPullAndCompleteTest",
    edits: &[(
      "phase: if (state.expandIterRem > 0 and not(state.expanded)) Running else Completed",
      "phase: if (state.expandIterRem > 0) Running else Completed",
    )],
    violates: ("expandCompletesWhenExpandedAndUpstreamDone", "expandUpstreamComplete"),
    diverges: "expandPullAndCompleteTest step 3 ExpandUpstreamComplete.phase: \
               expected {\"tag\":\"Running\"}, got {\"tag\":\"Completed\"}",
  },
  Mutant {
    name: "BugBatchAggregateResumeDeductsCost",
    run: "batchAggregateResumePreservesBudgetTest",
    edits: &[
      (
        "failed(updated),\n    lastAction' = BatchPushAggregateFail",
        "failed(if (state.strategy == Resume) { ...updated, batchLeft: state.batchLeft - 1 } else updated),\
         \n    lastAction' = BatchPushAggregateFail",
      ),
      (".then(batchPushAggregateFail(false)).then(batchPushAggregate(1))", ".then(batchPushAggregateFail(false))"),
    ],
    violates: ("resumeKeepsBatch", "batchPushAggregateFail"),
    diverges: "batchAggregateResumePreservesBudgetTest step 2 BatchPushAggregateFail.batchLeft: expected 0, got 1",
  },
  Mutant {
    name: "BugBatchAggregateRestartKeepsAgg",
    run: "batchAggregateRestartDropsAggTest",
    edits: &[(
      "failed(updated),\n    lastAction' = BatchPushAggregateFail",
      "if (state.strategy == Restart) { ...failed(updated), hasAgg: true } else failed(updated),\
         \n    lastAction' = BatchPushAggregateFail",
    )],
    violates: ("failuresRespectStrategy", "batchPushAggregateFail"),
    diverges: "batchAggregateRestartDropsAggTest step 2 BatchPushAggregateFail.hasAgg: expected true, got false",
  },
  Mutant {
    name: "BugConflateAggregateResumeClearsAgg",
    run: "conflateAggregateResumeKeepsAggTest",
    edits: &[(
      "failed(updated),\n    lastAction' = ConflatePushAggregateFail",
      "failed(if (state.strategy == Resume) { ...updated, hasAgg: false } else updated),\
         \n    lastAction' = ConflatePushAggregateFail",
    )],
    violates: ("resumeKeepsBatch", "conflatePushAggregateFail"),
    diverges: "conflateAggregateResumeKeepsAggTest step 2 ConflatePushAggregateFail.hasAgg: expected false, got true",
  },
  Mutant {
    name: "BugBatchCostFailureIsSubstituted",
    run: "batchCostStopTest",
    edits: &[("raised(state, OfCost)", "raised(state, Substituted)")],
    violates: ("failuresKeepTheirInstance", "batchPushCostFail"),
    diverges: "batchCostStopTest step 2 BatchPushCostFail.reason: \
               expected {\"tag\":\"Substituted\"}, got {\"tag\":\"OfCost\"}",
  },
  Mutant {
    name: "BugBatchSeedFailureIsSubstituted",
    run: "batchSeedStopTest",
    edits: &[(
      "raised(state, OfSeed)),\n    lastAction' = BatchPushSeedFail",
      "raised(state, Substituted)),\n    lastAction' = BatchPushSeedFail",
    )],
    violates: ("failuresKeepTheirInstance", "batchPushSeedFail"),
    diverges: "batchSeedStopTest step 1 BatchPushSeedFail.reason: \
               expected {\"tag\":\"Substituted\"}, got {\"tag\":\"OfSeed\"}",
  },
  Mutant {
    name: "BugBatchAggregateFailureIsSubstituted",
    run: "batchAggregateStopFailsTest",
    edits: &[(
      "failed(updated),\n    lastAction' = BatchPushAggregateFail",
      "failed(raised(updated, Substituted)),\n    lastAction' = BatchPushAggregateFail",
    )],
    violates: ("failuresKeepTheirInstance", "batchPushAggregateFail"),
    diverges: "batchAggregateStopFailsTest step 2 BatchPushAggregateFail.reason: \
               expected {\"tag\":\"Substituted\"}, got {\"tag\":\"OfAggregate\"}",
  },
  Mutant {
    name: "BugBatchFlushFailureIsSubstituted",
    run: "batchPendingFlushStopTest",
    edits: &[("raised(emptyBatch(state), OfCost)", "raised(emptyBatch(state), Substituted)")],
    violates: ("failuresKeepTheirInstance", "batchPullPendingFail"),
    diverges: "batchPendingFlushStopTest step 3 BatchPullPendingFail.reason: \
               expected {\"tag\":\"Substituted\"}, got {\"tag\":\"OfCost\"}",
  },
  Mutant {
    name: "BugUpstreamFailureIsSubstituted",
    run: "batchUpstreamFailureTest",
    edits: &[("reason: OfUpstream", "reason: Substituted")],
    violates: ("failuresKeepTheirInstance", "upstreamFail"),
    diverges: "batchUpstreamFailureTest step 3 UpstreamFail.reason: \
               expected {\"tag\":\"Substituted\"}, got {\"tag\":\"OfUpstream\"}",
  },
  Mutant {
    name: "BugBatchDropsPendingOnDrain",
    run: "batchCompletesAfterPendingElementTest",
    edits: &[
      (
        "hasAgg: pending, batchLeft: state.batchLeft,\n      phase: if (pending) Running else Completed",
        "hasAgg: false, batchLeft: state.batchLeft, phase: Completed",
      ),
      (
        ".expect(state.phase == Running and state.hasAgg and not(state.hasPending) and invariant)\
         \n    .then(batchPullDrain).then(idle)",
        "",
      ),
    ],
    violates: ("batchPreservesPendingOnDrain", "batchPullDrain"),
    diverges: "batchCompletesAfterPendingElementTest step 4 BatchPullDrain.hasAgg: expected false, got true",
  },
  Mutant {
    name: "BugBatchCompletesWithBatchHeld",
    run: "batchCompletesAfterHeldBatchTest",
    edits: &[
      (
        "phase: if (state.hasAgg) Running else Completed },\n    lastAction' = BatchUpstreamComplete",
        "phase: Completed },\n    lastAction' = BatchUpstreamComplete",
      ),
      (
        ".then(batchPushAggregate(1)).then(batchPushAggregate(1)).then(batchUpstreamComplete)\
         \n    .expect(state.phase == Running and state.hasAgg and invariant)\n    .then(batchPullDrain).then(idle)",
        ".then(batchPushAggregate(1)).then(batchPushAggregate(1)).then(batchUpstreamComplete)",
      ),
    ],
    violates: ("batchDrainsBeforeComplete", "batchUpstreamComplete"),
    diverges: "batchCompletesAfterHeldBatchTest step 3 BatchUpstreamComplete.phase: \
               expected {\"tag\":\"Completed\"}, got {\"tag\":\"Running\"}",
  },
  Mutant {
    name: "BugConflateCompletesWithAggregateHeld",
    run: "conflateCompletesAfterHeldAggregateTest",
    edits: &[
      (
        "phase: if (state.hasAgg) Running else Completed },\n    lastAction' = ConflateUpstreamComplete",
        "phase: Completed },\n    lastAction' = ConflateUpstreamComplete",
      ),
      (".expect(state.phase == Running and state.hasAgg and invariant)\n    .then(conflatePull).then(idle)", ""),
    ],
    violates: ("batchDrainsBeforeComplete", "conflateUpstreamComplete"),
    diverges: "conflateCompletesAfterHeldAggregateTest step 3 ConflateUpstreamComplete.phase: \
               expected {\"tag\":\"Completed\"}, got {\"tag\":\"Running\"}",
  },
  Mutant {
    name: "BugBatchDrainFailureIsSubstituted",
    run: "batchDrainSeedStopTest",
    edits: &[("raised(emptyBatch(state), OfSeed)", "raised(emptyBatch(state), Substituted)")],
    violates: ("failuresKeepTheirInstance", "batchPullDrainSeedFail"),
    diverges: "batchDrainSeedStopTest step 4 BatchPullDrainSeedFail.reason: \
               expected {\"tag\":\"Substituted\"}, got {\"tag\":\"OfSeed\"}",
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

/// Where the error that the receiver got was raised.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Reason {
  NoFailure,
  OfOperator,
  OfCost,
  OfSeed,
  OfAggregate,
  OfUpstream,
  Substituted,
}

/// The errors of one stream. They read the same, so only the instance tells where one was raised.
#[derive(Clone)]
struct Errors {
  cost: StreamError,
  seed: StreamError,
  aggregate: StreamError,
  upstream: StreamError,
}

impl Errors {
  fn new() -> Self {
    let error = || StreamError::from_message("a failure");
    Self { cost: error(), seed: error(), aggregate: error(), upstream: error() }
  }

  fn reason_of(&self, received: Option<&StreamError>) -> Reason {
    let Some(received) = received else {
      return Reason::NoFailure;
    };
    if received.downcast_ref::<BufferOverflowError>().is_some() {
      return Reason::OfOperator;
    }
    let raised = [
      (&self.cost, Reason::OfCost),
      (&self.seed, Reason::OfSeed),
      (&self.aggregate, Reason::OfAggregate),
      (&self.upstream, Reason::OfUpstream),
    ];
    raised.iter().find(|(error, _)| error.same_instance(received)).map_or(Reason::Substituted, |(_, reason)| *reason)
  }
}

/// How a function of the user hands over its error: `try_weighted` takes a returned one, `weighted` a thrown one.
#[derive(Clone, Copy)]
enum Raise {
  Returned,
  Thrown,
}

const RAISES: [Raise; 2] = [Raise::Returned, Raise::Thrown];

const COST_ERROR: i32 = -1;
const SEED_ERROR: i32 = -2;
const AGGREGATE_ERROR: i32 = -3;
const PARTIAL_AGGREGATE_ERROR: i32 = -4;
// Successful costs sum to at most three in a batch. Reserve the hundreds for
// failed updates so a retained mutation cannot be mistaken for consumed weight.
const PARTIAL_MARK: i32 = 100;
const MAX: i32 = 2;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Operator {
  Buffer,
  Batch,
  Conflate,
  Expand,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Overflow {
  DropHead,
  DropTail,
  DropBuffer,
  Backpressure,
  Fail,
}

impl Overflow {
  fn policy(self) -> OverflowStrategy {
    match self {
      | Self::DropHead => OverflowStrategy::DropHead,
      | Self::DropTail => OverflowStrategy::DropTail,
      | Self::DropBuffer => OverflowStrategy::DropBuffer,
      | Self::Backpressure => OverflowStrategy::Backpressure,
      | Self::Fail => OverflowStrategy::Fail,
    }
  }
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  operator: Operator,
  overflow: Overflow,
  strategy: Strategy,
  phase: Phase,
  buf_len: usize,
  out_available: bool,
  in_pulled: bool,
  upstream_done: bool,
  batch_left: i32,
  has_agg: bool,
  agg_mutated: bool,
  has_pending: bool,
  pending_cost: i32,
  expand_iter_rem: usize,
  expanded: bool,
  reason: Reason,
}

// The untyped FlowStage constructors below all accept and emit i32.
struct Numbers(Box<dyn FlowStage<Mat = NotUsed>>);

impl TypedFlowStage for Numbers {
  type In = i32;
  type Out = i32;
}

impl FlowStage for Numbers {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    self.0.create_logic_and_materialized_value(input, output, cx)
  }
}

/// The functions that the stream gives to `batchWeighted`. An input tells which of them fails.
#[derive(Clone)]
struct Functions {
  errors: Errors,
  fail_cost: Arc<AtomicBool>,
  fail_seed: Arc<AtomicBool>,
}

impl Functions {
  fn cost(&self, n: i32) -> Result<i64, StreamError> {
    if n == COST_ERROR || self.fail_cost.swap(false, Ordering::Relaxed) {
      Err(self.errors.cost.clone())
    } else {
      Ok(i64::from(n.max(1)))
    }
  }

  fn seed(&self, n: i32) -> Result<i32, StreamError> {
    if n == SEED_ERROR || self.fail_seed.swap(false, Ordering::Relaxed) {
      Err(self.errors.seed.clone())
    } else {
      Ok(n)
    }
  }

  fn aggregate(&self, sum: &mut i32, n: i32) -> Result<(), StreamError> {
    if n == AGGREGATE_ERROR {
      return Err(self.errors.aggregate.clone());
    }
    if n == PARTIAL_AGGREGATE_ERROR {
      *sum += PARTIAL_MARK;
      return Err(self.errors.aggregate.clone());
    }
    *sum += n;
    Ok(())
  }

  fn batch(&self, raise: Raise) -> BatchStage<i32, i32> {
    let (cost, seed, aggregate) = (self.clone(), self.clone(), self.clone());
    let max = i64::from(MAX);
    match raise {
      | Raise::Returned => BatchStage::try_weighted(
        max,
        move |n: &i32| cost.cost(*n),
        move |n| seed.seed(n),
        move |sum: &mut i32, n| aggregate.aggregate(sum, n),
      ),
      | Raise::Thrown => BatchStage::weighted(
        max,
        move |n: &i32| or_throw(cost.cost(*n)),
        move |n| or_throw(seed.seed(n)),
        move |sum: &mut i32, n| or_throw(aggregate.aggregate(sum, n)),
      ),
    }
  }

  fn conflate(&self, raise: Raise) -> BatchStage<i32, i32> {
    let (seed, aggregate) = (self.clone(), self.clone());
    match raise {
      | Raise::Returned => {
        BatchStage::try_conflate_with_seed(move |n| seed.seed(n), move |sum: &mut i32, n| aggregate.aggregate(sum, n))
      },
      | Raise::Thrown => BatchStage::conflate_with_seed(
        move |n| or_throw(seed.seed(n)),
        move |sum: &mut i32, n| or_throw(aggregate.aggregate(sum, n)),
      ),
    }
  }
}

/// `if (i == 3) throw ex` (`FlowBatchSpec.scala:130`).
fn or_throw<T>(result: Result<T, StreamError>) -> T {
  result.unwrap_or_else(|error| panic_any(error))
}

#[derive(Clone, Copy)]
enum Turn {
  Push(i32),
  Pull,
  FailPending,
  Drain,
  FailDrain,
  FailUpstream,
  Complete,
  Idle,
}

struct Stream {
  probe: Probe<i32, i32>,
  functions: Functions,
  upstream_done: bool,
  expansion_start: Option<usize>,
}

impl Stream {
  fn new(op: Operator, overflow: Overflow, strategy: Strategy, raise: Raise) -> Self {
    let attrs = Attributes::supervision_strategy(strategy.decider());
    let functions = Functions { errors: Errors::new(), fail_cost: Arc::default(), fail_seed: Arc::default() };
    let stage: Box<dyn FlowStage<Mat = NotUsed>> = match op {
      | Operator::Buffer => Box::new(BufferStage::<i32>::new(2, overflow.policy())),
      | Operator::Batch => Box::new(functions.batch(raise).with_attributes(attrs)),
      | Operator::Conflate => Box::new(functions.conflate(raise).with_attributes(attrs)),
      | Operator::Expand => Box::new(ExpandStage::new(|n: i32| [n, n].into_iter())),
    };
    let flow = Flow::from_graph(GraphFlow::from_flow_stage(Numbers(stage)));
    Self { probe: Probe::new(&flow, false), functions, upstream_done: false, expansion_start: None }
  }

  fn delivered(&self) -> usize {
    self.probe.signals.lock().unwrap().values.len()
  }

  fn play(&mut self, op: Operator, turn: Turn) {
    match turn {
      | Turn::Push(n) => {
        if op == Operator::Expand {
          self.expansion_start = Some(self.delivered());
        }
        self.probe.push(n);
      },
      | Turn::Complete => {
        self.upstream_done = true;
        self.probe.finish();
      },
      | Turn::Pull => self.probe.request(),
      | Turn::FailPending => {
        self.functions.fail_cost.store(true, Ordering::Relaxed);
        self.probe.request();
        assert!(!self.functions.fail_cost.load(Ordering::Relaxed), "flush must reweigh the pending input");
      },
      | Turn::Drain => {
        // Arming the cost shows that the stage seeds the pending element without weighing it again.
        self.functions.fail_cost.store(true, Ordering::Relaxed);
        self.probe.request();
        assert!(self.functions.fail_cost.swap(false, Ordering::Relaxed), "a drain must not weigh the pending input");
      },
      | Turn::FailDrain => {
        self.functions.fail_seed.store(true, Ordering::Relaxed);
        self.probe.request();
        assert!(!self.functions.fail_seed.load(Ordering::Relaxed), "a drain must seed the pending input");
      },
      | Turn::FailUpstream => self.probe.fail(self.functions.errors.upstream.clone()),
      | Turn::Idle => {},
    }
  }

  fn reason(&self) -> Reason {
    self.functions.errors.reason_of(self.probe.signals.lock().unwrap().failure.as_ref())
  }

  fn phase(&self) -> Phase {
    let signals = self.probe.signals.lock().unwrap();
    if signals.completed {
      Phase::Completed
    } else if signals.error.is_some() {
      Phase::Failed
    } else {
      Phase::Running
    }
  }

  fn demand(&mut self) -> bool {
    self.probe.graph.with_stage_context(self.probe.sink, |cx| cx.has_been_pulled(IN)).unwrap_or(false)
  }

  // Complete a separate materialization to read the actual queued elements and
  // aggregate weights without consuming any demand on the stream being checked.
  fn drain(mut self) -> Vec<i32> {
    let delivered = self.delivered();
    if !self.upstream_done {
      self.probe.finish();
    }
    for _ in 0..=2 {
      if self.phase() != Phase::Running {
        break;
      }
      self.probe.request();
    }
    assert_eq!(self.phase(), Phase::Completed, "drain must complete");
    let signals = self.probe.signals.lock().unwrap();
    signals.values[delivered..].to_vec()
  }
}

struct Bench {
  operator: Operator,
  overflow: Overflow,
  strategy: Strategy,
  raise: Raise,
  stream: Stream,
  turns: Vec<Turn>,
  queued: Vec<i32>,
  in_pulled: bool,
  out_available: bool,
  /// The budget when the source completed. Nothing reads it after that, so no step can show it. Only `Restart`
  /// resets it (`Ops.scala:1206-1210`).
  final_budget: Option<i32>,
}

impl Bench {
  fn start(operator: Operator, overflow: Overflow, strategy: Strategy, raise: Raise) -> Self {
    let mut stream = Stream::new(operator, overflow, strategy, raise);
    let in_pulled = stream.probe.pulled();
    let out_available = stream.demand();
    Self {
      operator,
      overflow,
      strategy,
      raise,
      stream,
      turns: vec![],
      queued: vec![],
      in_pulled,
      out_available,
      final_budget: None,
    }
  }

  fn drive(&mut self, step: &dyn StepView) {
    let turn = match step.action_taken() {
      | "BufPushDirect" | "BufEnqueue" | "ExpandPush" | "ConflatePush" => Turn::Push(1),
      | "BatchPushAggregate" | "BatchPushDeferPending" => Turn::Push(pick(step, "cost")),
      | "BatchPushCostFail" => Turn::Push(COST_ERROR),
      | "BatchPushSeedFail" | "ConflatePushSeedFail" => Turn::Push(SEED_ERROR),
      | "BatchPushAggregateFail" | "ConflatePushAggregateFail" => {
        if pick(step, "mutated") {
          Turn::Push(PARTIAL_AGGREGATE_ERROR)
        } else {
          Turn::Push(AGGREGATE_ERROR)
        }
      },
      | "BufPull" | "BatchPullFlush" | "ConflatePull" | "ExpandPullFromIter" => Turn::Pull,
      | "BatchPullPendingFail" => Turn::FailPending,
      | "BatchPullDrain" => Turn::Drain,
      | "BatchPullDrainSeedFail" => {
        if self.strategy == Strategy::Restart {
          self.final_budget = Some(MAX);
        }
        Turn::FailDrain
      },
      | "BufUpstreamComplete" | "BatchUpstreamComplete" | "ConflateUpstreamComplete" | "ExpandUpstreamComplete" => {
        self.final_budget = Some(self.budget());
        Turn::Complete
      },
      | "UpstreamFail" => Turn::FailUpstream,
      | "Idle" => Turn::Idle,
      | other => panic!("unknown action {other}"),
    };
    let before = self.stream.delivered();
    self.stream.play(self.operator, turn);
    self.turns.push(turn);
    self.in_pulled = self.stream.probe.pulled();
    self.out_available = self.stream.demand();
    if self.operator == Operator::Expand {
      return;
    }
    if matches!(turn, Turn::Pull | Turn::FailPending | Turn::Drain | Turn::FailDrain) && !self.queued.is_empty() {
      let signals = self.stream.probe.signals.lock().unwrap();
      assert_eq!(signals.values[before..], [self.queued[0]], "flush emits the held value before reseeding");
    }
    if self.stream.phase() == Phase::Failed {
      if matches!(turn, Turn::FailUpstream | Turn::Idle) {
        // What the operator held before the failure is lost with it.
        return;
      }
      if matches!(turn, Turn::FailPending | Turn::FailDrain) {
        self.queued.clear();
      } else if matches!(self.operator, Operator::Batch | Operator::Conflate) && self.strategy == Strategy::Stop {
        self.queued = self.replay_prefix_with(Strategy::Resume).drain();
      }
      return;
    }
    self.queued = self.replay_prefix().drain();
    if self.operator == Operator::Batch && self.in_pulled {
      self.check_remaining_budget();
    }
  }

  fn replay_prefix(&self) -> Stream {
    self.replay_prefix_with(self.strategy)
  }

  fn replay_prefix_with(&self, strategy: Strategy) -> Stream {
    let mut other = Stream::new(self.operator, self.overflow, strategy, self.raise);
    for &t in &self.turns {
      other.play(self.operator, t);
    }
    other
  }

  // The retained sum records successful costs. Check the actual budget separately
  // by finding the first unit input the stage defers. A heavy seed can exceed MAX.
  fn check_remaining_budget(&self) {
    let mut other = self.replay_prefix();
    let used = self.held() % PARTIAL_MARK;
    for _ in 0..(MAX - used) {
      other.probe.push(1);
      assert!(other.probe.pulled(), "a unit input still fits after {used} weight");
    }
    other.probe.push(1);
    assert!(!other.probe.pulled(), "a full batch defers the next unit input");
  }

  fn held(&self) -> i32 {
    self.queued.first().copied().unwrap_or_default()
  }

  fn budget(&self) -> i32 {
    match self.operator {
      | Operator::Batch => MAX - self.held() % PARTIAL_MARK,
      | Operator::Conflate => 1,
      | _ => MAX,
    }
  }

  fn seen(&self) -> Seen {
    let raw = self.held();
    let batching = matches!(self.operator, Operator::Batch | Operator::Conflate);
    let (remaining, expanded) = self.stream.expansion_start.map_or((0, false), |start| {
      let emitted = self.stream.delivered() - start;
      (2 - emitted, emitted > 0)
    });
    Seen {
      operator: self.operator,
      overflow: self.overflow,
      strategy: self.strategy,
      phase: self.stream.phase(),
      buf_len: if self.operator == Operator::Buffer { self.queued.len() } else { 0 },
      in_pulled: self.in_pulled,
      out_available: self.out_available,
      upstream_done: self.stream.upstream_done,
      batch_left: self.final_budget.unwrap_or_else(|| self.budget()),
      has_agg: batching && !self.queued.is_empty(),
      agg_mutated: batching && raw >= PARTIAL_MARK,
      has_pending: batching && self.queued.len() > 1,
      pending_cost: if batching { self.queued.get(1).copied().unwrap_or_default() } else { 0 },
      expand_iter_rem: remaining,
      expanded,
      reason: self.stream.reason(),
    }
  }
}

struct Replay {
  raise: Raise,
  bench: Option<Bench>,
}

impl Replay {
  const fn new(raise: Raise) -> Self {
    Self { raise, bench: None }
  }
}

impl ReplayDriver for Replay {
  type State = Seen;
  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }
  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let (operator, overflow) = (pick(step, "operator"), pick(step, "overflow"));
      self.bench = Some(Bench::start(operator, overflow, pick(step, "strategy"), self.raise));
    } else {
      self.bench.as_mut().expect("Start").drive(step);
    }
    Ok(())
  }
  fn observe_state(&self) -> QuintResult<Seen> {
    Ok(self.bench.as_ref().expect("Start").seen())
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
fn rate_buffer_ops_runs_replay() {
  for raise in RAISES {
    replay_mbt(SPEC, RUNS, || Replay::new(raise));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rate_buffer_ops_rejects_mutants() {
  for raise in RAISES {
    assert_rejects_mutants(SPEC, MUTANTS, || Replay::new(raise));
  }
}
