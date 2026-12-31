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

//! Replays `specs/interface/sub_flow_group_by_contract.qnt` on `Source::group_by`,
//! `Flow::group_by`, and `PortOps::group_by` (including `try_group_by`, `group_by_optional`,
//! `merge_substreams`, `merge_substreams_with_parallelism`, `concat_substreams`, and `to`)
//! through real running streams.

use std::{
  error::Error,
  fmt,
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, RunnableGraph, Sink, Source, SubFlow},
  error::StreamError,
  graph_ops::{GraphDsl, GraphFlow, GraphFragment, GraphStage},
  io::IllegalArgumentError,
  operators::{
    sink::{ForeachSink, SinkCompletion},
    FlowStage, MapStage, SinkStage, TypedFlowStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  substream::TooManySubstreamsOpenError,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, assert_rejects_run_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/sub_flow_group_by_contract.qnt";

const ELEM_KEY0: u32 = 10;
const ELEM_KEY1: u32 = 11;
/// Has key 0, and the operator inside the substream fails on it.
const ELEM_FAILING0: u32 = 20;
const ELEM_NULL_KEY: u32 = 90;
const ELEM_KEY_ERROR: u32 = 99;

const RUNS: &[(&str, usize)] = &[
  ("mergeTwoGroupsTest", 5),
  ("nullKeyFailsWithIllegalArgumentTest", 3),
  ("keyErrorStopsAndResumesTest", 5),
  ("maxSubstreamsZeroResumesTest", 3),
  ("exceedingMaxSubstreamsFailsTest", 3),
  ("closedSubstreamRecreationTest", 5),
  ("closedSubstreamDropsWithoutRecreationTest", 5),
  ("concatSubstreamsSequentialGroupsTest", 4),
  ("sinkEachMaterializesPerSubstreamTest", 4),
  ("sinkEachFailsEachSubstreamTest", 4),
  ("downstreamCancelCancelsUpstreamTest", 2),
  ("sinkEachHidesEnclosingSupervisionTest", 6),
  ("sinkEachKeepsNestedSupervisionTest", 5),
  ("mergeCarriesEnclosingSupervisionTest", 3),
  ("nestedSupervisionWinsInMergeTest", 3),
  ("refusedSinkKeepsRunnerWhenResumingTest", 3),
  ("refusedSinkFailsRunnerWhenStoppingTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugNullKeyIsDroppedWhenStopping",
    run: "nullKeyFailsWithIllegalArgumentTest",
    edits: &[("phase: FailedNullKey,\n        sub0: state.sub0,\n        sub1: state.sub1,\n        count0: state.count0,\n        count1: state.count1,\n        emitted: state.emitted,\n        dropped: state.dropped,\n        upstreamCancelled: true,", "phase: Open,\n        sub0: state.sub0,\n        sub1: state.sub1,\n        count0: state.count0,\n        count1: state.count1,\n        emitted: state.emitted,\n        dropped: state.dropped + 1,\n        upstreamCancelled: false,")],
    violates: ("nullKeyFailsWhenStopping", "sendNullKey"),
    diverges: "nullKeyFailsWithIllegalArgumentTest step 2 SendNullKey.phase: expected {\"tag\":\"Open\"}, got {\"tag\":\"FailedNullKey\"}",
  },
  Mutant {
    name: "BugExceedingBudgetAllowsExtraKey",
    run: "exceedingMaxSubstreamsFailsTest",
    edits: &[("    } else if (usedBudget(state) >= state.maxSubstreams) {\n      if (state.resuming) {\n        state' = {\n          maxSubstreams: state.maxSubstreams,\n          recreate: state.recreate,\n          subTake: state.subTake,\n          resuming: state.resuming,\n          mode: state.mode,\n          nested: state.nested,\n          failedSubstreams: state.failedSubstreams,\n          phase: Open,\n          sub0: state.sub0,\n          sub1: state.sub1,\n          count0: state.count0,\n          count1: state.count1,\n          emitted: state.emitted,\n          dropped: state.dropped + 1,\n          upstreamCancelled: false,\n        }\n      } else {\n        state' = {\n          maxSubstreams: state.maxSubstreams,\n          recreate: state.recreate,\n          subTake: state.subTake,\n          resuming: state.resuming,\n          mode: state.mode,\n          nested: state.nested,\n          failedSubstreams: state.failedSubstreams,\n          phase: FailedTooMany,\n          sub0: state.sub0,\n          sub1: state.sub1,\n          count0: state.count0,\n          count1: state.count1,\n          emitted: state.emitted,\n          dropped: state.dropped,\n          upstreamCancelled: true,\n        }\n      }\n    } else {\n      val nextSub1 =", "    } else if (false) {\n      state' = state\n    } else {\n      val nextSub1 =")],
    violates: ("budgetRespected", "sendKey1"),
    diverges: "exceedingMaxSubstreamsFailsTest step 2 SendKey1.count1: expected 1, got 0",
  },
  Mutant {
    name: "BugZeroMaxEmitsElement",
    run: "maxSubstreamsZeroResumesTest",
    edits: &[("          count0: state.count0,\n          count1: state.count1,\n          emitted: state.emitted,\n          dropped: state.dropped + 1,\n          upstreamCancelled: false,\n        }\n      } else {\n        state' = {\n          maxSubstreams: state.maxSubstreams,\n          recreate: state.recreate,\n          subTake: state.subTake,\n          resuming: state.resuming,\n          mode: state.mode,\n          nested: state.nested,\n          failedSubstreams: state.failedSubstreams,\n          phase: FailedTooMany,\n          sub0: state.sub0,\n          sub1: state.sub1,\n          count0: state.count0,\n          count1: state.count1,\n          emitted: state.emitted,\n          dropped: state.dropped,\n          upstreamCancelled: true,\n        }\n      }\n    } else {\n      val nextSub0 =", "          count0: state.count0 + 1,\n          count1: state.count1,\n          emitted: state.emitted + 1,\n          dropped: state.dropped,\n          upstreamCancelled: false,\n        }\n      } else {\n        state' = {\n          maxSubstreams: state.maxSubstreams,\n          recreate: state.recreate,\n          subTake: state.subTake,\n          resuming: state.resuming,\n          mode: state.mode,\n          nested: state.nested,\n          failedSubstreams: state.failedSubstreams,\n          phase: FailedTooMany,\n          sub0: state.sub0,\n          sub1: state.sub1,\n          count0: state.count0,\n          count1: state.count1,\n          emitted: state.emitted,\n          dropped: state.dropped,\n          upstreamCancelled: true,\n        }\n      }\n    } else {\n      val nextSub0 =")],
    violates: ("zeroMaxNeverEmits", "sendKey0"),
    diverges: "maxSubstreamsZeroResumesTest step 1 SendKey0.count0: expected 1, got 0",
  },
  Mutant {
    name: "BugClosedKeyRecreatesWhenDisallowed",
    run: "closedSubstreamDropsWithoutRecreationTest",
    edits: &[("else if (state.sub0 == Closed and not(state.recreate)) {", "else if (false) {")],
    violates: ("closedSubstreamCappedWithoutRecreation", "sendKey0"),
    diverges: "closedSubstreamDropsWithoutRecreationTest step 2 SendKey0.count0: expected 2, got 1",
  },
  Mutant {
    name: "BugDownstreamCancelKeepsUpstream",
    run: "downstreamCancelCancelsUpstreamTest",
    edits: &[("phase: Cancelled,\n      sub0: state.sub0,\n      sub1: state.sub1,\n      count0: state.count0,\n      count1: state.count1,\n      emitted: state.emitted,\n      dropped: state.dropped,\n      upstreamCancelled: true,", "phase: Cancelled,\n      sub0: state.sub0,\n      sub1: state.sub1,\n      count0: state.count0,\n      count1: state.count1,\n      emitted: state.emitted,\n      dropped: state.dropped,\n      upstreamCancelled: false,")],
    violates: ("failureCancelsUpstream", "downstreamCancel"),
    diverges: "downstreamCancelCancelsUpstreamTest step 1 DownstreamCancel.upstreamCancelled: expected false, got true",
  },
  Mutant {
    name: "BugSinkEachCarriesEnclosingSupervision",
    run: "sinkEachHidesEnclosingSupervisionTest",
    edits: &[("| Unset => s.mode != SinkEach and s.resuming", "| Unset => s.resuming")],
    violates: ("sinkEachHidesEnclosingSupervision", "sendFailing0"),
    diverges: "sinkEachHidesEnclosingSupervisionTest step 3 SendFailing0.failedSubstreams: expected 0, got 1",
  },
  Mutant {
    name: "BugMergeHidesEnclosingSupervision",
    run: "mergeCarriesEnclosingSupervisionTest",
    edits: &[("| Unset => s.mode != SinkEach and s.resuming", "| Unset => false")],
    violates: ("mergeCarriesEnclosingSupervision", "sendFailing0"),
    diverges: "mergeCarriesEnclosingSupervisionTest step 2 SendFailing0.phase: expected {\"tag\":\"FailedInSubstream\"}, got {\"tag\":\"Open\"}",
  },
  Mutant {
    name: "BugEnclosingSupervisionWins",
    run: "nestedSupervisionWinsInMergeTest",
    edits: &[("| Stops => false", "| Stops => s.resuming")],
    violates: ("nestedSupervisionWins", "sendFailing0"),
    diverges: "nestedSupervisionWinsInMergeTest step 2 SendFailing0.phase: expected {\"tag\":\"Open\"}, got {\"tag\":\"FailedInSubstream\"}",
  },
  Mutant {
    name: "BugRunnerFollowsNestedSupervision",
    run: "refusedSinkFailsRunnerWhenStoppingTest",
    edits: &[("if (state.resuming) {\n      state' = { ...state, sub0: Refused }", "if (substreamResumes(state)) {\n      state' = { ...state, sub0: Refused }")],
    violates: ("runnerFollowsEnclosingSupervision", "sendRefused0"),
    diverges: "refusedSinkFailsRunnerWhenStoppingTest step 2 SendRefused0.phase: expected {\"tag\":\"Open\"}, got {\"tag\":\"RunnerFailed\"}",
  },
];

/// The runs that end the substreams of `to(sink)`, when the sink of the second substream never hears
/// of the end.
const MISSED_SINK_END: &[(&str, &str)] = &[
  (
    "sinkEachMaterializesPerSubstreamTest",
    r#"step 3 UpstreamComplete.phase: expected {"tag":"Completed"}, got {"tag":"Open"}"#,
  ),
  (
    "sinkEachFailsEachSubstreamTest",
    r#"step 3 UpstreamFail.phase: expected {"tag":"FailedUpstream"}, got {"tag":"Open"}"#,
  ),
];

/// The runs of `to(sink)`, when both keys end up in one substream, and so in one sink. The elements
/// and the end that this sink sees are those of the model.
const SHARED_SINK: &[(&str, &str)] = &[
  ("sinkEachMaterializesPerSubstreamTest", "step 2 SendKey1.sinks: expected 2, got 1"),
  ("sinkEachFailsEachSubstreamTest", "step 2 SendKey1.sinks: expected 2, got 1"),
];

/// The run of `to(sink)` under a resuming graph, when the substreams see the strategy of that graph.
const CARRIED_SUPERVISION: &[(&str, &str)] =
  &[("sinkEachHidesEnclosingSupervisionTest", "step 3 SendFailing0.failedSubstreams: expected 1, got 0")];

/// The run of `to(sink)` that refuses a sink under a resuming graph, when the runner stops at it.
const STOPPED_RUNNER: &[(&str, &str)] = &[(
  "refusedSinkKeepsRunnerWhenResumingTest",
  r#"step 1 SendRefused0.phase: expected {"tag":"Open"}, got {"tag":"RunnerFailed"}"#,
)];

/// What a negative control breaks in the substreams of `to(sink)`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SinkFault {
  /// The sink of the second substream never hears that its substream has ended.
  MissedEnd,
  /// Both keys share one substream, and so one materialization of the sink.
  SharedSink,
  /// The substreams see the supervision strategy of the enclosing graph.
  CarriedSupervision,
  /// The runner of the substreams stops at a sink that cannot be materialized, whatever the strategy is.
  StoppedRunner,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Mode {
  MergeAll,
  ConcatOne,
  SinkEach,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Open,
  Completed,
  FailedNullKey,
  FailedKeyError,
  FailedTooMany,
  FailedUpstream,
  FailedInSubstream,
  RunnerFailed,
  Cancelled,
}

/// The supervision strategy that the attributes of the sub-flow itself name.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Nested {
  Unset,
  Stops,
  Resumes,
}

impl Nested {
  fn attributes(self) -> Attributes {
    match self {
      | Self::Unset => Attributes::none(),
      | Self::Stops => Attributes::supervision_strategy(SupervisionDecider::stopping()),
      | Self::Resumes => Attributes::supervision_strategy(SupervisionDecider::resuming()),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum SubState {
  NotOpened,
  Active,
  Closed,
  Refused,
}

/// The fields of the model's state that the replay reads.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  mode: Mode,
  failed_substreams: usize,
  phase: Phase,
  sub0: SubState,
  sub1: SubState,
  count0: usize,
  count1: usize,
  emitted: usize,
  upstream_cancelled: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(from = "ModelState", rename_all = "camelCase")]
struct Seen {
  phase: Phase,
  count0: usize,
  count1: usize,
  emitted: usize,
  upstream_cancelled: bool,
  /// The sinks of `SubFlow::to` whose substream has failed on its own.
  failed_substreams: usize,
  /// The sinks that `SubFlow::to` has materialized: one for each substream that has been opened.
  sinks: usize,
  /// The substreams of `SubFlow::to` whose sink could not be materialized.
  refused: usize,
}

impl From<ModelState> for Seen {
  fn from(model: ModelState) -> Self {
    let subs = [model.sub0, model.sub1];
    let refused = subs.iter().filter(|sub| **sub == SubState::Refused).count();
    let opened = subs.iter().filter(|sub| **sub != SubState::NotOpened).count() - refused;
    Self {
      phase: model.phase,
      count0: model.count0,
      count1: model.count1,
      emitted: model.emitted,
      upstream_cancelled: model.upstream_cancelled,
      failed_substreams: model.failed_substreams,
      sinks: if model.mode == Mode::SinkEach { opened } else { 0 },
      refused,
    }
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct KeyFail;

impl fmt::Display for KeyFail {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("key function failed")
  }
}

impl Error for KeyFail {}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SubstreamFail;

impl fmt::Display for SubstreamFail {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the operator inside the substream failed")
  }
}

impl Error for SubstreamFail {}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SinkRefused;

impl fmt::Display for SinkRefused {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the sink of the substream cannot be materialized")
  }
}

impl Error for SinkRefused {}

#[derive(Debug, Clone, PartialEq, Eq)]
struct UpstreamBoom;

impl fmt::Display for UpstreamBoom {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("upstream failed")
  }
}

impl Error for UpstreamBoom {}

/// The phase of the model that a stream failing with `error` is in.
fn failed_phase(error: &StreamError) -> Phase {
  if error.downcast_ref::<IllegalArgumentError>().is_some() {
    Phase::FailedNullKey
  } else if error.downcast_ref::<KeyFail>().is_some() {
    Phase::FailedKeyError
  } else if error.downcast_ref::<TooManySubstreamsOpenError>().is_some() {
    Phase::FailedTooMany
  } else if error.downcast_ref::<UpstreamBoom>().is_some() {
    Phase::FailedUpstream
  } else if error.downcast_ref::<SubstreamFail>().is_some() {
    Phase::FailedInSubstream
  } else {
    panic!("no phase of the model fails with {error:?}")
  }
}

#[derive(Clone, Copy)]
enum Front {
  Source,
  Flow,
  PortOps,
}

struct CountingSink {
  count0: Arc<AtomicUsize>,
  count1: Arc<AtomicUsize>,
  emitted: Arc<AtomicUsize>,
  end: Arc<Mutex<Option<Phase>>>,
}

impl CountingSink {
  fn new() -> Self {
    Self {
      count0: Arc::new(AtomicUsize::new(0)),
      count1: Arc::new(AtomicUsize::new(0)),
      emitted: Arc::new(AtomicUsize::new(0)),
      end: Arc::new(Mutex::new(None)),
    }
  }
}

struct CountingHandler {
  count0: Arc<AtomicUsize>,
  count1: Arc<AtomicUsize>,
  emitted: Arc<AtomicUsize>,
  end: Arc<Mutex<Option<Phase>>>,
}

impl InHandler for CountingHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<u32>(InletId::new(0))?;
    match elem {
      | ELEM_KEY0 => {
        self.count0.fetch_add(1, Ordering::SeqCst);
      },
      | ELEM_KEY1 => {
        self.count1.fetch_add(1, Ordering::SeqCst);
      },
      | other => panic!("unexpected element {other}"),
    }
    self.emitted.fetch_add(1, Ordering::SeqCst);
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    *self.end.lock().expect("end") = Some(Phase::Completed);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    *self.end.lock().expect("end") = Some(failed_phase(&error));
    Ok(())
  }
}

type SinkCompletions = Arc<Mutex<Vec<SinkCompletion>>>;

/// `Sink.foreach`, which records the completion of each of its materializations: `SubFlow::to` runs
/// the sink once per substream and drops what it materializes. It cannot be materialized while the
/// refusals say so.
struct ForeachGraph {
  sink: ForeachSink<u32>,
  completions: SinkCompletions,
  refusals: Arc<Refusals>,
}

#[derive(Default)]
struct Refusals {
  on: AtomicBool,
  count: AtomicUsize,
}

impl GraphStage for ForeachGraph {
  type Mat = NotUsed;
  type Shape = Inlet<u32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Inlet<u32> {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    _out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    if self.refusals.on.load(Ordering::SeqCst) {
      self.refusals.count.fetch_add(1, Ordering::SeqCst);
      return Err(StreamError::from_error(SinkRefused));
    }
    let (logic, completion) = self.sink.create_logic_and_materialized_value(in_connections[0], cx)?;
    self.completions.lock().expect("sink completions").push(completion);
    Ok((logic, NotUsed))
  }
}

/// Passes on the elements of a substream, and keeps the end of the `ELEM_KEY1` substream from its
/// sink.
struct MissesEndOfKey1;

impl TypedFlowStage for MissesEndOfKey1 {
  type In = u32;
  type Out = u32;
}

impl FlowStage for MissesEndOfKey1 {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_in_handler(0, Box::new(MissesEnd { misses: false }));
    logic.set_out_handler(0, Box::new(PullsThrough));
    Ok((logic, NotUsed))
  }
}

struct MissesEnd {
  misses: bool,
}

impl InHandler for MissesEnd {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<u32>(InletId::new(0))?;
    self.misses = elem == ELEM_KEY1;
    cx.push(OutletId::new(0), elem).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.misses {
      cx.complete_stage();
    }
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    if !self.misses {
      cx.fail_stage(error);
    }
    Ok(())
  }
}

struct PullsThrough;

impl OutHandler for PullsThrough {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

struct GroupedDriver {
  system: RestingSystem,
  threads: bool,
  front: Front,
  upstream: PortUser,
  counting: CountingSink,
  cancel_cb: Arc<Mutex<Option<AsyncCallback<()>>>>,
  mode: Mode,
  nested: Nested,
  /// The completions of the sinks that `SubFlow::to` has materialized, one per substream.
  sink_completions: SinkCompletions,
  refusals: Arc<Refusals>,
  sink_fault: Option<SinkFault>,
}

impl GroupedDriver {
  fn new(front: Front, threads: bool) -> Self {
    let system = if threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
    Self {
      system,
      threads,
      front,
      upstream: PortUser::default(),
      counting: CountingSink::new(),
      cancel_cb: Arc::new(Mutex::new(None)),
      mode: Mode::MergeAll,
      nested: Nested::Unset,
      sink_completions: SinkCompletions::default(),
      refusals: Arc::default(),
      sink_fault: None,
    }
  }

  fn with_sink_fault(fault: SinkFault, front: Front, threads: bool) -> Self {
    let mut driver = Self::new(front, threads);
    driver.sink_fault = Some(fault);
    driver
  }

  fn apply_subflow_ops<P>(&self, mut sub: SubFlow<P, u32, u32>, sub_take: usize) -> SubFlow<P, u32, u32> {
    sub = sub.named("groupSubFlow").add_attributes(Attributes::none()).with_attributes(Attributes::none());
    sub = sub
      .map(|x| x)
      .via_stage(MapStage::try_new(|elem| if elem == ELEM_FAILING0 { Err(SubstreamFail) } else { Ok(elem) }))
      .add_attributes(self.nested.attributes());
    if !matches!(self.front, Front::Source) {
      // An island of its own for each substream changes nothing that the model shows.
      sub = sub.async_boundary();
    }
    if self.sink_fault == Some(SinkFault::CarriedSupervision) {
      sub = sub.add_attributes(Nested::Resumes.attributes());
    }
    if sub_take > 0 {
      sub = sub.take(i64::try_from(sub_take).expect("take count"));
    }
    if self.sink_fault == Some(SinkFault::MissedEnd) {
      sub = sub.via_stage(MissesEndOfKey1);
    }
    sub
  }

  fn make_counting_sink(&self) -> Sink<u32, NotUsed> {
    let count0 = self.counting.count0.clone();
    let count1 = self.counting.count1.clone();
    let emitted = self.counting.emitted.clone();
    let end = self.counting.end.clone();
    let cancel_slot = self.cancel_cb.clone();
    Sink::from_graph(GraphFragment::from_stage(CancelableCountingStage { count0, count1, emitted, end, cancel_slot }))
  }

  fn make_foreach_sink(&self) -> Sink<u32, NotUsed> {
    let count0 = self.counting.count0.clone();
    let count1 = self.counting.count1.clone();
    let emitted = self.counting.emitted.clone();
    let sink = ForeachSink::new(move |elem: u32| match elem {
      | ELEM_KEY0 => {
        count0.fetch_add(1, Ordering::SeqCst);
        emitted.fetch_add(1, Ordering::SeqCst);
      },
      | ELEM_KEY1 => {
        count1.fetch_add(1, Ordering::SeqCst);
        emitted.fetch_add(1, Ordering::SeqCst);
      },
      | other => panic!("unexpected element {other}"),
    });
    let (completions, refusals) = (self.sink_completions.clone(), self.refusals.clone());
    Sink::from_graph(GraphFragment::from_stage(ForeachGraph { sink, completions, refusals }))
  }

  fn begin(&mut self, max_substreams: usize, recreate: bool, sub_take: usize, resuming: bool, mode: Mode) {
    // The phase comes from the sinks of `to(sink)`, and `take` would end them before the stream ends.
    assert!(mode != Mode::SinkEach || sub_take == 0, "the driver does not know `take` before `to(sink)`");
    self.mode = mode;
    let source = Source::from_graph(GraphFragment::from_stage(
      self.upstream.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)),
    ));
    let attrs = if resuming && self.sink_fault != Some(SinkFault::StoppedRunner) {
      Attributes::supervision_strategy(SupervisionDecider::resuming())
    } else {
      Attributes::supervision_strategy(SupervisionDecider::stopping())
    };
    let use_optional = max_substreams == 2 && !recreate && sub_take == 0 && !resuming && mode == Mode::MergeAll;
    let use_try = resuming && max_substreams > 0;
    let keys = if self.sink_fault == Some(SinkFault::SharedSink) { 1 } else { 2 };
    let sink = self.make_counting_sink();
    let foreach_sink = self.make_foreach_sink();

    let runnable: RunnableGraph<NotUsed> = match self.front {
      | Front::Source => {
        let sub = if use_optional {
          source.group_by_optional(max_substreams, |e| (*e != ELEM_NULL_KEY).then_some(*e % 2), recreate)
        } else if use_try {
          source.try_group_by(
            max_substreams,
            |e| if *e == ELEM_KEY_ERROR { Err(KeyFail) } else { Ok(*e % 2) },
            recreate,
          )
        } else {
          source.group_by(max_substreams, move |e| *e % keys, recreate)
        };
        let sub = self.apply_subflow_ops(sub, sub_take);
        match mode {
          | Mode::MergeAll => sub.merge_substreams().with_attributes(attrs).to(sink),
          | Mode::ConcatOne => sub.concat_substreams().with_attributes(attrs).to(sink),
          | Mode::SinkEach => sub.to(foreach_sink).with_attributes(attrs),
        }
      },
      | Front::Flow => {
        let flow = Flow::<u32, u32, NotUsed>::from_graph(GraphFlow::identity());
        let sub = if use_optional {
          flow.group_by_optional(max_substreams, |e| (*e != ELEM_NULL_KEY).then_some(*e % 2), recreate)
        } else if use_try {
          flow.try_group_by(max_substreams, |e| if *e == ELEM_KEY_ERROR { Err(KeyFail) } else { Ok(*e % 2) }, recreate)
        } else {
          flow.group_by(max_substreams, move |e| *e % keys, recreate)
        };
        let sub = self.apply_subflow_ops(sub, sub_take);
        match mode {
          | Mode::MergeAll => {
            let merged =
              sub.merge_substreams_with_parallelism(NonZeroUsize::new(4).expect("positive")).with_attributes(attrs);
            source.via(merged).to(sink)
          },
          | Mode::ConcatOne => source.via(sub.concat_substreams().with_attributes(attrs)).to(sink),
          | Mode::SinkEach => source.to(sub.to(foreach_sink).with_attributes(attrs)),
        }
      },
      | Front::PortOps => {
        let mut builder = GraphDsl::new();
        let (src_out, src_mat) = source.graph().add_to(&mut builder).expect("add source");
        let sink_in = if mode == Mode::SinkEach {
          None
        } else {
          let (inlet, sink_mat) = sink.graph().add_to(&mut builder).expect("add sink");
          builder.discard(sink_mat).expect("discard sink mat");
          Some(inlet)
        };
        let port = builder.from(src_out);
        let sub = if use_optional {
          port.group_by_optional(max_substreams, |e| (*e != ELEM_NULL_KEY).then_some(*e % 2), recreate)
        } else if use_try {
          port.try_group_by(max_substreams, |e| if *e == ELEM_KEY_ERROR { Err(KeyFail) } else { Ok(*e % 2) }, recreate)
        } else {
          port.group_by(max_substreams, move |e| *e % keys, recreate)
        }
        .expect("wire group_by");
        let sub = self.apply_subflow_ops(sub, sub_take);
        match mode {
          | Mode::MergeAll => {
            let out = sub.merge_substreams().expect("merge substreams");
            out.to(sink_in.expect("sink inlet")).expect("wire sink");
          },
          | Mode::ConcatOne => {
            let out = sub.concat_substreams().expect("concat substreams");
            out.to(sink_in.expect("sink inlet")).expect("wire sink");
          },
          | Mode::SinkEach => {
            sub.to(foreach_sink).expect("wire sink each");
          },
        }
        let closed = builder.build(src_mat).expect("build closed graph");
        RunnableGraph::from_graph(closed).with_attributes(attrs)
      },
    };
    runnable.run(&self.system.materializer).expect("a running graph");
  }

  /// How each sink of a substream has ended, or `None` while it runs.
  fn sink_ends(&self) -> Vec<Option<Phase>> {
    let completions = self.sink_completions.lock().expect("sink completions");
    completions
      .iter()
      .map(|completion| {
        completion.value().map(|end| end.map_or_else(|error| failed_phase(&error), |()| Phase::Completed))
      })
      .collect()
  }

  /// What the sinks of the substreams have been told: `Open` until every one of them has ended. A
  /// substream that failed on its own says nothing about the stream. A runner that has stopped at a
  /// refused sink shows itself by the demand: it alone asks for the element after that sink.
  fn sink_each_phase(&self) -> Phase {
    if self.refusals.count.load(Ordering::SeqCst) > 0 && !self.upstream.sight().asked {
      return Phase::RunnerFailed;
    }
    let ends: Option<Vec<Phase>> =
      self.sink_ends().into_iter().filter(|end| *end != Some(Phase::FailedInSubstream)).collect();
    match ends.as_deref() {
      | None | Some([]) => Phase::Open,
      | Some([first, others @ ..]) => {
        assert!(others.iter().all(|end| end == first), "the substream sinks ended differently: {ends:?}");
        *first
      },
    }
  }

  fn seen(&self) -> Seen {
    let upstream_cancelled = self.upstream.sight().output_end == Some("cancelled");
    let phase = if self.mode == Mode::SinkEach {
      self.sink_each_phase()
    } else {
      self.counting.end.lock().expect("end").unwrap_or(Phase::Open)
    };
    Seen {
      phase,
      count0: self.counting.count0.load(Ordering::SeqCst),
      count1: self.counting.count1.load(Ordering::SeqCst),
      emitted: self.counting.emitted.load(Ordering::SeqCst),
      upstream_cancelled,
      failed_substreams: self.sink_ends().iter().filter(|end| **end == Some(Phase::FailedInSubstream)).count(),
      sinks: self.sink_completions.lock().expect("sink completions").len(),
      refused: self.refusals.count.load(Ordering::SeqCst),
    }
  }
}

struct CancelableCountingStage {
  count0: Arc<AtomicUsize>,
  count1: Arc<AtomicUsize>,
  emitted: Arc<AtomicUsize>,
  end: Arc<Mutex<Option<Phase>>>,
  cancel_slot: Arc<Mutex<Option<AsyncCallback<()>>>>,
}

impl GraphStage for CancelableCountingStage {
  type Mat = NotUsed;
  type Shape = Inlet<u32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Inlet<u32> {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    _out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(in_connections, Vec::new());
    logic.set_in_handler(
      0,
      Box::new(CountingHandler {
        count0: self.count0.clone(),
        count1: self.count1.clone(),
        emitted: self.emitted.clone(),
        end: self.end.clone(),
      }),
    );
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    let end = self.end.clone();
    let cancel = logic.async_callback(move |cx, ()| {
      *end.lock().expect("end") = Some(Phase::Cancelled);
      cx.cancel(InletId::new(0), None);
      Ok(())
    });
    *self.cancel_slot.lock().expect("cancel slot") = Some(cancel);
    Ok((logic, NotUsed))
  }
}

impl ReplayDriver for GroupedDriver {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => {
        self.nested = pick(step, "nested");
        self.begin(
          pick(step, "maxSubstreams"),
          pick(step, "recreate"),
          pick(step, "subTake"),
          pick(step, "resuming"),
          pick(step, "mode"),
        );
      },
      | "SendKey0" => self.upstream.act(Act::Give(ELEM_KEY0)),
      | "SendKey1" => self.upstream.act(Act::Give(ELEM_KEY1)),
      | "SendFailing0" => self.upstream.act(Act::Give(ELEM_FAILING0)),
      | "SendRefused0" => {
        self.refusals.on.store(true, Ordering::SeqCst);
        self.upstream.act(Act::Give(ELEM_KEY0));
        self.system.rest();
        self.refusals.on.store(false, Ordering::SeqCst);
      },
      | "SendNullKey" => self.upstream.act(Act::Give(ELEM_NULL_KEY)),
      | "SendKeyError" => self.upstream.act(Act::Give(ELEM_KEY_ERROR)),
      | "UpstreamComplete" => self.upstream.act(Act::Complete),
      | "UpstreamFail" => self.upstream.act(Act::Fail(StreamError::from_error(UpstreamBoom))),
      | "DownstreamCancel" => {
        let cb = self.cancel_cb.lock().expect("cancel cb").clone().expect("sink materialized");
        cb.invoke(());
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen())
  }
}

impl Driver for GroupedDriver {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<GroupedDriver> for Seen {
  fn from_driver(driver: &GroupedDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for GroupedDriver {
  fn drop(&mut self) {
    assert_eq!(self.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sub_flow_group_by_source_replays_the_runs() {
  replay_mbt(SPEC, RUNS, || GroupedDriver::new(Front::Source, false));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sub_flow_group_by_flow_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, || GroupedDriver::new(Front::Flow, true));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sub_flow_group_by_port_ops_replays_the_runs() {
  replay_mbt(SPEC, RUNS, || GroupedDriver::new(Front::PortOps, false));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sub_flow_group_by_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, || GroupedDriver::new(Front::Source, false));
  for (fault, runs) in [
    (SinkFault::MissedEnd, MISSED_SINK_END),
    (SinkFault::SharedSink, SHARED_SINK),
    (SinkFault::CarriedSupervision, CARRIED_SUPERVISION),
    (SinkFault::StoppedRunner, STOPPED_RUNNER),
  ] {
    for (front, threads) in [(Front::Source, false), (Front::Flow, true), (Front::PortOps, false)] {
      assert_rejects_run_mutants(SPEC, runs, || GroupedDriver::with_sink_fault(fault, front, threads));
    }
  }
}
