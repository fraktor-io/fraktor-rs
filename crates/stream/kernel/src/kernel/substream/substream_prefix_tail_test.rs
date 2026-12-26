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

//! Step-by-step Quint trace replay and negative-control tests for [`PrefixAndTailStage`] and
//! [`FlatMapPrefixStage`] through the real [`GraphInterpreter`].
extern crate fraktor_actor;
use std::{
  boxed::Box,
  collections::BTreeMap,
  format, mem,
  string::String,
  sync::{Arc, Mutex},
  time::Duration,
  vec,
  vec::Vec,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{LogEvent, Warning},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
};
use serde::Deserialize;

use super::{
  prefix_and_tail::{FlatMapPrefixStage, PrefixAndTailStage},
  sink::SubSink,
  source::{SubSource, SubSourcePhase},
};
use crate::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, TimerKey},
  kernel::{
    attributes::{Attributes, CancellationStrategyAttribute, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
    error::{AbruptStageTerminationError, NeverMaterializedError, NoMoreElementsNeededError, StreamError},
    interpreter::{Connection, GraphInterpreter},
    operators::{basic_sources_sinks::SinkValue, FlowStage, SinkStage, SourceStage},
    shape::{InletId, OutletId},
    stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
    stage_actor::StreamSupervisor,
  },
};
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const PREFIX_N: usize = 2;
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  op_mode: u8,
  prefix_left: i64,
  prefix_complete: bool,
  mat_count: usize,
  tail_open: bool,
  tail_subscribed: bool,
  keep_going: bool,
  timer_active: bool,
  nested_input_open: bool,
  nested_output_open: bool,
  deferred_downstream_cancel: bool,
  mat_promise_state: u8,
  upstream_closed: bool,
  stage_completed: bool,
  stage_failed: bool,
}
#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: State,
}
type Traces = BTreeMap<String, Vec<Row>>;
struct Log<T> {
  pushed: Vec<T>,
  pulled: bool,
  completed: bool,
  failure: Option<StreamError>,
  cancelled: bool,
  cancel_cause: Option<StreamError>,
}
impl<T> Default for Log<T> {
  fn default() -> Self {
    Self { pushed: Vec::new(), pulled: false, completed: false, failure: None, cancelled: false, cancel_cause: None }
  }
}
type Shared<T> = Arc<Mutex<Log<T>>>;
struct Probe<T>(Shared<T>);
impl<T: Send + 'static> InHandler for Probe<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    self.0.lock().unwrap().pushed.push(element);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().failure = Some(err);
    Ok(())
  }
}
impl<T: Send + 'static> OutHandler for Probe<T> {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().pulled = true;
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let mut log = self.0.lock().unwrap();
    log.cancelled = true;
    log.cancel_cause.clone_from(&cause);
    drop(log);
    cx.cancel_stage(cause);
    Ok(())
  }
}
fn sink_probe<T: Send + 'static>(log: &Shared<T>, conn: usize, pull: bool) -> StageLogic {
  let mut probe = StageLogic::new(vec![conn], vec![]);
  probe.set_in_handler(0, Box::new(Probe(log.clone())));
  if pull {
    probe.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  }
  probe
}
struct Island {
  graph: GraphInterpreter,
  log: Shared<u8>,
  bound: bool,
}
impl Island {
  fn new(stages: Vec<StageLogic>, log: Shared<u8>) -> Self {
    let mut graph = GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    graph.init();
    graph.execute(100);
    let bound = log.lock().unwrap().failure.is_none();
    Self { graph, log, bound }
  }

  fn source(source: &SubSource<u8>) -> Self {
    let (attrs, env) = (Attributes::none(), MaterializationEnv::empty());
    let logic = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap().0;
    let log = Shared::default();
    Self::new(vec![logic, sink_probe(&log, 0, false)], log)
  }

  fn sink(sink: &SubSink<u8>) -> Self {
    let (attrs, env) = (Attributes::none(), MaterializationEnv::empty());
    let logic = sink.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap().0;
    let log = Shared::default();
    let mut probe = StageLogic::new(vec![], vec![0]);
    probe.set_out_handler(0, Box::new(Probe(log.clone())));
    Self::new(vec![probe, logic], log)
  }

  fn open(&self) -> bool {
    let log = self.log.lock().unwrap();
    self.bound && !log.completed && log.failure.is_none() && !log.cancelled
  }

  fn act(&mut self, stage: usize, act: impl FnOnce(&mut StageContext<'_>)) {
    self.graph.with_stage_context(stage, act).unwrap();
    self.graph.execute(100);
  }

  fn pump(&mut self) {
    self.graph.run_async_inputs(8, 100);
    self.graph.execute(100);
  }
}
#[derive(Default)]
struct Nested {
  prefixes: Vec<Vec<u8>>,
  islands: Vec<(Island, Island)>,
}
enum Kind {
  PrefixAndTail { registry: StageTimerRegistry, clock: Arc<ManualClock>, down: Shared<(Vec<u8>, SubSource<u8>)> },
  FlatMapPrefix { propagate: bool, nested: Arc<Mutex<Nested>>, value: SinkValue<()>, down: Shared<u8> },
}
struct Harness {
  graph: GraphInterpreter,
  kind: Kind,
  up: Shared<u8>,
  offered: u8,
  tail: Option<Island>,
  aborted: bool,
}
impl Harness {
  fn start(stage: StageLogic, down: StageLogic, kind: Kind, up: Shared<u8>) -> Self {
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Probe(up.clone())));
    let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
    let mut graph = GraphInterpreter::new(vec![upstream, stage, down], connections);
    graph.init();
    graph.execute(100);
    Self { graph, kind, up, offered: 0, tail: None, aborted: false }
  }

  fn prefix_and_tail(n: usize) -> Self {
    Self::prefix_and_tail_with(n, &Attributes::defaults())
  }

  fn prefix_and_tail_with(n: usize, attrs: &Attributes) -> Self {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let stage = PrefixAndTailStage::<u8>::new(n).build_stage_logic(1, 0, 1, &registry, attrs);
    let down = Shared::default();
    Self::start(
      stage.unwrap(),
      sink_probe(&down, 1, true),
      Kind::PrefixAndTail { registry, clock, down },
      Shared::default(),
    )
  }

  fn flat_map_prefix(n: usize, propagate: bool, outcome: Result<(), StreamError>) -> Self {
    Self::flat_map_prefix_with(n, propagate, outcome, Attributes::defaults())
  }

  fn flat_map_prefix_with(n: usize, propagate: bool, outcome: Result<(), StreamError>, attrs: Attributes) -> Self {
    let nested = Arc::new(Mutex::new(Nested::default()));
    let bind = nested.clone();
    let stage = FlatMapPrefixStage::new(n, move |prefix, source: SubSource<u8>, sink: SubSink<u8>| {
      let mut nested = bind.lock().unwrap();
      nested.prefixes.push(prefix);
      nested.islands.push((Island::source(&source), Island::sink(&sink)));
      outcome.clone()
    })
    .with_propagate_to_nested_materialization(propagate);
    let env = MaterializationEnv::empty();
    let (logic, value) = stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attrs, &env)).unwrap();
    let down = Shared::default();
    let kind = Kind::FlatMapPrefix { propagate, nested, value, down: down.clone() };
    Self::start(logic, sink_probe(&down, 1, true), kind, Shared::default())
  }

  fn act(&mut self, stage: usize, act: impl FnOnce(&mut StageContext<'_>)) {
    self.graph.with_stage_context(stage, act).unwrap();
    self.graph.execute(100);
  }

  fn offer(&mut self, demanded: bool) {
    assert_eq!(mem::take(&mut self.up.lock().unwrap().pulled), demanded, "upstream demand");
    if demanded {
      self.offered += 1;
      let element = self.offered;
      self.act(0, |cx| cx.push(OUT, element).unwrap());
    }
  }

  fn nested(&self) -> Option<Arc<Mutex<Nested>>> {
    match &self.kind {
      | Kind::FlatMapPrefix { nested, .. } => Some(nested.clone()),
      | Kind::PrefixAndTail { .. } => None,
    }
  }

  fn finish_nested_port(&mut self) {
    let close_output = self.observe().nested_output_open;
    let nested = self.nested().unwrap();
    let mut nested = nested.lock().unwrap();
    let (input, output) = nested.islands.first_mut().unwrap();
    if close_output {
      output.act(0, |cx| cx.complete(OUT));
    } else {
      input.act(1, |cx| cx.cancel(IN, None));
    }
  }

  fn drive(&mut self, action: &str) {
    match action {
      | "init" | "selectFlatMapPrefixPropagate" | "selectFlatMapPrefixNoPropagate" => {},
      | "pushPrefixElement" | "reentrantCallbackAfterMaterialize" | "bugDropDeferredCancelOnMaterialize" => {
        self.offer(true);
      },
      | "bugReentrantDoubleMaterialize" | "bugPrefixLeftUnderflow" => self.offer(false),
      | "tailSubscribeAndPull" => {
        let Kind::PrefixAndTail { down, .. } = &self.kind else { panic!("no tail") };
        let mut tail = Island::source(&down.lock().unwrap().pushed[0].1);
        tail.act(1, |cx| cx.pull(IN).unwrap());
        self.tail = Some(tail);
      },
      | "tailSubscriptionTimeoutCancel" | "bugTimeoutLeavesTailOpen" => {
        let Kind::PrefixAndTail { registry, clock, .. } = &self.kind else { panic!("no timer") };
        clock.advance(Duration::from_secs(5));
        registry.fire_due(&mut self.graph, 100);
      },
      | "earlyDownstreamCancel" => self.act(2, |cx| cx.cancel(IN, None)),
      | "nestedFlowFinishPort" => self.finish_nested_port(),
      | "onUpstreamFinish" => self.act(0, |cx| cx.complete(OUT)),
      | "onUpstreamFailure" => self.act(0, |cx| cx.fail(OUT, StreamError::from_message("upstream failed"))),
      | "abruptTerminatePostStop" | "bugStopLeavesMatPromisePending" => {
        self.aborted = true;
        self.graph.try_abort(StreamError::from_message("abrupt"));
      },
      | other => panic!("unknown action {other}"),
    }
    self.settle();
  }

  fn settle(&mut self) {
    for _ in 0..4 {
      self.graph.run_async_inputs(8, 100);
      self.graph.execute(100);
      self.tail.iter_mut().for_each(Island::pump);
      if let Some(nested) = self.nested() {
        nested.lock().unwrap().islands.iter_mut().for_each(|(input, output)| {
          input.pump();
          output.pump();
        });
      }
    }
  }

  fn observe(&self) -> State {
    let finalized = self.graph.stage(1).is_finalized();
    let mut state = State {
      op_mode: 0,
      prefix_left: 0,
      prefix_complete: false,
      mat_count: 0,
      tail_open: false,
      tail_subscribed: false,
      keep_going: self.graph.stage(1).shutdown_counter().keep_going,
      timer_active: false,
      nested_input_open: false,
      nested_output_open: false,
      deferred_downstream_cancel: false,
      mat_promise_state: 0,
      upstream_closed: self.graph.stage(0).is_finalized(),
      stage_completed: false,
      stage_failed: false,
    };
    let (prefix, failed) = match &self.kind {
      | Kind::PrefixAndTail { registry, down, .. } => {
        let down = down.lock().unwrap();
        state.mat_count = down.pushed.len();
        state.timer_active = registry.stage_timers(1).is_active(TimerKey::STAGE);
        if let Some((_, source)) = down.pushed.first() {
          let live = matches!(source.phase(), SubSourcePhase::Uninitialized | SubSourcePhase::Materialized);
          state.tail_open = live && self.tail.as_ref().is_none_or(Island::open);
          state.tail_subscribed = self.tail.as_ref().is_some_and(|tail| tail.bound);
        }
        (down.pushed.first().map(|(prefix, _)| prefix.len()), down.failure.is_some())
      },
      | Kind::FlatMapPrefix { propagate, nested, value, down } => {
        let nested = nested.lock().unwrap();
        let down = down.lock().unwrap();
        state.op_mode = if *propagate { 1 } else { 2 };
        state.mat_count = nested.prefixes.len();
        if let Some((input, output)) = nested.islands.first() {
          state.nested_input_open = input.open() && !self.up.lock().unwrap().cancelled;
          state.nested_output_open = output.open() && !down.completed && down.failure.is_none();
        }
        state.deferred_downstream_cancel =
          self.graph.port_state(1).in_closed && nested.prefixes.is_empty() && !finalized;
        state.mat_promise_state = match value.value() {
          | None => 0,
          | Some(Ok(())) => 1,
          | Some(Err(err)) if err.downcast_ref::<NeverMaterializedError>().is_some() => 2,
          | Some(Err(err)) if err.downcast_ref::<AbruptStageTerminationError>().is_some() => 3,
          | Some(Err(err)) => panic!("unexpected materialized failure {err}"),
        };
        (nested.prefixes.first().map(Vec::len), down.failure.is_some())
      },
    };
    let consumed = prefix.unwrap_or(usize::from(self.offered));
    state.prefix_left = i64::try_from(PREFIX_N).unwrap() - i64::try_from(consumed).unwrap();
    state.prefix_complete = prefix.is_some();
    state.stage_failed = finalized && (failed || self.aborted);
    state.stage_completed = finalized && !state.stage_failed;
    state
  }
}
fn replay(rows: &[Row]) -> Option<(usize, State)> {
  let mut harness = Harness::prefix_and_tail(PREFIX_N);
  for (index, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "selectFlatMapPrefixPropagate" => harness = Harness::flat_map_prefix(PREFIX_N, true, Ok(())),
      | "selectFlatMapPrefixNoPropagate" => harness = Harness::flat_map_prefix(PREFIX_N, false, Ok(())),
      | action => harness.drive(action),
    }
    let actual = harness.observe();
    if actual != row.state {
      return Some((index, actual));
    }
  }
  None
}
fn traces(json: &str) -> Traces {
  serde_json::from_str(json).unwrap()
}
#[test]
fn replays_substream_prefix_tail() {
  let traces = traces(include_str!("../../../tests/substream_prefix_tail_traces.json"));
  assert_eq!(traces.len(), 7);
  for (name, rows) in traces {
    assert_eq!(replay(&rows), None, "{name}");
  }
}
#[test]
fn rejects_substream_prefix_tail_defects() {
  let traces = traces(include_str!("../../../tests/substream_prefix_tail_defects_traces.json"));
  assert_eq!(traces.len(), 5);
  for (name, index) in [
    ("bugDropDeferredCancelOnMaterialize", 4),
    ("bugStopLeavesMatPromisePending", 2),
    ("bugReentrantDoubleMaterialize", 3),
    ("bugTimeoutLeavesTailOpen", 3),
    ("bugPrefixLeftUnderflow", 3),
  ] {
    let rows = &traces[&format!("{name}Test")];
    let (first, actual) = replay(rows).expect("mutant survived");
    assert_eq!((first, rows[first].action.as_str()), (index, name));
    let mut exp = rows[first].state.clone();
    match name {
      | "bugDropDeferredCancelOnMaterialize" => {
        (exp.nested_output_open, exp.deferred_downstream_cancel) = (false, false)
      },
      | "bugStopLeavesMatPromisePending" => exp.mat_promise_state = 3,
      | "bugReentrantDoubleMaterialize" => exp.mat_count = 1,
      | "bugTimeoutLeavesTailOpen" => exp.tail_open = false,
      | "bugPrefixLeftUnderflow" => exp.prefix_left = 0,
      | _ => panic!("unknown defect"),
    }
    assert_eq!(actual, exp, "{name}");
  }
}
#[test]
fn prefix_and_tail_hands_over_the_tail_and_empty_tails() {
  let mut running = Harness::prefix_and_tail(PREFIX_N);
  running.drive("pushPrefixElement");
  running.drive("pushPrefixElement");
  running.drive("tailSubscribeAndPull");
  running.drive("reentrantCallbackAfterMaterialize");
  let Kind::PrefixAndTail { down, .. } = &running.kind else { panic!("no tail") };
  assert_eq!(down.lock().unwrap().pushed[0].0, vec![1, 2]);
  assert_eq!(running.tail.as_ref().unwrap().log.lock().unwrap().pushed, vec![3]);
  let mut short = Harness::prefix_and_tail(PREFIX_N);
  short.drive("pushPrefixElement");
  short.drive("onUpstreamFinish");
  let Kind::PrefixAndTail { down, .. } = &short.kind else { panic!("no tail") };
  let down = down.lock().unwrap();
  assert!(down.completed && down.pushed[0].0 == vec![1]);
  assert!(Island::source(&down.pushed[0].1).log.lock().unwrap().completed);
  let empty = Harness::prefix_and_tail(0);
  let Kind::PrefixAndTail { down, .. } = &empty.kind else { panic!("no tail") };
  assert!(down.lock().unwrap().pushed[0].0.is_empty() && !empty.up.lock().unwrap().pulled);
}
#[test]
fn flat_map_prefix_carries_elements_through_nested_ports_and_fails_on_factory_error() {
  let mut harness = Harness::flat_map_prefix(PREFIX_N, false, Ok(()));
  harness.drive("pushPrefixElement");
  harness.drive("pushPrefixElement");
  let nested = harness.nested().unwrap();
  nested.lock().unwrap().islands[0].0.act(1, |cx| cx.pull(IN).unwrap());
  harness.settle();
  harness.drive("pushPrefixElement");
  nested.lock().unwrap().islands[0].1.act(0, |cx| cx.push(OUT, 9_u8).unwrap());
  harness.settle();
  let Kind::FlatMapPrefix { down, .. } = &harness.kind else { panic!("no nested flow") };
  assert_eq!(nested.lock().unwrap().prefixes, vec![vec![1, 2]]);
  assert_eq!(nested.lock().unwrap().islands[0].0.log.lock().unwrap().pushed, vec![3]);
  assert_eq!(down.lock().unwrap().pushed, vec![9]);
  let boom = StreamError::from_message("factory failed");
  let failed = Harness::flat_map_prefix(0, false, Err(boom.clone()));
  let Kind::FlatMapPrefix { value, down, .. } = &failed.kind else { panic!("no nested flow") };
  let err = value.value().unwrap().unwrap_err();
  let never = err.downcast_ref::<NeverMaterializedError>().unwrap();
  assert!(never.cause().is_some_and(|cause| cause.same_instance(&boom)));
  assert!(down.lock().unwrap().failure.as_ref().is_some_and(|err| err.same_instance(&boom)));
}
#[test]
fn early_downstream_cancel_follows_the_inherited_cancellation_strategy() {
  let fail_stage =
    Attributes::defaults().and_attribute(CancellationStrategyAttribute::new(CancellationStrategy::FailStage));
  let upstream_cause = |harness: &mut Harness| {
    harness.drive("earlyDownstreamCancel");
    let log = harness.up.lock().unwrap();
    assert!(log.cancelled && harness.graph.stage(1).is_finalized());
    log.cancel_cause.as_ref().map(|cause| cause.downcast_ref::<NoMoreElementsNeededError>().is_some())
  };
  assert_eq!(upstream_cause(&mut Harness::prefix_and_tail(PREFIX_N)), None);
  assert_eq!(upstream_cause(&mut Harness::prefix_and_tail_with(PREFIX_N, &fail_stage)), Some(true));
  assert_eq!(upstream_cause(&mut Harness::flat_map_prefix(PREFIX_N, false, Ok(()))), None);
  let mut failing = Harness::flat_map_prefix_with(PREFIX_N, false, Ok(()), fail_stage);
  assert_eq!(upstream_cause(&mut failing), Some(true));
}

struct WarningCollector(Arc<Mutex<Vec<String>>>);

impl Actor for WarningCollector {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(warning) = message.downcast_ref::<Warning>() {
      if let Some(text) = warning.message() {
        self.0.lock().expect("warnings").push(String::from(text));
      }
    }
    Ok(())
  }
}

fn supervised_prefix_and_tail(
  name: &str,
  n: usize,
  mode: SubscriptionTimeoutMode,
  timeout_ms: u64,
) -> (ActorSystem, Arc<Mutex<Vec<String>>>, Harness) {
  let mut system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
  let warnings: Arc<Mutex<Vec<String>>> = Arc::default();
  let sink = warnings.clone();
  let listener = system.actor_of(Props::new(move || WarningCollector(sink.clone())));
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Warning>()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  system.run_until_idle();

  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
  let attrs = Attributes::defaults().and_attribute(SubscriptionTimeoutAttribute::new(mode, timeout_ms));
  let stage = PrefixAndTailStage::<u8>::new(n).build_stage_logic(1, 0, 1, &registry, &attrs).expect("stage");
  let down = Shared::default();
  let up = Shared::default();
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Probe(up.clone())));
  let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
  let mut graph =
    GraphInterpreter::new(vec![upstream, stage, sink_probe(&down, 1, true)], connections).with_supervisor(supervisor);
  graph.init();
  graph.execute(100);
  let harness =
    Harness { graph, kind: Kind::PrefixAndTail { registry, clock, down }, up, offered: 0, tail: None, aborted: false };
  (system, warnings, harness)
}

#[test]
fn prefix_and_tail_warn_mode_logs_warning_and_leaves_tail_open() {
  let (mut system, warnings, mut harness) =
    supervised_prefix_and_tail("PrefixAndTailWarn", PREFIX_N, SubscriptionTimeoutMode::Warn, 300);

  harness.drive("pushPrefixElement");
  harness.drive("pushPrefixElement");
  harness.drive("tailSubscriptionTimeoutCancel");
  system.run_until_idle();

  let logged = warnings.lock().expect("warnings").clone();
  assert_eq!(
    logged,
    vec![String::from("Substream subscription timeout triggered after 300 milliseconds in prefixAndTail(2).")]
  );
  assert!(!harness.graph.stage(1).is_finalized(), "Warn mode must leave the stage open");

  // Tail remains open and can still be materialized and receive subsequent elements.
  harness.drive("tailSubscribeAndPull");
  harness.drive("reentrantCallbackAfterMaterialize");
  assert_eq!(harness.tail.as_ref().unwrap().log.lock().unwrap().pushed, vec![3]);
}

#[test]
fn prefix_and_tail_noop_and_cancel_modes_emit_no_warning_log() {
  let (mut system_noop, warnings_noop, mut noop) =
    supervised_prefix_and_tail("PrefixAndTailNoop", PREFIX_N, SubscriptionTimeoutMode::Noop, 300);
  noop.drive("pushPrefixElement");
  noop.drive("pushPrefixElement");
  noop.drive("tailSubscriptionTimeoutCancel");
  system_noop.run_until_idle();
  assert!(warnings_noop.lock().expect("warnings").is_empty());
  assert!(!noop.graph.stage(1).is_finalized());

  let (mut system_cancel, warnings_cancel, mut cancel) =
    supervised_prefix_and_tail("PrefixAndTailCancel", PREFIX_N, SubscriptionTimeoutMode::Cancel, 300);
  cancel.drive("pushPrefixElement");
  cancel.drive("pushPrefixElement");
  cancel.drive("tailSubscriptionTimeoutCancel");
  system_cancel.run_until_idle();
  assert!(warnings_cancel.lock().expect("warnings").is_empty());
  assert!(cancel.graph.stage(1).is_finalized());
}

#[test]
fn prefix_and_tail_warn_mode_emits_no_warning_when_tail_subscribes_before_timeout() {
  let (mut system, warnings, mut harness) =
    supervised_prefix_and_tail("PrefixAndTailWarnSubscribed", PREFIX_N, SubscriptionTimeoutMode::Warn, 300);

  harness.drive("pushPrefixElement");
  harness.drive("pushPrefixElement");
  harness.drive("tailSubscribeAndPull");
  harness.drive("tailSubscriptionTimeoutCancel");
  system.run_until_idle();

  assert!(warnings.lock().expect("warnings").is_empty());
}
