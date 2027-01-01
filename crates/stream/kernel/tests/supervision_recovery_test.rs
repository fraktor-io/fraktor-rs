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

//! Hand-written scenarios and per-operator replays of
//! `crates/stream/kernel/specs/interface/supervision_recovery_contract.qnt`.
//! They drive
//! `MapStage`, `DoOnFirstStage`, `RecoverStage`, `RecoverWithStage`, `MapErrorStage`,
//! `OnErrorCompleteStage`, `Flow::wire_tap_foreach`, `SupervisionDecider`, and `RecoverWithBudget` (#1889).
//!
//! | Quint | Rust |
//! |---|---|
//! | `processOkElem` | `MapStage` pushes the mapped element |
//! | `failWithResume` / `failWithRestart` / `failWithStop` | decider of `MapStage` / `DoOnFirstStage` (the second element probes the first-element gate) |
//! | `onErrorContinueMatch` | `SupervisionDecider::on_error_continue` consumer call |
//! | `recoverMatch` | `RecoverStage` emits the replacement and completes |
//! | `recoverWithSwitch` / `recoverWithExhausted` | `RecoverWithStage` over `RecoverWithBudget` |
//! | `onErrorCompleteMatch` / `mapErrorTransform` / `wireTapFailIsolated` | `OnErrorCompleteStage` / `MapErrorStage` / `Flow::wire_tap_foreach` |

extern crate fraktor_actor;

use std::collections::BTreeMap;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_domain::supervision::{RecoverBudgetError, RecoverWithBudget};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::Flow,
  error::StreamError,
  graph_ops::{GraphDsl, GraphFlow, GraphStage},
  interpreter::{Connection, GraphInterpreter},
  operators::{
    recover::{RecoverSource, RecoverStage, RecoverWithStage},
    DoOnFirstStage, FlowStage, MapErrorStage, MapStage, OnErrorCompleteStage,
  },
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use serde::Deserialize;

const LIMIT: usize = 10_000;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Signal {
  Next(i32),
  Complete,
  Error(String),
}

type Log<T> = Arc<Mutex<Vec<T>>>;

struct ManualUpstream {
  cancels: Log<Option<String>>,
}

impl OutHandler for ManualUpstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.cancels.lock().unwrap().push(cause.map(|e| e.to_string()));
    Ok(())
  }
}

struct Collector {
  signals: Log<Signal>,
}

impl InHandler for Collector {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<i32>(InletId::new(0))?;
    self.signals.lock().unwrap().push(Signal::Next(element));
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.signals.lock().unwrap().push(Signal::Complete);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.signals.lock().unwrap().push(Signal::Error(error.to_string()));
    Ok(())
  }
}

struct UpstreamStage {
  cancels: Log<Option<String>>,
}

impl UpstreamStage {
  fn logic(&self, outlet: usize) -> StageLogic {
    let mut upstream = StageLogic::new(vec![], vec![outlet]);
    upstream.set_out_handler(0, Box::new(ManualUpstream { cancels: self.cancels.clone() }));
    upstream
  }
}

impl GraphStage for UpstreamStage {
  type Mat = NotUsed;
  type Shape = Outlet<i32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Outlet<i32> {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _inlets: Vec<usize>,
    outlets: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    Ok((self.logic(outlets[0]), NotUsed))
  }
}

struct CollectorStage {
  signals: Log<Signal>,
  strategy: CancellationStrategy,
}

impl CollectorStage {
  fn logic(&self, inlet: usize) -> StageLogic {
    let mut sink = StageLogic::new(vec![inlet], vec![]);
    sink.set_attributes(&Attributes::cancellation_strategy(self.strategy));
    sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    sink.set_in_handler(0, Box::new(Collector { signals: self.signals.clone() }));
    sink
  }
}

impl GraphStage for CollectorStage {
  type Mat = NotUsed;
  type Shape = Inlet<i32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Inlet<i32> {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    _outlets: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    Ok((self.logic(inlets[0]), NotUsed))
  }
}

/// `manual upstream -> operators -> unbounded collector` on one real `GraphInterpreter`.
struct Pipeline {
  interpreter: GraphInterpreter,
  signals: Log<Signal>,
  cancels: Log<Option<String>>,
}

impl Pipeline {
  fn new(operators: Vec<Box<dyn FlowStage<Mat = NotUsed>>>, collector_strategy: CancellationStrategy) -> Self {
    let signals: Log<Signal> = Arc::new(Mutex::new(Vec::new()));
    let cancels: Log<Option<String>> = Arc::new(Mutex::new(Vec::new()));
    let mut stages = Vec::new();
    let mut connections = Vec::new();
    stages.push(UpstreamStage { cancels: cancels.clone() }.logic(0));
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let cx = CreateContext::new(&attrs, &env);
    for (index, operator) in operators.into_iter().enumerate() {
      connections.push(Connection::new(Some((index, 0)), Some((index + 1, 0))));
      stages.push(operator.create_logic_and_materialized_value(index, index + 1, &cx).unwrap().0);
    }
    let collector = stages.len();
    connections.push(Connection::new(Some((collector - 1, 0)), Some((collector, 0))));
    stages.push(CollectorStage { signals: signals.clone(), strategy: collector_strategy }.logic(collector - 1));
    Self::start(GraphInterpreter::new(stages, connections), signals, cancels)
  }

  /// Runs an operator that is a graph of several stages. The upstream is the first stage.
  fn through(flow: Flow<i32, i32, NotUsed>) -> Self {
    let signals: Log<Signal> = Arc::new(Mutex::new(Vec::new()));
    let cancels: Log<Option<String>> = Arc::new(Mutex::new(Vec::new()));
    let mut builder = GraphDsl::new();
    let outlet = builder.add(UpstreamStage { cancels: cancels.clone() });
    let (operator, _) = flow.graph().add_to(&mut builder).unwrap();
    let inlet = builder.add(CollectorStage { signals: signals.clone(), strategy: CancellationStrategy::default() });
    builder.connect(outlet, operator.inlet()).unwrap();
    builder.connect(operator.outlet(), inlet).unwrap();
    let (interpreter, _) = builder.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
    Self::start(interpreter, signals, cancels)
  }

  fn start(mut interpreter: GraphInterpreter, signals: Log<Signal>, cancels: Log<Option<String>>) -> Self {
    interpreter.init();
    interpreter.execute(LIMIT);
    Self { interpreter, signals, cancels }
  }

  fn send(&mut self, element: i32) {
    self.interpreter.with_stage_context(0, |cx| cx.push(OutletId::new(0), element).expect("demand"));
    self.interpreter.execute(LIMIT);
  }

  fn complete(&mut self) {
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    self.interpreter.execute(LIMIT);
  }

  fn fail(&mut self, error: StreamError) {
    self.interpreter.with_stage_context(0, |cx| cx.fail(OutletId::new(0), error));
    self.interpreter.execute(LIMIT);
  }

  fn signals(&self) -> Vec<Signal> {
    self.signals.lock().unwrap().clone()
  }

  fn cancels(&self) -> Vec<Option<String>> {
    self.cancels.lock().unwrap().clone()
  }
}

/// `Flow[Int].wireTap(f)`.
fn wire_tap(f: impl Fn(i32) + Send + Sync + 'static) -> Flow<i32, i32, NotUsed> {
  Flow::from_graph(GraphFlow::identity()).wire_tap_foreach(f)
}

fn supervised_map(decider: SupervisionDecider) -> Box<dyn FlowStage<Mat = NotUsed>> {
  let map = MapStage::try_new(|x: i32| if x < 0 { Err(StreamError::from_message("boom")) } else { Ok(x) });
  Box::new(map.with_attributes(Attributes::supervision_strategy(decider)))
}

fn counting_first(
  decider: SupervisionDecider,
  calls: &Arc<AtomicUsize>,
  fail_first: usize,
) -> Box<dyn FlowStage<Mat = NotUsed>> {
  let calls = calls.clone();
  let stage = DoOnFirstStage::try_new(move |_: &i32| {
    if calls.fetch_add(1, Ordering::SeqCst) < fail_first {
      Err(StreamError::from_message("first"))
    } else {
      Ok(())
    }
  });
  Box::new(stage.with_attributes(Attributes::supervision_strategy(decider)))
}

#[test]
fn supervision_recovery_follows_witness_scenarios() {
  // SCN-SSR-001 exercises each decider on a separate stream.
  let mut resumed =
    Pipeline::new(vec![supervised_map(SupervisionDecider::resuming())], CancellationStrategy::default());
  resumed.send(1);
  resumed.send(-1);
  resumed.send(2);
  assert_eq!(resumed.signals(), vec![Signal::Next(1), Signal::Next(2)]);

  let calls = Arc::new(AtomicUsize::new(0));
  let mut restart =
    Pipeline::new(vec![counting_first(SupervisionDecider::restarting(), &calls, 1)], CancellationStrategy::default());
  restart.send(1);
  restart.send(2);
  restart.send(3);
  assert_eq!(restart.signals(), vec![Signal::Next(2), Signal::Next(3)], "Restart re-arms the gate (accState = 0)");
  assert_eq!(calls.load(Ordering::SeqCst), 2);

  let consumed = Arc::new(AtomicUsize::new(0));
  let consumer = consumed.clone();
  let decider = SupervisionDecider::on_error_continue(
    |_| true,
    move |_| {
      consumer.fetch_add(1, Ordering::SeqCst);
    },
  );
  let mut continued = Pipeline::new(vec![supervised_map(decider)], CancellationStrategy::default());
  continued.send(-1);
  assert_eq!(consumed.load(Ordering::SeqCst), 1);

  let mut stopped =
    Pipeline::new(vec![supervised_map(SupervisionDecider::stopping())], CancellationStrategy::default());
  stopped.send(1);
  stopped.send(-1);
  assert_eq!(stopped.signals(), vec![Signal::Next(1), Signal::Error(String::from("boom"))]);
  assert_eq!(stopped.cancels(), vec![Some(String::from("boom"))]);

  // Witness 2 (SCN-SSR-002): recoverTest — processOkElem then recoverMatch.
  let mut recovered = Pipeline::new(vec![Box::new(RecoverStage::new(|_| Some(0)))], CancellationStrategy::default());
  recovered.send(1);
  recovered.fail(StreamError::from_message("ex"));
  assert_eq!(recovered.signals(), vec![Signal::Next(1), Signal::Next(0), Signal::Complete]);

  // Witness 3 (SCN-SSR-003): recoverWithBoundedRetriesTest — maxRetries = 2: switch, switch, exhausted.
  let switches = Arc::new(AtomicUsize::new(0));
  let counter = switches.clone();
  let recover_with = RecoverWithStage::<i32>::with_retries(2, move |_| {
    counter.fetch_add(1, Ordering::SeqCst);
    Some(RecoverSource::failed(StreamError::from_message("again")))
  });
  let mut bounded = Pipeline::new(vec![Box::new(recover_with)], CancellationStrategy::default());
  bounded.fail(StreamError::from_message("ex"));
  assert_eq!(switches.load(Ordering::SeqCst), 2);
  assert_eq!(bounded.signals(), vec![Signal::Error(String::from("again"))]);
  let budget = RecoverWithBudget::new(2).record_retry().and_then(RecoverWithBudget::record_retry).unwrap();
  assert_eq!(budget.attempts, 2);
  assert!(!budget.can_retry());

  // Witness 4 (SCN-SSR-002): wireTapTest and onErrorCompleteTest.
  let mut tapped = Pipeline::through(wire_tap(|_| panic!("tap")));
  tapped.send(1);
  assert_eq!(tapped.signals(), vec![Signal::Next(1)], "wireTapFailIsolated keeps the stage running");
  let mut completed =
    Pipeline::new(vec![Box::new(OnErrorCompleteStage::<i32>::all())], CancellationStrategy::default());
  completed.send(1);
  completed.fail(StreamError::from_message("ex"));
  assert_eq!(completed.signals(), vec![Signal::Next(1), Signal::Complete]);

  // Witness 5 (SCN-SSR-003): mapErrorFailureTest.
  let mut mapped = Pipeline::new(
    vec![Box::new(MapErrorStage::<i32>::new(|_| Some(StreamError::from_message("mapped"))))],
    CancellationStrategy::default(),
  );
  mapped.fail(StreamError::from_message("ex"));
  assert_eq!(mapped.signals(), vec![Signal::Error(String::from("mapped"))]);
}

#[test]
fn supervision_recovery_excludes_bug_modes() {
  // Negative control 1 (bugEmitAfterStopTest): nothing is emitted once Stop failed the stage.
  let mut stopped =
    Pipeline::new(vec![supervised_map(SupervisionDecider::stopping())], CancellationStrategy::default());
  stopped.send(-1);
  stopped.send(5);
  assert_eq!(stopped.signals(), vec![Signal::Error(String::from("boom"))]);

  // Negative control 2 (bugResumeResetsAccTest): Resume keeps the consumed gate; f is not retried.
  let calls = Arc::new(AtomicUsize::new(0));
  let mut resumed =
    Pipeline::new(vec![counting_first(SupervisionDecider::resuming(), &calls, 1)], CancellationStrategy::default());
  resumed.send(1);
  resumed.send(2);
  resumed.send(3);
  assert_eq!(calls.load(Ordering::SeqCst), 1);
  assert_eq!(resumed.signals(), vec![Signal::Next(2), Signal::Next(3)]);

  // Negative control 3 (bugRestartKeepsDirtyAccTest): Restart re-arms, so f runs again.
  let calls = Arc::new(AtomicUsize::new(0));
  let mut restarted = Pipeline::new(
    vec![counting_first(SupervisionDecider::restarting(), &calls, usize::MAX)],
    CancellationStrategy::default(),
  );
  restarted.send(1);
  restarted.send(2);
  assert_eq!(calls.load(Ordering::SeqCst), 2);
  assert!(restarted.signals().is_empty());

  // Negative control 4 (bugRecoverWithExceedsBudgetTest): no switch beyond max_retries.
  let exhausted = RecoverWithBudget::new(1).record_retry().unwrap();
  assert_eq!(exhausted.record_retry(), Err(RecoverBudgetError::Exhausted));
  let switches = Arc::new(AtomicUsize::new(0));
  let counter = switches.clone();
  let recover_with = RecoverWithStage::<i32>::with_retries(1, move |_| {
    counter.fetch_add(1, Ordering::SeqCst);
    Some(RecoverSource::failed(StreamError::from_message("again")))
  });
  let mut bounded = Pipeline::new(vec![Box::new(recover_with)], CancellationStrategy::default());
  bounded.fail(StreamError::from_message("ex"));
  assert_eq!(switches.load(Ordering::SeqCst), 1);

  // Negative control 5 (bugWireTapFailsStageTest): a failing tap never fails the stage.
  let mut tapped = Pipeline::through(wire_tap(|_| panic!("tap")));
  tapped.send(1);
  tapped.send(2);
  tapped.complete();
  assert_eq!(tapped.signals(), vec![Signal::Next(1), Signal::Next(2), Signal::Complete]);

  // Negative control 6 (bugMapErrorWithoutFailureTest): mapError never fires without a failure.
  let mapper_calls = Arc::new(AtomicUsize::new(0));
  let counter = mapper_calls.clone();
  let map_error = MapErrorStage::<i32>::new(move |_| {
    counter.fetch_add(1, Ordering::SeqCst);
    Some(StreamError::from_message("mapped"))
  });
  let mut normal = Pipeline::new(vec![Box::new(map_error)], CancellationStrategy::default());
  normal.send(1);
  normal.complete();
  assert_eq!(normal.signals(), vec![Signal::Next(1), Signal::Complete]);
  assert_eq!(mapper_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn supervision_recovery_try_map_shares_the_decider_path() {
  // EARS-SSR-009 / EARS-SSR-010 (SRS-SSR-003): the default `map` routes a caught panic and
  // `try_map` routes `Err` through the same decider, keeping the default signature unchanged.
  let panicking = MapStage::new(|x: i32| if x < 0 { panic!("boom") } else { x });
  let mut stopped = Pipeline::new(vec![Box::new(panicking)], CancellationStrategy::default());
  stopped.send(-1);
  assert_eq!(stopped.signals(), vec![Signal::Error(String::from("boom"))]);

  let mut resumed_panic = Pipeline::new(
    vec![Box::new(
      MapStage::new(|x: i32| if x < 0 { panic!("boom") } else { x })
        .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming())),
    )],
    CancellationStrategy::default(),
  );
  resumed_panic.send(-1);
  resumed_panic.send(3);
  assert_eq!(resumed_panic.signals(), vec![Signal::Next(3)]);

  let mut resumed_err =
    Pipeline::new(vec![supervised_map(SupervisionDecider::resuming())], CancellationStrategy::default());
  resumed_err.send(-1);
  resumed_err.send(3);
  assert_eq!(resumed_err.signals(), vec![Signal::Next(3)]);

  // Pekko's `null` element (`GraphStage.scala:879-887`) takes the same path.
  let optional = MapStage::new_optional(|x: i32| (x >= 0).then_some(x));
  let mut stopped_null = Pipeline::new(vec![Box::new(optional.clone())], CancellationStrategy::default());
  stopped_null.send(-1);
  assert_eq!(stopped_null.signals(), vec![Signal::Error(String::from("Element must not be null, rule 2.13"))]);

  let resuming = optional.with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let mut resumed_null = Pipeline::new(vec![Box::new(resuming)], CancellationStrategy::default());
  resumed_null.send(-1);
  resumed_null.send(3);
  assert_eq!(resumed_null.signals(), vec![Signal::Next(3)]);
}

#[derive(Deserialize)]
struct Step {
  action: String,
  st: State,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  route: String,
  max_retries: i32,
  phase: usize,
  emitted_count: usize,
  calls: usize,
  attempts: usize,
  error_mapped: bool,
}

fn traces() -> BTreeMap<String, Vec<Step>> {
  serde_json::from_str(include_str!("supervision_recovery_traces.json")).unwrap()
}

fn operator(route: &str, calls: Arc<AtomicUsize>, mapper_calls: Arc<AtomicUsize>) -> Box<dyn FlowStage<Mat = NotUsed>> {
  match route {
    | "stop" => supervised_map(SupervisionDecider::stopping()),
    | "resume" => counting_first(SupervisionDecider::resuming(), &calls, 1),
    | "restart" => counting_first(SupervisionDecider::restarting(), &calls, 1),
    | "continue" => supervised_map(SupervisionDecider::on_error_continue(
      |_| true,
      move |_| {
        calls.fetch_add(1, Ordering::SeqCst);
      },
    )),
    | "recover" => Box::new(RecoverStage::<i32>::new(|_| Some(0))),
    | "complete" => Box::new(OnErrorCompleteStage::<i32>::all()),
    | "map" => Box::new(MapErrorStage::<i32>::new(move |_| {
      mapper_calls.fetch_add(1, Ordering::SeqCst);
      Some(StreamError::from_message("mapped"))
    })),
    | other => panic!("unexpected route {other}"),
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Difference {
  field: &'static str,
  expected: usize,
  actual: usize,
}

type Divergence = (usize, Vec<Difference>);

fn differences(
  st: &State,
  phase: usize,
  emitted: usize,
  calls: usize,
  attempts: usize,
  mapped: bool,
) -> Vec<Difference> {
  [
    ("phase", st.phase, phase),
    ("emittedCount", st.emitted_count, emitted),
    ("calls", st.calls, calls),
    ("attempts", st.attempts, attempts),
    ("errorMapped", usize::from(st.error_mapped), usize::from(mapped)),
  ]
  .into_iter()
  .filter_map(|(field, expected, actual)| (expected != actual).then_some(Difference { field, expected, actual }))
  .collect()
}

fn observe(pipe: &Pipeline, st: &State, calls: usize, mapper_calls: usize) -> Vec<Difference> {
  let signals = pipe.signals();
  let mut phase = 0;
  let mut emitted = 0;
  for signal in &signals {
    assert_eq!(phase, 0, "signal after termination");
    match signal {
      | Signal::Next(value) => {
        let replacement = st.route == "recover" && emitted == 1;
        assert_eq!(*value, if replacement { 0 } else { 1 });
        emitted += 1;
      },
      | Signal::Complete => phase = 1,
      | Signal::Error(error) => {
        assert_eq!(error, if st.route == "map" { "mapped" } else { "boom" });
        phase = 2;
      },
    }
  }
  if st.route == "stop" && phase == 2 {
    assert_eq!(pipe.cancels(), vec![Some(String::from("boom"))]);
  } else {
    assert!(pipe.cancels().is_empty());
  }
  assert_eq!(mapper_calls, usize::from(st.route == "map" && phase == 2));
  differences(st, phase, emitted, calls, 0, mapper_calls == 1)
}

// Immediately failing alternatives run in one interpreter turn. Each factory
// invocation records the failure it received before the next switch.
fn retry_trace(steps: &[Step]) -> Option<Divergence> {
  let limit = steps[0].st.max_retries;
  let budget = usize::try_from(limit).expect("bounded retry trace");
  let switches = Arc::new(Mutex::new(Vec::new()));
  let log = switches.clone();
  let stage = RecoverWithStage::<i32>::with_retries(limit, move |error| {
    let cause = error.to_string();
    let attempt = {
      let mut log = log.lock().unwrap();
      let attempt = log.len() + 1;
      log.push((attempt, cause));
      attempt
    };
    // A failed alternative retries synchronously inside this interpreter turn.
    if attempt > budget {
      return None;
    }
    Some(RecoverSource::failed(StreamError::from_message(format!("retry {attempt}"))))
  });
  let mut pipe = Pipeline::new(vec![Box::new(stage)], CancellationStrategy::default());
  for (index, step) in steps.iter().enumerate() {
    if index == 1 {
      pipe.fail(StreamError::from_message("initial"));
      let count = switches.lock().unwrap().len();
      assert!(count <= budget, "factory called {count} times with limit {limit}");
    }
    let (phase, attempts) = match step.action.as_str() {
      | "start(\"retry\", 1)" | "start(\"retry\", 2)" if index == 0 => {
        assert!(switches.lock().unwrap().is_empty());
        assert!(pipe.signals().is_empty());
        (0, 0)
      },
      | "recoverWithSwitch" => {
        let (attempt, cause) = switches.lock().unwrap()[index - 1].clone();
        let expected = if index == 1 { String::from("initial") } else { format!("retry {}", index - 1) };
        assert_eq!(cause, expected);
        (0, attempt)
      },
      | "recoverWithExhausted" | "bugRecoverWithExceedsBudget" => {
        let count = switches.lock().unwrap().len();
        assert_eq!(count, budget);
        assert_eq!(count, index - 1);
        assert_eq!(pipe.signals(), vec![Signal::Error(format!("retry {count}"))]);
        (2, count)
      },
      | action => panic!("unexpected retry action {action}"),
    };
    let diff = differences(&step.st, phase, 0, 0, attempts, false);
    if !diff.is_empty() {
      return Some((index, diff));
    }
  }
  None
}

fn first_divergence(steps: &[Step]) -> Option<Divergence> {
  let init = &steps[0].st;
  assert!(steps.iter().all(|step| step.st.route == init.route && step.st.max_retries == init.max_retries));
  assert_eq!(steps[0].action, format!("start(\"{}\", {})", init.route, init.max_retries));
  if init.route == "retry" {
    return retry_trace(steps);
  }
  let calls = Arc::new(AtomicUsize::new(0));
  let mapper_calls = Arc::new(AtomicUsize::new(0));
  let mut pipe = if init.route == "tap" {
    let calls = calls.clone();
    Pipeline::through(wire_tap(move |_| {
      calls.fetch_add(1, Ordering::SeqCst);
      panic!("tap")
    }))
  } else {
    let stage = operator(&init.route, calls.clone(), mapper_calls.clone());
    Pipeline::new(vec![stage], CancellationStrategy::default())
  };
  for (index, step) in steps.iter().enumerate() {
    if index > 0 {
      match step.action.as_str() {
        | "failWithStop" | "onErrorContinueMatch" => pipe.send(-1),
        | "processOkElem"
        | "failWithResume"
        | "failWithRestart"
        | "probeFirst"
        | "postStopPush"
        | "wireTapFailIsolated"
        | "bugEmitAfterStop"
        | "bugResumeResetsAcc"
        | "bugRestartKeepsDirtyAcc"
        | "bugWireTapFailsStage" => pipe.send(1),
        | "bugMapErrorWithoutFailure" => pipe.complete(),
        | "recoverMatch" | "onErrorCompleteMatch" | "mapErrorTransform" => pipe.fail(StreamError::from_message("ex")),
        | action => panic!("unexpected action {action}"),
      }
    }
    let diff = observe(&pipe, &step.st, calls.load(Ordering::SeqCst), mapper_calls.load(Ordering::SeqCst));
    if !diff.is_empty() {
      return Some((index, diff));
    }
  }
  None
}

#[test]
fn supervision_recovery_replays_quint() {
  let mut count = 0;
  for (name, steps) in traces() {
    if !name.starts_with("bug") {
      assert_eq!(first_divergence(&steps), None, "{name}");
      count += 1;
    }
  }
  assert_eq!(count, 9);
}

#[test]
fn supervision_recovery_rejects_mutants() {
  let diff = |field, expected, actual| Difference { field, expected, actual };
  let cases = [
    ("bugEmitAfterStop", 2, vec![diff("emittedCount", 1, 0)]),
    ("bugResumeResetsAcc", 2, vec![diff("calls", 2, 1)]),
    ("bugRestartKeepsDirtyAcc", 2, vec![diff("calls", 1, 2)]),
    ("bugRecoverWithExceedsBudget", 2, vec![diff("phase", 0, 2), diff("attempts", 2, 1)]),
    ("bugWireTapFailsStage", 1, vec![diff("phase", 2, 0), diff("emittedCount", 0, 1)]),
    ("bugMapErrorWithoutFailure", 1, vec![diff("errorMapped", 1, 0)]),
  ];
  let traces = traces();
  assert_eq!(traces.keys().filter(|name| name.starts_with("bug")).count(), cases.len());
  for (action, index, expected) in cases {
    let steps = &traces[&format!("{action}Test")];
    assert_eq!(steps.len(), index + 1, "{action}");
    assert_eq!(steps[index].action, action);
    assert_eq!(first_divergence(steps), Some((index, expected)), "{action}");
  }
}
