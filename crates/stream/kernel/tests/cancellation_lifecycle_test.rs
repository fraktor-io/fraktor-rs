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

//! Hand-written scenarios and independent per-operator Quint replays for
//! `crates/stream/kernel/specs/interface/cancellation_lifecycle_contract.qnt`.
//! They drive
//! `CancellationStrategy`, `StageContext::cancel_stage`, deferred `AfterDelay` cancellation,
//! `DoOnFirstStage`, `DoOnCancelStage`, and the `Sink.onComplete` once-only callback (#1889).
//!
//! | Quint | Rust |
//! |---|---|
//! | `cancelImmediate` / `resolveOutcome` | `CancellationStrategy::resolution_kind` + `StageContext::cancel_stage` |
//! | `cancelScheduleDelay` / `delayTimerExpire` | `StageContext::cancel` under `AfterDelay` / `GraphInterpreter::fire_cancellation_timer` |
//! | `upstreamComplete` | upstream completion reaching the deferred inlet |
//! | `doOnFirstElem` / `doOnFirstRestart` | `DoOnFirstStage` over `FirstElementGate` |
//! | `doOnCancelTrigger` | `DoOnCancelStage` classifying the cause |
//! | `onCompleteSignal` | first terminal signal reaching the collector |

extern crate fraktor_actor;

mod support {
  mod test_system;

  pub(super) use test_system::TestSystem;
}

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_domain::lifecycle::{
  CancelCauseKind, CancellationStrategyKind, DelayedCancellation, FirstElementGate, StageOutcome,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  operators::{basic_sources_sinks::MaybePromise, DoOnCancelStage, DoOnFirstStage, FlowStage},
  shape::{InletId, OutletId},
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use serde::Deserialize;
use support::TestSystem;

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

/// `manual upstream -> operators -> unbounded collector` on one real `GraphInterpreter`.
struct Pipeline {
  interpreter: GraphInterpreter,
  signals: Log<Signal>,
  cancels: Log<Option<String>>,
  collector: usize,
}

impl Pipeline {
  fn new(operators: Vec<Box<dyn FlowStage<Mat = NotUsed>>>, collector_strategy: CancellationStrategy) -> Self {
    let signals: Log<Signal> = Arc::new(Mutex::new(Vec::new()));
    let cancels: Log<Option<String>> = Arc::new(Mutex::new(Vec::new()));
    let mut stages = Vec::new();
    let mut connections = Vec::new();
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(ManualUpstream { cancels: cancels.clone() }));
    stages.push(upstream);
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let cx = CreateContext::new(&attrs, &env);
    for (index, operator) in operators.into_iter().enumerate() {
      connections.push(Connection::new(Some((index, 0)), Some((index + 1, 0))));
      stages.push(operator.create_logic_and_materialized_value(index, index + 1, &cx).unwrap().0);
    }
    let collector = stages.len();
    connections.push(Connection::new(Some((collector - 1, 0)), Some((collector, 0))));
    let mut sink = StageLogic::new(vec![collector - 1], vec![]);
    sink.set_attributes(&Attributes::cancellation_strategy(collector_strategy));
    sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    sink.set_in_handler(0, Box::new(Collector { signals: signals.clone() }));
    stages.push(sink);
    let mut interpreter = GraphInterpreter::new(stages, connections);
    interpreter.init();
    interpreter.execute(LIMIT);
    Self { interpreter, signals, cancels, collector }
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

  fn cancel(&mut self, cause: Option<StreamError>) {
    let collector = self.collector;
    self.interpreter.with_stage_context(collector, |cx| cx.cancel(InletId::new(0), cause));
    self.interpreter.execute(LIMIT);
  }

  fn fire_timers(&mut self) {
    for (stage, inlet) in self.interpreter.pending_cancellation_timers() {
      self.interpreter.fire_cancellation_timer(stage, inlet);
    }
    self.interpreter.execute(LIMIT);
  }

  fn collector_finalized(&self) -> bool {
    self.interpreter.stage(self.collector).is_finalized()
  }

  fn signals(&self) -> Vec<Signal> {
    self.signals.lock().unwrap().clone()
  }

  fn cancels(&self) -> Vec<Option<String>> {
    self.cancels.lock().unwrap().clone()
  }
}

fn failure() -> StreamError {
  StreamError::from_message("failure")
}

fn after_delay(and_then: CancellationStrategyKind) -> CancellationStrategy {
  CancellationStrategy::AfterDelay { delay: Duration::from_millis(500), and_then }
}

fn pass_through(strategy: CancellationStrategy) -> Box<dyn FlowStage<Mat = NotUsed>> {
  Box::new(DoOnCancelStage::<i32>::new(|_, _| {}).with_attributes(Attributes::cancellation_strategy(strategy)))
}

fn terminal_count(signals: &[Signal]) -> usize {
  signals.iter().filter(|s| matches!(s, Signal::Complete | Signal::Error(_))).count()
}

#[test]
fn cancellation_lifecycle_follows_witness_scenarios() {
  // Witness 1 (SCN-SCL-001): immediatePropagateFailureTest — PropagateFailure + Failure cause
  // fails.
  let strategy = CancellationStrategy::PropagateFailure;
  let kind = StageContext::cancel_cause_kind(Some(&failure()));
  assert_eq!(kind, CancelCauseKind::Failure);
  assert_eq!(strategy.resolution_kind().resolve(kind), StageOutcome::Fail);
  let mut immediate = Pipeline::new(vec![pass_through(strategy)], CancellationStrategy::default());
  immediate.cancel(Some(failure()));
  assert_eq!(immediate.cancels(), vec![Some(String::from("failure"))]);

  // Witness 2 (SCN-SCL-002): afterDelaySuppressedByCompleteTest — cancelScheduleDelay,
  // upstreamComplete, delayTimerExpire: the completion wins and the timer does nothing.
  let mut delayed = Pipeline::new(vec![], after_delay(CancellationStrategyKind::PropagateFailure));
  delayed.cancel(Some(failure()));
  assert!(delayed.cancels().is_empty(), "cancellation waits for the timer");
  assert!(!delayed.interpreter.pending_cancellation_timers().is_empty());
  delayed.complete();
  delayed.fire_timers();
  assert!(delayed.cancels().is_empty(), "a terminated stage never sends the delayed cancel");
  // `EagerTerminateInput` completes the stage on upstream completion (`GraphStage.scala:778`).
  assert!(delayed.collector_finalized());
  assert!(delayed.interpreter.pending_cancellation_timers().is_empty());
  let (state, fired) = DelayedCancellation::new().schedule().on_terminal().on_timer();
  assert!(!fired && !state.pending);

  // Witness 3 (SCN-SCL-003): doOnFirstRestartTest and doOnCancelNormalTest — doOnFirstRestart,
  // doOnFirstElem x2, doOnCancelTrigger with NoMoreElementsNeeded under CompleteStage.
  let first_calls = Arc::new(AtomicUsize::new(0));
  let counter = first_calls.clone();
  let do_on_first = DoOnFirstStage::try_new(move |_: &i32| {
    if counter.fetch_add(1, Ordering::SeqCst) == 0 {
      Err(StreamError::from_message("first"))
    } else {
      Ok(())
    }
  })
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()));
  let cancel_calls: Arc<Mutex<Vec<bool>>> = Arc::new(Mutex::new(Vec::new()));
  let recorder = cancel_calls.clone();
  let do_on_cancel = DoOnCancelStage::<i32>::new(move |_, normal| recorder.lock().unwrap().push(normal))
    .with_attributes(Attributes::cancellation_strategy(CancellationStrategy::CompleteStage));
  let mut hooks = Pipeline::new(vec![Box::new(do_on_first), Box::new(do_on_cancel)], CancellationStrategy::default());
  hooks.send(1);
  hooks.send(2);
  hooks.send(3);
  assert_eq!(first_calls.load(Ordering::SeqCst), 2, "one restart, then one successful first call");
  assert_eq!(hooks.signals(), vec![Signal::Next(2), Signal::Next(3)]);
  hooks.cancel(None);
  assert_eq!(*cancel_calls.lock().unwrap(), vec![true]);
  assert_eq!(hooks.cancels(), vec![None]);
}

#[test]
fn cancellation_lifecycle_excludes_bug_modes() {
  // Negative control 1 (bugPropagateFailureCompletesOnErrorTest).
  assert_eq!(CancellationStrategyKind::PropagateFailure.resolve(CancelCauseKind::Failure), StageOutcome::Fail);
  assert_eq!(
    CancellationStrategy::FailStage.resolution_kind().resolve(CancelCauseKind::NoMoreElementsNeeded),
    StageOutcome::Fail
  );

  // Negative control 2 (bugDelayOverridesTerminalTest): the timer after completion changes nothing.
  let mut delayed = Pipeline::new(vec![], after_delay(CancellationStrategyKind::FailStage));
  delayed.cancel(None);
  delayed.complete();
  delayed.fire_timers();
  assert!(delayed.collector_finalized());
  assert!(delayed.cancels().is_empty());

  // Negative control 3 (bugDoOnCancelMisclassifiesFailureTest): a failure cause is never normal.
  let normal: Arc<Mutex<Vec<bool>>> = Arc::new(Mutex::new(Vec::new()));
  let recorder = normal.clone();
  let mut failing = Pipeline::new(
    vec![Box::new(DoOnCancelStage::<i32>::new(move |_, n| recorder.lock().unwrap().push(n)))],
    CancellationStrategy::default(),
  );
  failing.cancel(Some(failure()));
  assert_eq!(*normal.lock().unwrap(), vec![false]);
  assert!(!CancelCauseKind::Failure.is_normal_cancellation());

  // Negative control 4 (bugDoOnFirstFiresTwiceWithoutRestartTest).
  let (gate, fired) = FirstElementGate::new().observe();
  assert!(fired);
  assert!(!gate.observe().1);
  let calls = Arc::new(AtomicUsize::new(0));
  let counter = calls.clone();
  let mut first = Pipeline::new(
    vec![Box::new(DoOnFirstStage::new(move |_: &i32| {
      counter.fetch_add(1, Ordering::SeqCst);
    }))],
    CancellationStrategy::default(),
  );
  first.send(1);
  first.send(2);
  assert_eq!(calls.load(Ordering::SeqCst), 1);

  // Negative control 5 (bugOnCompleteFiresTwiceTest): `Sink::on_complete` calls back once, even when a
  // later failure and the shutdown of the materializer follow the completion.
  let callbacks: Log<bool> = Arc::default();
  let mut completion = Completion::start(&callbacks, 0);
  assert!(completion.complete());
  assert!(!completion.fail());
  completion.shut_down();
  assert_eq!(*callbacks.lock().unwrap(), vec![true]);
  // A callback that fails at the end of the upstream is called once more, with the abrupt termination
  // (`Sink.scala:578-592`), and never a third time.
  for (end, first) in [(Completion::complete as fn(&mut Completion) -> bool, true), (Completion::fail, false)] {
    for failures in [1, 2] {
      let callbacks: Log<bool> = Arc::default();
      let mut completion = Completion::start(&callbacks, failures);
      assert!(end(&mut completion));
      assert_eq!(*callbacks.lock().unwrap(), vec![first, false], "{failures} calls fail");
      completion.shut_down();
      assert_eq!(callbacks.lock().unwrap().len(), 2, "{failures} calls fail");
    }
  }
  let mut once = Pipeline::new(vec![pass_through(CancellationStrategy::default())], CancellationStrategy::default());
  once.complete();
  once.cancel(None);
  once.fail(failure());
  assert_eq!(terminal_count(&once.signals()), 1);
}

/// `Source::maybe` before `Sink::on_complete` in a running stream.
struct Completion {
  system: ActorSystem,
  materializer: StreamMaterializer,
  promise: MaybePromise<i32>,
}

impl Completion {
  /// The callback records whether it got a success, and its first `failures` calls fail.
  fn start(callbacks: &Log<bool>, failures: usize) -> Self {
    let (mut system, supervisor) = TestSystem::start("CancellationLifecycle");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    system.run_until_idle();
    let recorder = callbacks.clone();
    let sink = Sink::try_on_complete(move |end: Result<(), StreamError>| {
      let mut calls = recorder.lock().unwrap();
      calls.push(end.is_ok());
      if calls.len() <= failures {
        Err(failure())
      } else {
        Ok(())
      }
    });
    let promise = Source::maybe().to(sink).run(&materializer).unwrap();
    system.run_until_idle();
    Self { system, materializer, promise }
  }

  /// Whether the source had not ended before.
  fn complete(&mut self) -> bool {
    let ends = self.promise.try_success(None);
    self.system.run_until_idle();
    ends
  }

  fn fail(&mut self) -> bool {
    let ends = self.promise.try_failure(failure());
    self.system.run_until_idle();
    ends
  }

  fn shut_down(&mut self) {
    self.materializer.shutdown();
    self.system.run_until_idle();
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Step {
  action: String,
  operator_id: usize,
  effective_strategy: usize,
  use_after_delay: bool,
  cancel_cause: usize,
  delay_pending: bool,
  upstream_cancel_sent: bool,
  outcome: usize,
  do_on_cancel_calls: usize,
  do_on_cancel_normal: bool,
  do_on_first_calls: usize,
  do_on_first_restarts: usize,
  elements_seen: usize,
  on_complete_calls: usize,
}

fn traces() -> BTreeMap<String, Vec<Step>> {
  serde_json::from_str(include_str!("cancellation_lifecycle_traces.json")).unwrap()
}

#[derive(Debug, PartialEq, Eq)]
enum Difference {
  Outcome { expected: usize, actual: usize },
  UpstreamCancelSent { expected: bool, actual: bool },
  DoOnCancelNormal { expected: bool, actual: bool },
  DoOnFirstCalls { expected: usize, actual: usize },
  OnCompleteCalls { expected: usize, actual: usize },
}

type Divergence = (usize, Vec<Difference>);

fn strategy_trace(steps: &[Step]) -> Option<Divergence> {
  let delayed = steps[0].use_after_delay;
  let mut pipe = if delayed {
    Pipeline::new(vec![], after_delay(CancellationStrategyKind::PropagateFailure))
  } else {
    Pipeline::new(vec![pass_through(CancellationStrategy::PropagateFailure)], CancellationStrategy::default())
  };
  for (index, step) in steps.iter().enumerate() {
    assert_eq!((step.effective_strategy, step.cancel_cause, step.use_after_delay), (2, 2, delayed));
    match step.action.as_str() {
      | "start(strategy, 2, false, 2)" | "start(strategy, 2, true, 2)" if index == 0 => {},
      | "cancelImmediate" | "bugPropagateFailureCompletesOnError" => {
        pipe.interpreter.with_stage_context(1, |cx| cx.cancel_stage(Some(failure()))).unwrap();
        pipe.interpreter.execute(LIMIT);
      },
      | "cancelScheduleDelay" => pipe.cancel(Some(failure())),
      | "upstreamComplete" => pipe.complete(),
      | "delayTimerExpire" | "bugDelayOverridesTerminal" => {
        pipe.interpreter.fire_cancellation_timer(pipe.collector, InletId::new(0));
        pipe.interpreter.execute(LIMIT);
      },
      | action => panic!("unexpected strategy action {action}"),
    }
    let cancels = pipe.cancels();
    let signals = pipe.signals();
    let outcome = match signals.as_slice() {
      | [Signal::Error(message)] if message == "failure" => 2,
      | [Signal::Complete] => 1,
      | [] if delayed && !cancels.is_empty() => 2,
      | [] if delayed && pipe.collector_finalized() => 1,
      | [] => 0,
      | other => panic!("unexpected signals {other:?}"),
    };
    let timers = pipe.interpreter.pending_cancellation_timers();
    // A queued expiry may still arrive after the collector has discarded the timer.
    let pending = step.delay_pending && step.outcome == 0;
    assert_eq!(timers.len(), usize::from(pending), "{}", step.action);
    assert!(cancels.len() <= 1);
    assert!(cancels.iter().all(|cause| cause.as_deref() == Some("failure")));
    let mut differences = Vec::new();
    if outcome != step.outcome {
      differences.push(Difference::Outcome { expected: step.outcome, actual: outcome });
    }
    let sent = !cancels.is_empty();
    if sent != step.upstream_cancel_sent {
      differences.push(Difference::UpstreamCancelSent { expected: step.upstream_cancel_sent, actual: sent });
    }
    if !differences.is_empty() {
      return Some((index, differences));
    }
  }
  None
}

fn cancel_trace(steps: &[Step]) -> Option<Divergence> {
  let normal = Arc::new(Mutex::new(Vec::new()));
  let log = normal.clone();
  let strategy = match steps[0].effective_strategy {
    | 0 => CancellationStrategy::CompleteStage,
    | 2 => CancellationStrategy::PropagateFailure,
    | id => panic!("unexpected strategy {id}"),
  };
  let hook = DoOnCancelStage::<i32>::new(move |_, value| log.lock().unwrap().push(value))
    .with_attributes(Attributes::cancellation_strategy(strategy));
  let mut pipe = Pipeline::new(vec![Box::new(hook)], CancellationStrategy::default());
  for (index, step) in steps.iter().enumerate() {
    match step.action.as_str() {
      | "start(cancelHook, 0, false, 0)" | "start(cancelHook, 2, false, 2)" if index == 0 => {},
      | "doOnCancelTrigger" | "bugDoOnCancelMisclassifiesFailure" => {
        pipe.cancel((steps[0].cancel_cause == 2).then(failure))
      },
      | action => panic!("unexpected cancel action {action}"),
    }
    let calls = normal.lock().unwrap();
    let cancels = pipe.cancels();
    assert_eq!(cancels.len(), usize::from(step.upstream_cancel_sent));
    assert_eq!(cancels.first().is_some_and(Option::is_some), step.outcome == 2);
    assert_eq!(calls.len(), step.do_on_cancel_calls);
    let actual = calls.first().copied().unwrap_or(false);
    if actual != step.do_on_cancel_normal {
      return Some((index, vec![Difference::DoOnCancelNormal { expected: step.do_on_cancel_normal, actual }]));
    }
  }
  None
}

fn first_trace(steps: &[Step]) -> Option<Divergence> {
  let calls = Arc::new(AtomicUsize::new(0));
  let counter = calls.clone();
  let hook = DoOnFirstStage::try_new(move |value: &i32| {
    counter.fetch_add(1, Ordering::SeqCst);
    if *value == -1 {
      Err(failure())
    } else {
      Ok(())
    }
  })
  .with_attributes(Attributes::supervision_strategy(SupervisionDecider::restarting()));
  let mut pipe = Pipeline::new(vec![Box::new(hook)], CancellationStrategy::default());
  for (index, step) in steps.iter().enumerate() {
    match step.action.as_str() {
      | "start(firstHook, 0, false, 0)" if index == 0 => {},
      | "doOnFirstRestart" => pipe.send(-1),
      | "doOnFirstElem" | "bugDoOnFirstFiresTwiceWithoutRestart" => pipe.send(1),
      | action => panic!("unexpected first action {action}"),
    }
    assert_eq!(pipe.cancels().len(), usize::from(step.upstream_cancel_sent));
    assert_eq!(pipe.signals(), vec![Signal::Next(1); step.elements_seen - step.do_on_first_restarts]);
    let actual = calls.load(Ordering::SeqCst);
    if actual != step.do_on_first_calls {
      return Some((index, vec![Difference::DoOnFirstCalls { expected: step.do_on_first_calls, actual }]));
    }
  }
  None
}

fn completion_trace(steps: &[Step]) -> Option<Divergence> {
  let callbacks = Arc::new(Mutex::new(Vec::new()));
  let mut completion = Completion::start(&callbacks, 0);
  for (index, step) in steps.iter().enumerate() {
    match step.action.as_str() {
      | "start(completionSink, 0, false, 0)" if index == 0 => {},
      | "onCompleteSignal(1)" => assert!(completion.complete()),
      | "onCompleteSignal(2)" => assert!(completion.fail()),
      | "idle" | "bugOnCompleteFiresTwice" => completion.shut_down(),
      | action => panic!("unexpected completion action {action}"),
    }
    let results = callbacks.lock().unwrap();
    assert!(results.iter().all(|success| *success == (step.outcome == 1)));
    let actual = results.len();
    if actual != step.on_complete_calls {
      return Some((index, vec![Difference::OnCompleteCalls { expected: step.on_complete_calls, actual }]));
    }
  }
  None
}

fn first_divergence(steps: &[Step]) -> Option<Divergence> {
  let operator = steps[0].operator_id;
  assert!(steps.iter().all(|step| step.operator_id == operator));
  match operator {
    | 0 => strategy_trace(steps),
    | 1 => cancel_trace(steps),
    | 2 => first_trace(steps),
    | 3 => completion_trace(steps),
    | id => panic!("unexpected operator {id}"),
  }
}

#[test]
fn cancellation_operators_replay_quint_steps() {
  let mut count = 0;
  for (name, steps) in traces() {
    if !name.starts_with("bug") {
      assert_eq!(first_divergence(&steps), None, "{name}");
      count += 1;
    }
  }
  assert_eq!(count, 8);
}

#[test]
fn cancellation_operators_reject_mutants() {
  let cases = [
    ("bugPropagateFailureCompletesOnError", 1, vec![Difference::Outcome { expected: 1, actual: 2 }]),
    (
      "bugDelayOverridesTerminal",
      3,
      vec![
        Difference::Outcome { expected: 2, actual: 1 },
        Difference::UpstreamCancelSent { expected: true, actual: false },
      ],
    ),
    ("bugDoOnCancelMisclassifiesFailure", 1, vec![Difference::DoOnCancelNormal { expected: true, actual: false }]),
    ("bugDoOnFirstFiresTwiceWithoutRestart", 2, vec![Difference::DoOnFirstCalls { expected: 2, actual: 1 }]),
    ("bugOnCompleteFiresTwice", 2, vec![Difference::OnCompleteCalls { expected: 2, actual: 1 }]),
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
