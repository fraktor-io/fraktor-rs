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

//! Hand-written scenarios for the witness and bug runs of
//! `crates/fraktor-stream-kernel/specs/cancellation_lifecycle.qnt`. They read no Quint trace (#680).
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

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{DoOnCancelStage, DoOnFirstStage, FlowStage, OnCompleteSink, SinkStage},
  shape::{InletId, OutletId},
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_kernel_domain::lifecycle::{
  CancelCauseKind, CancellationStrategyKind, DelayedCancellation, FirstElementGate, StageOutcome,
};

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
    sink.set_cancellation_strategy(collector_strategy);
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
  // Witness 1 (SCN-SCL-001): immediatePropagateFailureTest — PropagateFailure + Failure cause fails.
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

  // Witness 3 (SCN-SCL-003): doOnFirstRestartAndDoOnCancelTest — doOnFirstRestart, doOnFirstElem x2,
  // doOnCancelTrigger with NoMoreElementsNeeded under CompleteStage.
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

  // Negative control 5 (bugOnCompleteFiresTwiceTest): the real `OnCompleteSink` calls back once,
  // even when a later failure and the island's abrupt stop follow the completion.
  let callbacks: Arc<Mutex<Vec<bool>>> = Arc::new(Mutex::new(Vec::new()));
  let recorder = callbacks.clone();
  let sink = OnCompleteSink::<i32>::new(move |result| recorder.lock().unwrap().push(result.is_ok()));
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(ManualUpstream { cancels: Arc::new(Mutex::new(Vec::new())) }));
  let env = MaterializationEnv::empty();
  let sink_logic =
    sink.create_logic_and_materialized_value(0, &CreateContext::new(&Attributes::none(), &env)).unwrap().0;
  let mut interpreter =
    GraphInterpreter::new(vec![upstream, sink_logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interpreter.init();
  interpreter.execute(LIMIT);
  interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
  interpreter.execute(LIMIT);
  interpreter.with_stage_context(0, |cx| cx.fail(OutletId::new(0), failure()));
  interpreter.execute(LIMIT);
  interpreter.finish();
  assert_eq!(*callbacks.lock().unwrap(), vec![true]);
  let mut once = Pipeline::new(vec![pass_through(CancellationStrategy::default())], CancellationStrategy::default());
  once.complete();
  once.cancel(None);
  once.fail(failure());
  assert_eq!(terminal_count(&once.signals()), 1);
}
