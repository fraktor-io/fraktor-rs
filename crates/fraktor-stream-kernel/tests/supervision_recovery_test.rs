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
//! `crates/fraktor-stream-kernel/specs/supervision_recovery.qnt`. They read no Quint trace (#680).
//! They drive
//! `MapStage`, `DoOnFirstStage`, `RecoverStage`, `RecoverWithStage`, `MapErrorStage`,
//! `OnErrorCompleteStage`, `WireTapStage`, `SupervisionDecider`, and `RecoverWithBudget` (#1889).
//!
//! | Quint | Rust |
//! |---|---|
//! | `processOkElem` | `MapStage` pushes the mapped element |
//! | `failWithResume` / `failWithRestart` / `failWithStop` | decider of `MapStage` / `DoOnFirstStage` (`accState` = the `FirstElementGate` state) |
//! | `onErrorContinueMatch` | `SupervisionDecider::on_error_continue` consumer call |
//! | `recoverMatch` | `RecoverStage` emits the replacement and completes |
//! | `recoverWithSwitch` / `recoverWithExhausted` | `RecoverWithStage` over `RecoverWithBudget` |
//! | `onErrorCompleteMatch` / `mapErrorTransform` / `wireTapFailIsolated` | `OnErrorCompleteStage` / `MapErrorStage` / `WireTapStage` |

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{
    DoOnFirstStage, FlowStage, MapErrorStage, MapStage, OnErrorCompleteStage, RecoverSource, RecoverStage,
    RecoverWithStage, WireTapStage,
  },
  shape::{InletId, OutletId},
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_kernel_domain::supervision::{RecoverBudgetError, RecoverWithBudget};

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
  // Witness 1 (SCN-SSR-001): supervisionDirectivesLifecycleTest
  // processOkElem -> failWithResume (accState kept) -> failWithRestart (accState reset)
  //   -> onErrorContinueMatch (consumer once) -> failWithStop (failed, nothing emitted after).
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

  // Witness 2 (SCN-SSR-002): recoverAndMapErrorTest — processOkElem then recoverMatch.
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

  // Witness 4 (SCN-SSR-002): onErrorCompleteMapErrorAndWireTapTest.
  let mut tapped = Pipeline::new(
    vec![Box::new(WireTapStage::new(|_: &i32| panic!("tap"))), Box::new(OnErrorCompleteStage::<i32>::all())],
    CancellationStrategy::default(),
  );
  tapped.send(1);
  assert_eq!(tapped.signals(), vec![Signal::Next(1)], "wireTapFailIsolated keeps the stage running");
  tapped.fail(StreamError::from_message("ex"));
  assert_eq!(tapped.signals(), vec![Signal::Next(1), Signal::Complete]);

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
  let mut tapped =
    Pipeline::new(vec![Box::new(WireTapStage::new(|_: &i32| panic!("tap")))], CancellationStrategy::default());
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
}
