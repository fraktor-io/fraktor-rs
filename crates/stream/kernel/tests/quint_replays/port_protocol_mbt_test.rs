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

//! Replays `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` on `GraphInterpreter` (#1884).
//!
//! An upstream and a downstream stage share one connection. Every step calls a stage operation
//! through `StageContext` or lets `GraphInterpreter::execute` process one event, and the replay
//! compares the port, the queue, the element a stage can grab, and the signals the handlers saw.

extern crate fraktor_actor;

use std::{
  path::Path,
  result,
  sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{CancellationStrategy, InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_kernel_domain::port::{PortChaseState, PortPhase, PortProtocolError};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, Config as TestRunner, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::replay::{agreed_actions, assert_every_divergence, Divergence, LoggedDriver, SharedLog, SEED};

const SPEC: &str = "specs/interface/port_protocol_contract.qnt";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const UPSTREAM: usize = 0;
const DOWNSTREAM: usize = 1;

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  in_ready: bool,
  pulling: bool,
  pushing: bool,
  out_ready: bool,
  in_closed: bool,
  out_closed: bool,
  in_failed: bool,
  queued: bool,
  held: bool,
  cancel_deferred: bool,
  pulls_delivered: i64,
  pushes_delivered: i64,
  complete_delivered: i64,
  fail_delivered: i64,
  cancel_delivered: i64,
}

#[derive(Default)]
struct Signals {
  pulls: AtomicI64,
  pushes: AtomicI64,
  completions: AtomicI64,
  failures: AtomicI64,
  cancellations: AtomicI64,
}

struct Upstream(Arc<Signals>);

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> result::Result<(), StreamError> {
    self.0.pulls.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> result::Result<(), StreamError> {
    self.0.cancellations.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Leaves each element on the inlet, where `grabIn` takes it.
struct Downstream(Arc<Signals>);

impl InHandler for Downstream {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> result::Result<(), StreamError> {
    self.0.pushes.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> result::Result<(), StreamError> {
    self.0.completions.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_upstream_failure(
    &mut self,
    _cx: &mut StageContext<'_>,
    _error: StreamError,
  ) -> result::Result<(), StreamError> {
    self.0.failures.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

struct PortDriver {
  interpreter: GraphInterpreter,
  signals: Arc<Signals>,
  /// Number of the last pushed element, which tells one element from another.
  pushed: i64,
}

/// The delay itself does not matter: the replay fires the timer as a step of its own.
fn after_delay() -> CancellationStrategy {
  CancellationStrategy::after_delay(Duration::from_secs(1), CancellationStrategy::CompleteStage)
}

impl PortDriver {
  fn new(strategy: CancellationStrategy) -> Self {
    let signals = Arc::new(Signals::default());
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream(signals.clone())));
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream.set_in_handler(0, Box::new(Downstream(signals.clone())));
    downstream.set_attributes(&Attributes::cancellation_strategy(strategy));
    for stage in [&mut upstream, &mut downstream] {
      // A stage without open ports stops, and then nobody could grab the element that it holds.
      stage.set_pre_start(|cx| {
        cx.set_keep_going(true);
        Ok(())
      });
    }
    let mut interpreter =
      GraphInterpreter::new(vec![upstream, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interpreter.init();
    Self { interpreter, signals, pushed: 0 }
  }

  fn call<R>(&mut self, stage: usize, operation: impl FnOnce(&mut StageContext<'_>) -> R) -> R {
    self.interpreter.with_stage_context(stage, operation).expect("the stage keeps going")
  }

  fn holds_element(&mut self) -> bool {
    self.call(DOWNSTREAM, |cx| cx.is_available_in(IN))
  }
}

impl ReplayDriver for PortDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => *self = Self::new(CancellationStrategy::CompleteStage),
      | "SelectDelayedCancel" => *self = Self::new(after_delay()),
      | "Idle" => {},
      | "PullIn" => self.call(DOWNSTREAM, |cx| cx.pull(IN)).expect("the inlet takes a pull"),
      | "PushOut" | "PushOutIgnored" | "BugIgnoredPushKeepsDemand" => {
        self.pushed += 1;
        let element = self.pushed;
        self.call(UPSTREAM, |cx| cx.push(OUT, element)).expect("the outlet has demand");
      },
      | "BugPushWithoutPull" => {
        // The interpreter refuses this push, and the comparison names the state it keeps.
        let refused = self.call(UPSTREAM, |cx| cx.push(OUT, 0_i64));
        assert_eq!(refused, Err(PortProtocolError::CannotPushWithoutPull));
      },
      | "BugDoublePull" | "BugPullSkipsDelivery" => {
        self.call(DOWNSTREAM, |cx| cx.pull(IN)).expect("the inlet takes one pull")
      },
      | "GrabIn" => {
        let element: i64 = self.call(DOWNSTREAM, |cx| cx.grab(IN))?;
        assert_eq!(element, self.pushed, "the stage grabs the last element");
      },
      | "CompleteOut" | "BugDoubleComplete" => self.call(UPSTREAM, |cx| cx.complete(OUT)),
      | "FailOut" | "BugFailWithoutOutClosed" => {
        self.call(UPSTREAM, |cx| cx.fail(OUT, StreamError::from_message("boom")));
      },
      | "CancelIn"
      | "DeferCancelIn"
      | "BugCancelDropsElementOfEndedUpstream"
      | "BugCancelKeepsElementOfOpenUpstream" => {
        self.call(DOWNSTREAM, |cx| cx.cancel(IN, None));
      },
      | "FireDeferredCancel" => assert!(self.interpreter.fire_cancellation_timer(DOWNSTREAM, IN)),
      | "DeliverPull"
      | "DeliverPush"
      | "IgnorePush"
      | "EndDeferredStage"
      | "BugDeferredCancelDropsElement"
      | "BugDeferredCancelRunsOnPush"
      | "DeliverCancel"
      | "DeliverCompleteOrFail"
      | "DropStaleClosedEvent"
      | "BugPullNotCounted"
      | "BugDeliverPushAfterCancel"
      | "BugDeliverCloseBeforePendingPush" => assert_eq!(self.interpreter.execute(1), 1, "one event is queued"),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let port = self.interpreter.port_state(0);
    let connection = self.interpreter.connection(0);
    let count = |signals: &AtomicI64| signals.load(Ordering::SeqCst);
    Ok(Observed {
      in_ready: port.phase == PortPhase::InReady,
      pulling: port.phase == PortPhase::Pulling,
      pushing: port.phase == PortPhase::Pushing,
      out_ready: port.phase == PortPhase::OutReady,
      in_closed: port.in_closed,
      out_closed: port.out_closed,
      in_failed: port.in_failed,
      queued: connection.is_queued(),
      held: connection.has_available_element(),
      cancel_deferred: !self.interpreter.pending_cancellation_timers().is_empty(),
      pulls_delivered: count(&self.signals.pulls),
      pushes_delivered: count(&self.signals.pushes),
      complete_delivered: count(&self.signals.completions),
      fail_delivered: count(&self.signals.failures),
      cancel_delivered: count(&self.signals.cancellations),
    })
  }
}

impl Driver for PortDriver {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<PortDriver> for Observed {
  fn from_driver(driver: &PortDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the named run of the spec using `FRAKTOR_MBT_MODE`.
fn replay_run(run: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(PortDriver::new(CancellationStrategy::CompleteStage), &log);
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("port_protocol_contract/{run}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = TestRunner {
        test_name: run.into(),
        gen_config: TestConfig {
          spec: SPEC.into(),
          main: None,
          test: run.into(),
          max_samples: Some(1),
          seed: SEED.into(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn port_protocol_runs_replay_on_interpreter() {
  for run in [
    "singleElementPullPushCompleteTest",
    "failAfterPendingPushDeliversElementFirstTest",
    "cancelBeforePushDeliversCancelOnlyTest",
    "ignoredPushUsesUpDemandTest",
    "cancelDiscardsElementOfOpenUpstreamTest",
    "cancelKeepsElementOfEndedUpstreamTest",
    "deferredCancelKeepsArrivingElementTest",
    "deferredStageEndsWithUpstreamTest",
  ] {
    let (outcome, log) = replay_run(run);
    assert!(agreed_actions(outcome, log).len() > 2, "{run}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn port_protocol_walks_replay_on_interpreter() {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(PortDriver::new(CancellationStrategy::CompleteStage), &log);
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), "port_protocol_contract/queuedStep", driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: "port_protocol queuedStep".into(),
        gen_config: RunConfig {
          spec: SPEC.into(),
          main: None,
          init: None,
          step: Some("queuedStep".into()),
          max_samples: Some(4000),
          max_steps: Some(16),
          seed: SEED.into(),
        },
      };
      run_test(driver, config)
    },
  };
  let expected = [
    "CancelIn",
    "CompleteOut",
    "DeferCancelIn",
    "DeliverCancel",
    "DeliverCompleteOrFail",
    "DeliverPull",
    "DeliverPush",
    "DropStaleClosedEvent",
    "EndDeferredStage",
    "FailOut",
    "FireDeferredCancel",
    "GrabIn",
    "Idle",
    "IgnorePush",
    "Init",
    "PullIn",
    "PushOut",
    "PushOutIgnored",
    "SelectDelayedCancel",
  ];
  assert_eq!(agreed_actions(outcome, log), expected.map(str::to_owned).into());
}

/// Each run takes one step that breaks a rule, and the interpreter must part from it at that step.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn port_protocol_rejects_broken_modes() {
  for (mutant, fields) in [
    ("BugPullNotCounted", &["pullsDelivered"] as &[&str]),
    ("BugIgnoredPushKeepsDemand", &["outReady", "pushing"]),
    ("BugCancelDropsElementOfEndedUpstream", &["held"]),
    ("BugCancelKeepsElementOfOpenUpstream", &["held"]),
    ("BugDeferredCancelDropsElement", &["held"]),
    ("BugDeferredCancelRunsOnPush", &["pushesDelivered"]),
    ("BugPushWithoutPull", &["pushing", "queued"]),
    ("BugDeliverPushAfterCancel", &["cancelDelivered", "held", "inReady", "outClosed", "pushesDelivered", "pushing"]),
    (
      "BugDeliverCloseBeforePendingPush",
      &["completeDelivered", "held", "inClosed", "inReady", "pushesDelivered", "pushing", "queued"],
    ),
    ("BugDoubleComplete", &["completeDelivered"]),
    ("BugDoublePull", &["inReady"]),
    ("BugPullSkipsDelivery", &["outReady", "pulling"]),
    ("BugFailWithoutOutClosed", &["outClosed"]),
  ] {
    let (outcome, log) = replay_run(&format!("b{}Test", &mutant[1..]));
    assert_every_divergence(mutant, outcome, log, &[Divergence::new(mutant, fields)]);
  }
}

/// `bugLoseCancelOnChasedPullTest` and `bugLoseCloseOnChasedPushTest`: an event is chased only
/// inside one call of `execute`, so the pure state shows these two rules.
#[test]
fn an_end_during_chasing_returns_the_connection_to_the_queue() {
  let chased_pull = PortChaseState::new().pull_in_chased().expect("pull_in_chased").state;
  assert!(chased_pull.chased_pull);
  let cancelled = chased_pull.cancel_in_with_chase();
  assert!(!cancelled.state.chased_pull && cancelled.enqueue && cancelled.state.port.in_closed);

  let mut out_ready = PortChaseState::new();
  out_ready.port = out_ready.port.pull_in().unwrap().state.deliver_pull().unwrap();
  let chased_push = out_ready.push_out_chased().expect("push_out_chased").state;
  assert!(chased_push.chased_push);
  let completed = chased_push.complete_out_with_chase();
  assert!(!completed.state.chased_push && completed.enqueue && completed.state.port.out_closed);
  let failed = chased_push.fail_out_with_chase();
  assert!(!failed.state.chased_push && failed.enqueue && failed.state.port.out_closed && failed.state.port.in_failed);
}

/// The interpreter hides an element until its push is delivered.
#[test]
fn an_element_cannot_be_grabbed_before_its_push_is_delivered() {
  let mut port = PortDriver::new(CancellationStrategy::CompleteStage);
  port.call(DOWNSTREAM, |cx| cx.pull(IN)).unwrap();
  port.interpreter.execute(1);
  port.call(UPSTREAM, |cx| cx.push(OUT, 1_i64)).unwrap();
  assert!(!port.holds_element());
  assert!(port.call(DOWNSTREAM, |cx| cx.grab::<i64>(IN)).is_err());
  port.interpreter.execute(1);
  assert!(port.holds_element());
}
