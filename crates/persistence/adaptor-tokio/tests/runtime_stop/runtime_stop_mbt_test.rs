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

//! Replays `persistence_supervised_runtime_stop.qnt` over the real `TokioTaskSupervisor`.

use std::{
  collections::BTreeMap,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use fraktor_persistence_adaptor_tokio::{
  driver::TokioDriverError,
  supervisor::{TokioTaskReply, TokioTaskSupervisor},
  TokioPluginRegistry,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};
use tokio::{
  runtime::{Builder, Handle, Runtime},
  sync::watch,
  task::yield_now,
};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  open_journal::{open_supervisor, write},
};

const SPEC: &str = "specs/interface/persistence_supervised_runtime_stop_contract.qnt";
/// Polls that let every task of a single-threaded runtime reach its next wait.
const SETTLE_POLLS: usize = 50;

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  phases: BTreeMap<String, String>,
  replies: BTreeMap<String, usize>,
}

struct Call {
  request_id: u64,
  phase: &'static str,
  replies: usize,
}

struct StoppableCalls {
  /// Runs only in the step `RunTasks`. `None` after the runtime has stopped.
  runtime: Option<Runtime>,
  handle: Handle,
  answer: watch::Sender<bool>,
  supervisor: TokioTaskSupervisor<TokioPluginRegistry>,
  calls: BTreeMap<String, Call>,
}

impl StoppableCalls {
  fn new() -> Self {
    let runtime = Builder::new_current_thread().enable_time().build().expect("runtime");
    let handle = runtime.handle().clone();
    let (answer, supervisor) = open_supervisor();
    Self { runtime: Some(runtime), handle, answer, supervisor, calls: BTreeMap::new() }
  }

  fn run_tasks(&mut self) {
    self.runtime.as_ref().expect("a running runtime").block_on(async {
      for _ in 0..SETTLE_POLLS {
        yield_now().await;
      }
    });
    for call in self.calls.values_mut().filter(|call| call.phase == "queued") {
      call.phase = "open";
    }
  }

  /// The next reply that has arrived, without any runtime.
  fn next_reply(&mut self) -> Option<TokioTaskReply> {
    match pin!(self.supervisor.recv_raw()).poll(&mut Context::from_waker(Waker::noop())) {
      | Poll::Ready(reply) => Some(reply.expect("the supervisor keeps its sender")),
      | Poll::Pending => None,
    }
  }

  fn take_replies(&mut self) {
    while let Some(reply) = self.next_reply() {
      let call = self.calls.values_mut().find(|call| call.request_id == reply.request_id).expect("a submitted call");
      call.replies += 1;
      call.phase = match &reply.outcome {
        | Ok(_) => "answered",
        | Err(TokioDriverError::Cancelled) => "cancelled",
        | Err(TokioDriverError::RuntimeStopped) => "runtimeStopped",
        | Err(other) => panic!("unexpected end {other}"),
      };
      assert!(self.supervisor.accept_reply(reply).is_some(), "the first reply is accepted");
    }
    let waiting = self.calls.values().filter(|call| call.replies == 0).count();
    assert_eq!(self.supervisor.in_flight_count(), waiting, "the supervisor tracks the calls without a reply");
  }
}

impl ReplayDriver for StoppableCalls {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => *self = Self::new(),
      | "Submit" => {
        let _entered = self.handle.enter();
        let (_, request_id) = self.supervisor.spawn_request(write());
        self.calls.insert(pick(step, "id"), Call { request_id, phase: "queued", replies: 0 });
      },
      | "RunTasks" => self.run_tasks(),
      | "AnswerAll" => {
        self.answer.send_replace(true);
      },
      | "Cancel" => assert!(self.supervisor.cancel(self.calls[&pick::<String>(step, "id")].request_id)),
      | "StopRuntime" => drop(self.runtime.take().expect("a running runtime")),
      | other => panic!("unknown action {other}"),
    }
    self.take_replies();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let call = |id: &str| self.calls.get(id).map_or(("none", 0), |call| (call.phase, call.replies));
    let ids = ["a", "b", "c"];
    Ok(Observation {
      phases: ids.map(|id| (id.into(), call(id).0.into())).into(),
      replies: ids.map(|id| (id.into(), call(id).1)).into(),
    })
  }
}

impl Driver for StoppableCalls {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<StoppableCalls> for Observation {
  fn from_driver(driver: &StoppableCalls) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn runtime_stop_replays_all_runs() {
  let runs = [("answerTest", 7), ("stopTest", 8), ("stoppedBeforeTheResultTest", 7), ("submitAfterStopTest", 3)];
  replay_mbt(SPEC, &runs, StoppableCalls::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn runtime_stop_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugStopSendsNoReply",
      run: "stopTest",
      edits: &[("if (isWaiting(id)) \"runtimeStopped\" else phases.get(id)", "phases.get(id)")],
      violates: ("stoppedRuntimeLeavesNoWaitingCall", "stopRuntime"),
      diverges: concat!(
        r#"stopTest step 7 StopRuntime.phases: expected {"a":"cancelled","b":"open","c":"queued"}, "#,
        r#"got {"a":"cancelled","b":"runtimeStopped","c":"runtimeStopped"}"#
      ),
    },
    Mutant {
      name: "BugStopForgetsUnpolledCalls",
      run: "stopTest",
      edits: &[("if (isWaiting(id)) \"runtimeStopped\"", "if (phases.get(id) == \"open\") \"runtimeStopped\"")],
      violates: ("stoppedRuntimeLeavesNoWaitingCall", "stopRuntime"),
      diverges: concat!(
        r#"stopTest step 7 StopRuntime.phases: expected {"a":"cancelled","b":"runtimeStopped","c":"queued"}, "#,
        r#"got {"a":"cancelled","b":"runtimeStopped","c":"runtimeStopped"}"#
      ),
    },
    Mutant {
      name: "BugStoppedRuntimeKeepsNewCalls",
      run: "submitAfterStopTest",
      edits: &[("if (stopped) \"runtimeStopped\" else \"queued\"", "\"queued\"")],
      violates: ("stoppedRuntimeLeavesNoWaitingCall", "submit"),
      diverges: concat!(
        r#"submitAfterStopTest step 2 Submit.phases: expected {"a":"queued","b":"none","c":"none"}, "#,
        r#"got {"a":"runtimeStopped","b":"none","c":"none"}"#
      ),
    },
    Mutant {
      name: "BugCancelledCallRepliesAgain",
      run: "stopTest",
      edits: &[("not(phases.get(id).in(ENDED))", "phases.get(id) != \"answered\"")],
      violates: ("everyEndedCallHasOneReply", "submit"),
      diverges: concat!(
        r#"stopTest step 4 Submit.replies: expected {"a":2,"b":0,"c":0}, "#,
        r#"got {"a":1,"b":0,"c":0}"#
      ),
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, StoppableCalls::new);
}
