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

//! Replays `specs/interface/sink_on_complete_contract.qnt` on `Sink::on_complete` and `Sink::try_on_complete` in a
//! running stream. A callback that always throws panics, and one that throws once returns an `Err`.

use std::{
  error::Error,
  fmt,
  future::Future,
  pin::pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  graph_ops::GraphFragment,
  materializer::{InterpreterSnapshot, MaterializerState},
  shape::Outlet,
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  log_records::LogRecords,
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/sink_on_complete_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("normalCompletionTest", 4),
  ("firstErrorTest", 3),
  ("emptyStreamTest", 3),
  ("abruptTerminationTest", 4),
  ("callbackThrowsAtCompletionTest", 4),
  ("callbackThrowsAtFailureTest", 3),
  ("callbackThrowsOnceAtCompletionTest", 2),
  ("callbackThrowsOnceAtFailureTest", 2),
  ("callbackThrowsAtAbruptTerminationTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  // The sink is one stage that drains the elements and calls the callback.
  Mutant {
    name: "BugTheCallbackRunsInTheDrainingStage",
    run: "normalCompletionTest",
    edits: &[("stages: CallbackThenIgnore,", "stages: OtherStages,")],
    violates: ("callbackRunsInFrontOfIgnore", "init"),
    diverges: "normalCompletionTest step 0 Begin.stages: expected {\"tag\":\"OtherStages\"}, got {\"tag\":\"CallbackThenIgnore\"}",
  },
  // The stage ends before the callback runs, and what the callback throws is lost.
  Mutant {
    name: "BugTheStageEndsBeforeTheCallback",
    run: "callbackThrowsAtCompletionTest",
    edits: &[
      ("second: if (threw) WithAbruptTermination else NotCalled,", "second: NotCalled,"),
      ("stageError: threw,", "stageError: false,"),
      ("stopError: s.callback == Throws,", "stopError: false,"),
    ],
    violates: ("callbackThatThrowsHearsOfTheAbruptEnd", "upstreamFails"),
    diverges: "callbackThrowsAtCompletionTest step 2 UpstreamCompletes.second: expected {\"tag\":\"NotCalled\"}, got {\"tag\":\"WithAbruptTermination\"}",
  },
  // The completion counts as signalled before the callback has returned.
  Mutant {
    name: "BugTheCompletionIsSignalledBeforeTheCallback",
    run: "callbackThrowsOnceAtFailureTest",
    edits: &[("second: if (threw) WithAbruptTermination else NotCalled,", "second: NotCalled,")],
    violates: ("failedStageIsLogged", "upstreamFails"),
    diverges: "callbackThrowsOnceAtFailureTest step 1 UpstreamFails.second: expected {\"tag\":\"NotCalled\"}, got {\"tag\":\"WithAbruptTermination\"}",
  },
  Mutant {
    name: "BugAShutdownCallsAgain",
    run: "emptyStreamTest",
    edits: &[("endedAbruptly(state) else state,", "endedAbruptly(state) else { ...state, second: WithAbruptTermination },")],
    violates: ("failedStageIsLogged", "materializerShutsDown"),
    diverges: "emptyStreamTest step 2 MaterializerShutsDown.second: expected {\"tag\":\"WithAbruptTermination\"}, got {\"tag\":\"NotCalled\"}",
  },
  Mutant {
    name: "BugTheFailureOfPostStopIsLost",
    run: "callbackThrowsAtAbruptTerminationTest",
    edits: &[("first: WithAbruptTermination, stopError: s.callback != Returns }", "first: WithAbruptTermination }")],
    violates: ("failureOfPostStopIsLogged", "materializerShutsDown"),
    diverges: "callbackThrowsAtAbruptTerminationTest step 2 MaterializerShutsDown.stopError: expected false, got true",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Callback {
  Returns,
  ThrowsOnce,
  Throws,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Stages {
  CallbackThenIgnore,
  OtherStages,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Upstream {
  Asked,
  Completed,
  Failed,
  Aborted,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Call {
  NotCalled,
  WithSuccess,
  WithCause,
  WithAbruptTermination,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  callback: Callback,
  stages: Stages,
  given: usize,
  upstream: Upstream,
  first: Call,
  second: Call,
  stage_error: bool,
  stop_error: bool,
}

#[derive(Debug)]
struct Thrown(&'static str);

impl fmt::Display for Thrown {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Thrown {}

/// The calls of the callback, oldest first.
#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<Call>>>);

impl Calls {
  /// Records a call and answers how many there have been. The lock is free again when the callback throws.
  fn record(&self, end: &Result<(), StreamError>, cause: &StreamError) -> usize {
    let call = match end {
      | Ok(()) => Call::WithSuccess,
      | Err(error) if error.same_instance(cause) => Call::WithCause,
      | Err(error) if error.downcast_ref::<AbruptStageTerminationError>().is_some() => Call::WithAbruptTermination,
      | Err(error) => panic!("the callback got an unknown error: {error}"),
    };
    let mut calls = self.0.lock().expect("calls");
    calls.push(call);
    calls.len()
  }

  fn first_two(&self) -> (Call, Call) {
    match self.0.lock().expect("calls")[..] {
      | [] => (Call::NotCalled, Call::NotCalled),
      | [first] => (first, Call::NotCalled),
      | [first, second] => (first, second),
      | ref more => panic!("the callback was called more than twice: {more:?}"),
    }
  }
}

struct Bench {
  system: RestingSystem,
  logs: LogRecords,
  callback: Callback,
  calls: Calls,
  cause: StreamError,
  sender: PortUser,
  stages: Stages,
  given: usize,
  upstream: Upstream,
}

impl Bench {
  fn start(mut system: RestingSystem, callback: Callback) -> Self {
    let (logs, calls, sender) = (system.log_records(), Calls::default(), PortUser::default());
    let cause = StreamError::from_error(Thrown("ex"));
    let numbers =
      Source::from_graph(GraphFragment::from_stage(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))));
    let sink = Self::sink(callback, calls.clone(), cause.clone());
    numbers.to(sink).run(&system.materializer).expect("a running stream");
    let mut bench = Self {
      system,
      logs,
      callback,
      calls,
      cause,
      sender,
      stages: Stages::OtherStages,
      given: 0,
      upstream: Upstream::Asked,
    };
    bench.system.rest();
    bench.stages = match bench.labels().as_slice() {
      | [_, callback, ignore] if callback == "onCompleteStage" && ignore == "ignoreSink" => Stages::CallbackThenIgnore,
      | _ => Stages::OtherStages,
    };
    bench
  }

  fn sink(callback: Callback, calls: Calls, cause: StreamError) -> Sink<u32, NotUsed> {
    match callback {
      | Callback::Returns => Sink::on_complete(move |end| {
        calls.record(&end, &cause);
      }),
      | Callback::ThrowsOnce => Sink::try_on_complete(move |end| match calls.record(&end, &cause) {
        | 1 => Err(Thrown("the callback returns an error")),
        | _ => Ok(()),
      }),
      | Callback::Throws => Sink::on_complete(move |end| {
        calls.record(&end, &cause);
        panic!("the callback panics");
      }),
    }
  }

  /// The labels of the stages that run, from the sender to the last one.
  fn labels(&mut self) -> Vec<String> {
    let mut answer = pin!(MaterializerState::stream_snapshots(&self.system.materializer).expect("a supervisor"));
    self.system.rest();
    let Poll::Ready(snapshots) = answer.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
      panic!("the resting system has not answered");
    };
    let snapshots = snapshots.expect("the snapshots of the streams");
    let interpreters = snapshots.iter().flat_map(|stream| stream.active_interpreters());
    let logics = interpreters.flat_map(|interpreter| match interpreter {
      | InterpreterSnapshot::Running { logics, .. } => logics.as_slice(),
      | InterpreterSnapshot::Uninitialized { .. } => &[],
    });
    logics.map(|logic| logic.label().to_owned()).collect()
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Give" => {
        self.sender.act(Act::Give(0));
        self.system.rest();
        self.given += usize::from(self.sender.sight().asked);
      },
      | "UpstreamCompletes" => {
        self.sender.act(Act::Complete);
        self.end(Upstream::Completed);
      },
      | "UpstreamFails" => {
        self.sender.act(Act::Fail(self.cause.clone()));
        self.end(Upstream::Failed);
      },
      | "MaterializerShutsDown" => {
        self.system.materializer.shutdown();
        self.system.rest();
        if self.upstream == Upstream::Asked {
          self.upstream = Upstream::Aborted;
        }
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn end(&mut self, by: Upstream) {
    self.system.rest();
    if self.labels().is_empty() {
      self.upstream = by;
    }
  }

  /// The interpreter has logged one error of the stage of the callback that starts with `moment`.
  fn logged(&self, moment: &str) -> bool {
    let records = self.logs.all();
    let start = format!("{moment} [onCompleteStage-onCompleteSink]: the callback ");
    let errors: Vec<_> = records.iter().filter(|record| record.message.starts_with(&start)).collect();
    assert!(errors.iter().all(|record| record.level == LogLevel::Error && record.has_cause), "{errors:?}");
    assert!(errors.len() <= 1, "logged more than once: {errors:?}");
    !errors.is_empty()
  }

  fn seen(&self) -> Seen {
    let (first, second) = self.calls.first_two();
    Seen {
      callback: self.callback,
      stages: self.stages,
      given: self.given,
      upstream: self.upstream,
      first,
      second,
      stage_error: self.logged("Error in stage"),
      stop_error: self.logged("Error during postStop in"),
    }
  }
}

struct OnComplete {
  threads: bool,
  bench: Option<Bench>,
}

impl OnComplete {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for OnComplete {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "callback")));
    } else {
      self.bench.as_mut().expect("Begin comes first").play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("Begin comes first").seen())
  }
}

impl Driver for OnComplete {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<OnComplete> for Seen {
  fn from_driver(driver: &OnComplete) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for OnComplete {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sink_on_complete_replays_the_runs() {
  replay_mbt(SPEC, RUNS, OnComplete::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sink_on_complete_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, OnComplete::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sink_on_complete_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, OnComplete::on_this_thread);
}
