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

//! Replays `specs/interface/seq_sink_contract.qnt` on `Sink::seq`, in a running stream whose sender does
//! only what the spec says and whose materializer the spec shuts down.

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  graph_ops::GraphFragment,
  operators::basic_sources_sinks::SinkValue,
  shape::Outlet,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/seq_sink_contract.qnt";

const SENDER_FAILURE: &str = "the sender failed";

const RUNS: &[(&str, usize)] = &[
  ("returnsEveryElementInOrderTest", 6),
  ("returnsNothingFromAnEmptySourceTest", 2),
  ("failsWithTheSenderTest", 3),
  ("failsOnAbruptTerminationTest", 3),
  ("failsOnAbruptTerminationBehindAnElementTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugTheSinkAsksOnlyOnce",
    run: "failsWithTheSenderTest",
    edits: &[("given: s.given.append(element), asked: true", "given: s.given.append(element), asked: false")],
    violates: ("theSinkAlwaysAsks", "senderGives"),
    diverges: "failsWithTheSenderTest step 1 SenderGives.asked: expected false, got true",
  },
  Mutant {
    name: "BugTheElementsComeInReverse",
    run: "returnsEveryElementInOrderTest",
    edits: &[(
      "sender: Completed, value: Elements(s.given)",
      "sender: Completed, value: Elements(s.given.foldl([], (rest, element) => [element].concat(rest)))",
    )],
    violates: ("aCompletedValueHasEveryElement", "senderCompletes"),
    diverges: "returnsEveryElementInOrderTest step 4 SenderCompletes.value: expected {\"tag\":\"Elements\",\"value\":[2,2,1]}, got {\"tag\":\"Elements\",\"value\":[1,2,2]}",
  },
  // A sink that gives what it has got so far.
  Mutant {
    name: "BugAFailureGivesTheElements",
    run: "failsWithTheSenderTest",
    edits: &[("sender: Failed, value: FailedBySender", "sender: Failed, value: Elements(s.given)")],
    violates: ("aCompletedValueHasEveryElement", "senderFails"),
    diverges: "failsWithTheSenderTest step 2 SenderFails.value: expected {\"tag\":\"Elements\",\"value\":[1]}, got {\"tag\":\"FailedBySender\"}",
  },
  // What `GraphSeqSink` of the stream testkit does: nobody completes the value.
  Mutant {
    name: "BugAnAbruptEndLeavesTheValueOpen",
    run: "failsOnAbruptTerminationTest",
    edits: &[("sender: Aborted, value: FailedAbruptly", "sender: Aborted, value: Pending")],
    violates: ("anAbruptEndIsTheValue", "materializerShutsDown"),
    diverges: "failsOnAbruptTerminationTest step 1 MaterializerShutsDown.value: expected {\"tag\":\"Pending\"}, got {\"tag\":\"FailedAbruptly\"}",
  },
];

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Value {
  Pending,
  Elements(Vec<u32>),
  FailedBySender,
  FailedAbruptly,
}

impl Value {
  /// The sender is a stage of the same actor, so nothing fails the input of the sink at a shutdown and `postStop`
  /// fails the value (`ActorGraphInterpreter.scala:887-905`, `Sinks.scala:265-267`). `seq_sink_spec.rs` of the stream
  /// testkit has the publisher whose failure comes first.
  fn of(value: Option<Result<Vec<u32>, StreamError>>) -> Self {
    match value {
      | None => Self::Pending,
      | Some(Ok(elements)) => Self::Elements(elements),
      | Some(Err(error)) if error.downcast_ref::<AbruptStageTerminationError>().is_some() => Self::FailedAbruptly,
      | Some(Err(error)) => {
        assert_eq!(error.to_string(), SENDER_FAILURE, "the spec has no such failure");
        Self::FailedBySender
      },
    }
  }
}

/// What the sender and the caller see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  asked: bool,
  value: Value,
}

/// A running stream from a sender that the spec moves to `Sink::seq`.
struct SeqBench {
  system: RestingSystem,
  sender: PortUser,
  value: SinkValue<Vec<u32>>,
  running: bool,
}

impl SeqBench {
  fn start(mut system: RestingSystem) -> Self {
    let sender = PortUser::default();
    let stage = sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
    let source = Source::from_graph(GraphFragment::from_stage(stage));
    let value = source.run_with(&Sink::seq(), &system.materializer).expect("a running stream");
    system.rest();
    Self { system, sender, value, running: true }
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "SenderGives" => self.sender.act(Act::Give(pick(step, "element"))),
      | "SenderCompletes" => self.end(Act::Complete),
      | "SenderFails" => self.end(Act::Fail(StreamError::from_message(SENDER_FAILURE))),
      | "MaterializerShutsDown" => {
        self.running = false;
        self.system.materializer.shutdown();
      },
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn end(&mut self, act: Act) {
    self.running = false;
    self.sender.act(act);
  }

  fn pooled_runs(&self) -> usize {
    self.system.pooled_runs()
  }

  fn seen(&self) -> Seen {
    Seen { asked: self.running && self.sender.sight().asked, value: Value::of(self.value.value()) }
  }
}

struct Collected {
  threads: bool,
  bench: Option<SeqBench>,
}

impl Collected {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Collected {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(SeqBench::start(system));
      return Ok(());
    }
    self.bench.as_mut().expect("Start comes first").play(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("Start comes first").seen())
  }
}

impl Driver for Collected {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Collected> for Seen {
  fn from_driver(driver: &Collected) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Collected {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn seq_sink_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Collected::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn seq_sink_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Collected::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn seq_sink_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Collected::on_this_thread);
}
