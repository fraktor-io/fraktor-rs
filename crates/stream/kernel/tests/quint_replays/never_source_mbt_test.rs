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

//! Replays `specs/interface/never_source_contract.qnt` on `Source::never` in a running stream on a clock that the
//! test moves.

use std::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  graph_ops::GraphFragment,
  materializer::MaterializerState,
  shape::Inlet,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/never_source_contract.qnt";

/// The wait of one `TimePasses`.
const A_MINUTE: Duration = Duration::from_secs(60);

const RUNS: &[(&str, usize)] = &[("neverCompletesTest", 6), ("cancellationWithoutDemandTest", 3)];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugADemandGetsAnElement",
    run: "neverCompletesTest",
    edits: &[("{ ...s, demand: true }", "{ ...s, got: s.got + 1 }")],
    violates: ("nothingArrives", "receiverAsks"),
    diverges: "neverCompletesTest step 1 ReceiverAsks.got: expected 1, got 0",
  },
  // What `Source.empty` does.
  Mutant {
    name: "BugADemandGetsTheCompletion",
    run: "neverCompletesTest",
    edits: &[
      ("{ ...s, demand: true }", "{ ...s, receiver: GotCompletion }"),
      (
        ".then(timePasses).then(timePasses)\
         \n    .expect(state.receiver == Receiving and state.running and state.got == 0 and invariant)\
         \n    .then(receiverCancels).then(idle)",
        ".then(idle)",
      ),
    ],
    violates: ("neverEndsByItself", "receiverAsks"),
    diverges: "neverCompletesTest step 1 ReceiverAsks.receiver: expected {\"tag\":\"GotCompletion\"}, got {\"tag\":\"Receiving\"}",
  },
  Mutant {
    name: "BugTheStageOutlivesTheCancellation",
    run: "cancellationWithoutDemandTest",
    edits: &[("receiver: Left, running: false }", "receiver: Left }")],
    violates: ("onlyACancellationStopsTheStream", "receiverCancels"),
    diverges: "cancellationWithoutDemandTest step 2 ReceiverCancels.running: expected true, got false",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Receiver {
  Receiving,
  GotCompletion,
  GotFailure,
  Left,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  got: usize,
  receiver: Receiver,
  running: bool,
}

struct Bench {
  system: RestingSystem,
  receiver: PortUser,
  /// The materializer has an actor for the stream.
  running: bool,
}

impl Bench {
  fn start(system: RestingSystem) -> Self {
    let receiver = PortUser::default();
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    Source::never().to(sink).run(&system.materializer).expect("a running stream");
    let mut bench = Self { system, receiver, running: false };
    bench.settle();
    bench
  }

  fn settle(&mut self) {
    self.system.rest();
    let mut answer = pin!(MaterializerState::stream_snapshots(&self.system.materializer).expect("a supervisor"));
    self.system.rest();
    let Poll::Ready(snapshots) = answer.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
      panic!("the resting system has not answered");
    };
    self.running = !snapshots.expect("the snapshots of the streams").is_empty();
  }

  fn seen(&self) -> Seen {
    let receiver = self.receiver.sight();
    Seen {
      got: receiver.got,
      receiver: match receiver.input_end {
        | None => Receiver::Receiving,
        | Some("completed") => Receiver::GotCompletion,
        | Some("left") => Receiver::Left,
        | Some(_) => Receiver::GotFailure,
      },
      running: self.running,
    }
  }
}

struct Never {
  threads: bool,
  bench: Option<Bench>,
}

impl Never {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Never {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system));
      return Ok(());
    }
    let bench = self.bench.as_mut().expect("Start comes first");
    match step.action_taken() {
      | "ReceiverAsks" => bench.receiver.act(Act::Ask),
      | "ReceiverCancels" => bench.receiver.act(Act::CancelWithoutCause),
      | "TimePasses" => bench.system.advance(A_MINUTE),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    bench.settle();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("Start comes first").seen())
  }
}

impl Driver for Never {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Never> for Seen {
  fn from_driver(driver: &Never) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Never {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn never_source_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Never::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn never_source_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Never::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn never_source_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Never::on_this_thread);
}
