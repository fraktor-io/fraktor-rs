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

//! Replays `specs/interface/tick_source_contract.qnt` on `Source::tick`, in a running stream on a clock that the
//! test moves.

use std::{sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::scheduler::{Cancellable, ScheduleError};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Sink, Source},
  graph_ops::GraphFragment,
  shape::Inlet,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/tick_source_contract.qnt";

/// One unit of time of the spec.
const UNIT: Duration = Duration::from_millis(100);
const INITIAL_DELAY: Duration = Duration::from_millis(300);
const INTERVAL: Duration = Duration::from_millis(200);

const RUNS: &[(&str, usize)] = &[
  ("ticksAnswerTheDemandTest", 11),
  ("aTickWithoutADemandIsLostTest", 7),
  ("cancellationEndsADemandTest", 9),
  ("onlyTheFirstCancellationCountsTest", 3),
  ("cancellationRightAfterTheMaterializationTest", 2),
  ("aLeaverDoesNotCancelTest", 4),
  ("aZeroIntervalFailsAtTheStartTest", 5),
  ("aCancellationHidesAZeroIntervalTest", 2),
];

/// A mutant with the action `step` fails in the first state. Quint gives that state the name `init` in its first
/// sample only, and `step` in the later ones.
const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugAMissedTickWaits",
    run: "aTickWithoutADemandIsLostTest",
    edits: &[(
      "{ ...s, wanted: true }",
      "if (s.now > INITIAL_DELAY and s.gotAt == []) { ...s, gotAt: [s.now] } else { ...s, wanted: true }",
    )],
    violates: ("ticksComeAtTheirTimes", "receiverAsks"),
    diverges: "aTickWithoutADemandIsLostTest step 5 ReceiverAsks.gotAt: expected [4], got []",
  },
  Mutant {
    name: "BugSwapsTheDelayAndTheInterval",
    run: "ticksAnswerTheDemandTest",
    edits: &[(
      "now >= INITIAL_DELAY and (now - INITIAL_DELAY) % INTERVAL == 0",
      "now >= INTERVAL and (now - INTERVAL) % INITIAL_DELAY == 0",
    )],
    violates: ("ticksComeAtTheirTimes", "timePasses"),
    diverges: "ticksAnswerTheDemandTest step 3 TimePasses.gotAt: expected [2], got []",
  },
  Mutant {
    name: "BugEveryCancellationIsAccepted",
    run: "onlyTheFirstCancellationCountsTest",
    edits: &[("{ ...s, refused: s.refused + 1 }", "{ ...s, accepted: s.accepted + 1 }")],
    violates: ("oneCallIsAccepted", "holderCancels"),
    diverges: "onlyTheFirstCancellationCountsTest step 2 HolderCancels.accepted: expected 2, got 1",
  },
  Mutant {
    name: "BugForgetsACancellationBeforeTheStart",
    run: "cancellationRightAfterTheMaterializationTest",
    edits: &[("if (atOnce) cancelledByHolder(s)", "if (atOnce) { ...s, cancelled: true, accepted: 1 }")],
    violates: ("aCancelledStreamHasEnded", "step"),
    diverges: r#"cancellationRightAfterTheMaterializationTest step 0 Begin.receiver: expected {"tag":"Receiving"}, got {"tag":"GotCompletion"}"#,
  },
  Mutant {
    name: "BugALeaverCancels",
    run: "aLeaverDoesNotCancelTest",
    edits: &[("wanted: false, receiver: Left }", "wanted: false, receiver: Left, cancelled: true }")],
    violates: ("onlyTheHolderCancels", "receiverLeaves"),
    diverges: "aLeaverDoesNotCancelTest step 2 ReceiverLeaves.cancelled: expected true, got false",
  },
  Mutant {
    name: "BugAZeroIntervalRuns",
    run: "aZeroIntervalFailsAtTheStartTest",
    edits: &[("else if (zeroInterval) { ...s, receiver: GotFailure }", "")],
    violates: ("aZeroIntervalNeverRuns", "step"),
    diverges: r#"aZeroIntervalFailsAtTheStartTest step 0 Begin.receiver: expected {"tag":"Receiving"}, got {"tag":"GotFailure"}"#,
  },
  Mutant {
    name: "BugChecksTheIntervalBeforeTheCancellation",
    run: "aCancellationHidesAZeroIntervalTest",
    edits: &[(
      "if (atOnce) cancelledByHolder(s)",
      "if (atOnce) cancelledByHolder(if (zeroInterval) { ...s, receiver: GotFailure } else s)",
    )],
    violates: ("aCancellationBeforeTheStartWins", "step"),
    diverges: r#"aCancellationHidesAZeroIntervalTest step 0 Begin.receiver: expected {"tag":"GotFailure"}, got {"tag":"GotCompletion"}"#,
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

/// What the receiver and the holder of the `Cancellable` see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  zero_interval: bool,
  now: usize,
  wanted: bool,
  got_at: Vec<usize>,
  receiver: Receiver,
  cancelled: bool,
  accepted: usize,
  refused: usize,
}

struct Bench {
  system: RestingSystem,
  zero_interval: bool,
  tick: Arc<()>,
  cancellable: Arc<dyn Cancellable>,
  receiver: PortUser,
  now: usize,
  asks: usize,
  got_at: Vec<usize>,
  accepted: usize,
  refused: usize,
}

impl Bench {
  fn start(mut system: RestingSystem, at_once: bool, zero_interval: bool) -> Self {
    let (receiver, tick) = (PortUser::default(), Arc::new(()));
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    let interval = if zero_interval { Duration::ZERO } else { INTERVAL };
    // The function runs in the materialization, before the stream starts, also when the stream runs on threads.
    let ticks = Source::tick(INITIAL_DELAY, interval, tick.clone())
      .map_materialized_value(move |cancellable| (at_once && cancellable.cancel(), cancellable))
      .via(Flow::from_function(|_| 1));
    let (accepted, cancellable) = ticks.to(sink).run(&system.materializer).expect("a running stream");
    let (accepted, refused) = (usize::from(accepted), usize::from(at_once && !accepted));
    system.rest();
    Self { system, zero_interval, tick, cancellable, receiver, now: 0, asks: 0, got_at: Vec::new(), accepted, refused }
  }

  fn cancel(&mut self) {
    if self.cancellable.cancel() {
      self.accepted += 1;
    } else {
      self.refused += 1;
    }
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "TimePasses" => {
        self.now += 1;
        self.system.advance(UNIT);
      },
      | "ReceiverAsks" => {
        self.asks += 1;
        self.receiver.act(Act::Ask);
      },
      | "ReceiverLeaves" => self.receiver.act(Act::CancelWithoutCause),
      | "HolderCancels" => self.cancel(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
    self.got_at.resize(self.receiver.sight().got, self.now);
  }

  fn seen(&self) -> Seen {
    let receiver = self.receiver.sight();
    Seen {
      zero_interval: self.zero_interval,
      now: self.now,
      wanted: receiver.input_end.is_none() && self.asks > receiver.got,
      got_at: self.got_at.clone(),
      receiver: match receiver.input_end {
        | None => Receiver::Receiving,
        | Some("completed") => Receiver::GotCompletion,
        | Some("failed") => {
          let failure = receiver.failure.as_ref().and_then(|error| error.downcast_ref());
          assert!(matches!(failure, Some(ScheduleError::InvalidPeriod(_))), "{:?}", receiver.failure);
          Receiver::GotFailure
        },
        | Some("left") => Receiver::Left,
        | end => panic!("the spec has no such end: {end:?}"),
      },
      cancelled: self.cancellable.is_cancelled(),
      accepted: self.accepted,
      refused: self.refused,
    }
  }
}

struct Ticking {
  threads: bool,
  bench: Option<Bench>,
}

impl Ticking {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Ticking {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "atOnce"), pick(step, "zeroInterval")));
    } else {
      self.bench.as_mut().expect("a run starts with `Begin`").play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run starts with `Begin`").seen())
  }
}

impl Driver for Ticking {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Ticking> for Seen {
  fn from_driver(driver: &Ticking) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Ticking {
  /// A run on threads says nothing about threads if they have done nothing. The holder of the `Cancellable` does not
  /// keep a stream alive that is gone.
  fn drop(&mut self) {
    if let Some(Bench { system, tick, cancellable, .. }) = self.bench.take() {
      assert_eq!(system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
      drop(system);
      assert_eq!(Arc::strong_count(&tick), 1, "the stream has let go of the tick");
      drop(cancellable);
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tick_source_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Ticking::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tick_source_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Ticking::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn tick_source_follows_the_cached_runs() {
  replay_cached_runs("tick_source_contract", RUNS, Ticking::on_this_thread);
}

/// The cached traces on the thread pools.
#[test]
fn tick_source_follows_the_cached_runs_on_threads() {
  replay_cached_runs("tick_source_contract", RUNS, Ticking::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tick_source_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Ticking::on_this_thread);
}
