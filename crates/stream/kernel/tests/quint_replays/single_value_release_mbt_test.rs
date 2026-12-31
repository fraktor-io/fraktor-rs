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

//! Replays `specs/interface/single_value_release_contract.qnt`: makes a real stage let go of the values of the user that
//! it holds, and compares what their destructors and the neighbour of the stage have seen with every step of the spec.

use std::{
  collections::{BTreeSet, VecDeque},
  future::Future,
  pin::Pin,
  sync::Mutex,
  task::{Context, Poll},
};

use fraktor_stream_kernel::kernel::{
  async_map::ScanAsyncStage,
  dsl::{Flow, Sink},
  error::StreamError,
  graph_ops::{junction::Partition, Detacher, GraphFragment},
  operators::{basic_sources_sinks::SinkValue, AccumulateStage},
  supervision::SupervisionDecider,
  traversal::Keep,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use super::{
  brittle_value::{Brittle, Journal, Meeting, Value, PLAIN, VALUES},
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant,
  },
  port_user::Act,
  single_value_stages::{failure, Signal, Stream},
};

const SPEC: &str = "specs/interface/single_value_release_contract.qnt";
const CACHE: &str = "single_value_release_contract";

const RUNS: &[(&str, usize)] = &[
  ("aFailedSeqSinkReleasesEveryValueTest", 6),
  ("aStoppedSeqSinkReleasesEveryValueTest", 6),
  ("anUnreadCollectionReleasesEveryValueTest", 6),
  ("onePanicKeepsNoQuietValueTest", 6),
  ("theLastElementAndTheFailureGoOneByOneTest", 5),
  ("aDetacherPassesTheFailureOnTest", 4),
  ("aPartitionPassesTheFailureOfItsFunctionOnTest", 4),
  ("aPartitionAsksAgainAfterASkippedValueTest", 4),
  ("aPartitionAsksAgainAfterAValueForAClosedOutletTest", 4),
  ("aPartitionAsksAgainAfterTheOutletOfItsValueLeftTest", 4),
  ("aScanPassesTheResultOfACompletedFutureOnTest", 5),
  ("aQuietValueGoesWithoutAPanicTest", 4),
];

const RELEASED: &str = "      released: s.seen.released.union(Set(value)),\n";
const PANICKED: &str = "      panicked: if (panics) s.seen.panicked.union(Set(value)) else s.seen.panicked,\n";
const NOT_MET: &str = "      met: 0,\n";
const SIGNAL: &str = "      signal: nextSignal(s.route),\n";

const MUTANTS: &[Mutant<'_>] = &[
  // What the drop of the handler did before #3935: the first panic unwinds through the destructors of the others.
  Mutant {
    name: "BugTheCollectionIsDroppedInOneStep",
    run: "aFailedSeqSinkReleasesEveryValueTest",
    edits: &[(NOT_MET, "      met: if (panics and s.seen.panicked != Set()) s.seen.met + 1 else s.seen.met,\n")],
    violates: ("noTwoPanicsMeet", "releasePanics"),
    diverges: "aFailedSeqSinkReleasesEveryValueTest step 3 ReleasePanics.met: expected 1, got 0",
  },
  Mutant {
    name: "BugTheFirstPanicStopsTheRelease",
    run: "onePanicKeepsNoQuietValueTest",
    edits: &[(
      RELEASED,
      "      released: if (panics or s.seen.panicked == Set()) s.seen.released.union(Set(value)) else s.seen.released,\n",
    )],
    violates: ("aPanicKeepsNoOtherValue", "release"),
    diverges: r#"onePanicKeepsNoQuietValueTest step 3 Release.released: expected [{"tag":"Second"}], got [{"tag":"First"},{"tag":"Second"}]"#,
  },
  // What the detacher and the partition did before #3935: the panic left the handler and failed the stage.
  Mutant {
    name: "BugAPanicTakesThePlaceOfTheSignal",
    run: "aDetacherPassesTheFailureOnTest",
    edits: &[(SIGNAL, "      signal: if (s.seen.panicked == Set()) nextSignal(s.route) else Panic,\n")],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aDetacherPassesTheFailureOnTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Failure"}"#,
  },
  Mutant {
    name: "BugAPanicKeepsTheNextDemand",
    run: "aPartitionAsksAgainAfterAValueForAClosedOutletTest",
    edits: &[(
      SIGNAL,
      "      signal: if (s.seen.panicked != Set() and nextSignal(s.route) == Demand) Unheard else nextSignal(s.route),\n",
    )],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aPartitionAsksAgainAfterAValueForAClosedOutletTest step 3 Finish.signal: expected {"tag":"Unheard"}, got {"tag":"Demand"}"#,
  },
  // What a scan did before #3935: the panic of the completed future failed the stage, and the result was lost.
  Mutant {
    name: "BugAPanicOfACompletedFutureFailsTheScan",
    run: "aScanPassesTheResultOfACompletedFutureOnTest",
    edits: &[(
      SIGNAL,
      "      signal: if (s.route == ScanCompletes and s.seen.panicked.contains(First)) Panic else nextSignal(s.route),\n",
    )],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aScanPassesTheResultOfACompletedFutureOnTest step 4 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Element"}"#,
  },
  Mutant {
    name: "BugAPanicOfADestructorIsLost",
    run: "aPartitionPassesTheFailureOfItsFunctionOnTest",
    edits: &[(PANICKED, "      panicked: if (panics) s.seen.panicked else s.seen.panicked,\n")],
    violates: ("onlyBrittleValuesPanic", "releasePanics"),
    diverges: r#"aPartitionPassesTheFailureOfItsFunctionOnTest step 2 ReleasePanics.panicked: expected [], got [{"tag":"First"}]"#,
  },
];

/// The stage that holds the values, and what makes it let go of them.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Route {
  SeqFails,
  SeqStops,
  SeqUnread,
  TailAndError,
  DetacherFails,
  PartitionRefuses,
  PartitionSkips,
  PartitionToClosed,
  PartitionPendingLeaves,
  ScanCompletes,
}

impl Route {
  /// How many values the stage holds.
  const fn holds(self) -> usize {
    match self {
      | Self::SeqFails | Self::SeqStops | Self::SeqUnread => 3,
      | Self::TailAndError | Self::ScanCompletes => 2,
      | _ => 1,
    }
  }

  pub(crate) fn held(self) -> BTreeSet<Value> {
    VALUES[..self.holds()].iter().copied().collect()
  }
}

/// A completed future that keeps a value of the user until it is dropped.
struct Keeps {
  result: Option<Brittle>,
  #[expect(dead_code, reason = "only its destructor matters")]
  kept: Brittle,
}

impl Future for Keeps {
  type Output = Result<Option<Brittle>, StreamError>;

  fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Ready(Ok(self.result.take()))
  }
}

/// A stage that holds the values of its route.
pub(crate) struct Holder {
  pub(crate) stream: Stream,
  route: Route,
  collected: Option<SinkValue<Vec<Brittle>>>,
}

impl Holder {
  pub(crate) fn new(route: Route, brittle: &BTreeSet<Value>, meeting: Meeting) -> Self {
    let stream = Stream::new(Journal::new(brittle.iter().copied(), meeting));
    let mut holder = Self { stream, route, collected: None };
    match route {
      | Route::SeqFails | Route::SeqStops | Route::SeqUnread => holder.collect(),
      | Route::TailAndError => holder.wait_with_the_tail(),
      | Route::DetacherFails => {
        holder.stream.run_through(Flow::from_graph(GraphFragment::from_stage(Detacher::new())));
        holder.stream.send(Act::Give(1));
      },
      | Route::ScanCompletes => holder.scan(),
      | Route::PartitionRefuses | Route::PartitionSkips | Route::PartitionToClosed | Route::PartitionPendingLeaves => {
        holder.partition()
      },
    }
    holder
  }

  fn collect(&mut self) {
    let graph = self.stream.source().to_mat(Sink::seq(), Keep::right);
    let collected = self.stream.run(&graph);
    self.collected = (self.route != Route::SeqUnread).then_some(collected);
    for number in [1, 2, 3] {
      self.stream.send(Act::Give(number));
    }
  }

  /// The closing function leaves an element, and nobody asks for it.
  fn wait_with_the_tail(&mut self) {
    let journal = self.stream.journal.clone();
    let stage = AccumulateStage::<Brittle, Brittle>::stateful_map(
      || (),
      |(), element| element,
      move |()| Some(journal.value(Value::First)),
    );
    self.stream.run_through(Flow::from_function(|element| element).via_stage(stage));
    let error = self.stream.journal.error(Value::Second);
    self.stream.send(Act::Fail(error));
  }

  fn partition(&mut self) {
    let refuses = matches!(self.route, Route::PartitionRefuses | Route::PartitionSkips);
    let decider = match self.route {
      | Route::PartitionSkips => SupervisionDecider::resuming(),
      | _ => SupervisionDecider::stopping(),
    };
    let stage = Partition::try_new(2, move |_: &Brittle| if refuses { Err(failure()) } else { Ok(1) });
    self.stream.run_fan_out(stage.expect("two outlets").with_supervision_decider(decider));
    self.stream.receive(0, Act::Ask);
    match self.route {
      | Route::PartitionToClosed => self.stream.receive(1, Act::CancelWithoutCause),
      | Route::PartitionPendingLeaves => self.stream.send(Act::Give(1)),
      | _ => {},
    }
  }

  /// The first future has made the second value the current one. The next future keeps the first value.
  fn scan(&mut self) {
    let [first, second, plain] = [1, 2, PLAIN].map(|number| self.stream.journal.numbered(number));
    let futures = Mutex::new(VecDeque::from([
      Keeps { result: Some(second), kept: plain.clone() },
      Keeps { result: Some(plain.clone()), kept: first },
    ]));
    let next = move |_, _: Brittle| Ok(futures.lock().expect("futures").pop_front().expect("two elements"));
    let stage = ScanAsyncStage::new_optional(plain, next);
    self.stream.run_through(Flow::from_function(|element| element).via_stage(stage));
    self.stream.receive(0, Act::Ask);
    self.stream.receive(0, Act::Ask);
    self.stream.send(Act::Give(PLAIN));
    self.stream.receive(0, Act::Ask);
  }

  /// The receiver got the result, after the zero and the second value, unless its stream failed.
  fn scanned(&self) -> Signal {
    let sight = self.stream.receivers[0].sight();
    match (&sight.failure, sight.got) {
      | (Some(error), _) => Signal::of(error),
      | (None, 3) => Signal::Element,
      | (None, _) => Signal::Unheard,
    }
  }

  /// The event after which the stage has no use for its values.
  pub(crate) fn let_go(&mut self) {
    match self.route {
      | Route::SeqFails | Route::DetacherFails => self.stream.send(Act::Fail(failure())),
      | Route::SeqUnread => self.stream.send(Act::Complete),
      | Route::SeqStops => {
        self.stream.system.materializer.shutdown();
        self.stream.system.rest();
      },
      | Route::TailAndError => self.stream.receive(0, Act::CancelWithoutCause),
      | Route::PartitionRefuses | Route::PartitionSkips | Route::PartitionToClosed => self.stream.send(Act::Give(1)),
      | Route::PartitionPendingLeaves => self.stream.receive(1, Act::CancelWithoutCause),
      | Route::ScanCompletes => self.stream.send(Act::Give(PLAIN)),
    }
  }

  /// What the neighbour that waits has heard.
  pub(crate) fn signal(&self) -> Signal {
    match (self.route, &self.collected) {
      | (Route::SeqUnread | Route::TailAndError, _) => Signal::Unheard,
      | (Route::ScanCompletes, _) => self.scanned(),
      | (_, None) => self.stream.signal(0),
      | (_, Some(collected)) => match collected.take_value() {
        | Some(Err(error)) => Signal::of(&error),
        | Some(Ok(values)) => panic!("the sink completed with {values:?}"),
        | None => Signal::Unheard,
      },
    }
  }
}

/// The part of the state of the spec that the replay reads from the values and from the neighbour of the stage.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  released: BTreeSet<Value>,
  panicked: BTreeSet<Value>,
  signal: Signal,
  met: usize,
}

/// A stage that holds the values of its route.
#[derive(Default)]
struct Releasing {
  holder: Option<Holder>,
  /// The releases that the spec has taken since the stage let go. Before that the whole journal counts.
  taken: Option<BTreeSet<Value>>,
  signal: Signal,
}

impl Releasing {
  const fn holder(&mut self) -> &mut Holder {
    self.holder.as_mut().expect("a run begins with a stage")
  }

  fn take(&mut self, value: Value) {
    self.taken.as_mut().expect("the stage has let go").insert(value);
  }
}

impl ReplayDriver for Releasing {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => {
        let holder = Holder::new(pick(step, "route"), &pick(step, "brittle"), Meeting::Counted);
        *self = Self { holder: Some(holder), ..Self::default() };
      },
      | "LetGo" => {
        self.holder().let_go();
        self.taken = Some(BTreeSet::new());
      },
      | "Release" | "ReleasePanics" => self.take(pick(step, "value")),
      | "Finish" => {
        self.signal = self.holder().signal();
        self.taken = None;
      },
      // The model has ended: the state is only compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let record = self.holder.as_ref().expect("a run begins with a stage").stream.journal.record();
    let counts = |value: &Value| self.taken.as_ref().is_none_or(|taken| taken.contains(value));
    Ok(Seen {
      released: record.released.iter().copied().filter(counts).collect(),
      panicked: record.panicked.iter().copied().filter(counts).collect(),
      signal: self.signal,
      met: record.met,
    })
  }
}

impl Driver for Releasing {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Releasing> for Seen {
  fn from_driver(driver: &Releasing) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn single_value_release_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Releasing::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn single_value_release_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, Releasing::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn single_value_release_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Releasing::default);
}

/// The mutants from the cached traces, which need no quint either.
#[test]
fn single_value_release_rejects_the_cached_mutants() {
  let divergences: Vec<_> = MUTANTS
    .iter()
    .map(|mutant| (mutant.name, mutant.diverges.split_once(' ').expect("the run and its divergence").1))
    .collect();
  assert_rejects_cached_run_mutants("single_value_release_contract/mutant", &divergences, Releasing::default);
}
