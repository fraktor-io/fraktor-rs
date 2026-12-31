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

//! Replays `specs/interface/user_value_release_contract.qnt`: ends a real publisher, materializer or island that holds
//! three values of the user, and compares what their destructors have seen with every release of the spec.

use std::{
  collections::BTreeSet,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
  thread,
};

use fraktor_stream_kernel::kernel::{
  attributes::SyncProcessingLimitAttribute,
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  traversal::Keep,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use super::{
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant,
  },
  user_value_release_test::{sends_to_itself, Bench, Quiet},
};

const SPEC: &str = "specs/interface/user_value_release_contract.qnt";
const CACHE: &str = "user_value_release_contract";

const RUNS: &[(&str, usize)] = &[
  ("aShutdownReleasesEveryRegisteredSubscriberTest", 6),
  ("aCompletionReleasesEveryFinishedSubscriberTest", 6),
  ("aShutdownReleasesEveryWaitingSubscriberTest", 6),
  ("aShutdownReleasesEveryRetainedPublisherTest", 6),
  ("aStopReleasesEveryUnhandledEventTest", 6),
  ("onePanicKeepsNoQuietValueTest", 6),
  ("onePanicKeepsNoLastStepTest", 6),
  ("quietValuesGoWithoutAPanicTest", 6),
];

const RELEASED: &str = "      released: s.seen.released.union(Set(value)),\n";
const PANICKED: &str = "      panicked: if (panics) s.seen.panicked.union(Set(value)) else s.seen.panicked,\n";
const TOLD: &str = "      told: if (tells(s.route)) VALUES else Set(),\n";
const NOT_MET: &str = "      ended: false,\n      met: 0,\n";
const ENDED: &str = "      ended: true,\n";

const MUTANTS: &[Mutant<'_>] = &[
  // What a dropped collection did before #3909: the first panic unwinds through the destructors of the others.
  Mutant {
    name: "BugTheCollectionIsDroppedInOneStep",
    run: "aShutdownReleasesEveryRegisteredSubscriberTest",
    edits: &[(
      NOT_MET,
      "      ended: false,\n      met: if (panics and s.seen.panicked != Set()) s.seen.met + 1 else s.seen.met,\n",
    )],
    violates: ("noTwoPanicsMeet", "releasePanics"),
    diverges: "aShutdownReleasesEveryRegisteredSubscriberTest step 3 ReleasePanics.met: expected 1, got 0",
  },
  Mutant {
    name: "BugTheFirstPanicStopsTheRelease",
    run: "onePanicKeepsNoQuietValueTest",
    edits: &[(
      RELEASED,
      "      released: if (s.seen.panicked == Set()) s.seen.released.union(Set(value)) else s.seen.released,\n",
    )],
    violates: ("aPanicKeepsNoOtherValue", "releasePanics"),
    diverges: r#"onePanicKeepsNoQuietValueTest step 3 Release.released: expected [{"tag":"Second"}], got [{"tag":"First"},{"tag":"Second"}]"#,
  },
  // What the end of an island did before #3909, and the materializer kept the island.
  Mutant {
    name: "BugAPanicKeepsTheLastStep",
    run: "onePanicKeepsNoLastStepTest",
    edits: &[(ENDED, "      ended: s.seen.panicked == Set(),\n")],
    violates: ("theOwnerTakesItsLastStep", "finish"),
    diverges: "onePanicKeepsNoLastStepTest step 5 Finish.ended: expected false, got true",
  },
  Mutant {
    name: "BugAPanicKeepsTheSignalsOfTheOthers",
    run: "aShutdownReleasesEveryWaitingSubscriberTest",
    edits: &[(TOLD, "      told: if (tells(s.route)) (if (s.brittle == Set()) VALUES else Set(First)) else Set(),\n")],
    violates: ("everySubscriberIsTold", "tearDown"),
    diverges: r#"aShutdownReleasesEveryWaitingSubscriberTest step 1 TearDown.told: expected [{"tag":"First"}], got [{"tag":"First"},{"tag":"Second"},{"tag":"Third"}]"#,
  },
  Mutant {
    name: "BugAPanicOfADestructorIsLost",
    run: "aStopReleasesEveryUnhandledEventTest",
    edits: &[(PANICKED, "      panicked: if (panics) s.seen.panicked else s.seen.panicked,\n")],
    violates: ("onlyBrittleValuesPanic", "releasePanics"),
    diverges: r#"aStopReleasesEveryUnhandledEventTest step 2 ReleasePanics.panicked: expected [], got [{"tag":"First"}]"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
enum Value {
  First,
  Second,
  Third,
}

const VALUES: [Value; 3] = [Value::First, Value::Second, Value::Third];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Route {
  Registered,
  Finished,
  Waiting,
  Retained,
  Unhandled,
}

/// The part of the state of the spec that the replay reads from the values and from the materializer.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  released: BTreeSet<Value>,
  panicked: BTreeSet<Value>,
  told: BTreeSet<Value>,
  ended: bool,
  met: usize,
}

/// A value of the user that writes down what happens to it.
struct Marked {
  value: Value,
  brittle: bool,
  journal: Arc<Mutex<Seen>>,
}

impl Drop for Marked {
  /// A panic while another one unwinds would end the process, so it is counted instead.
  fn drop(&mut self) {
    let meets = self.brittle && thread::panicking();
    {
      let mut journal = self.journal.lock().unwrap();
      journal.released.insert(self.value);
      journal.met += usize::from(meets);
      if self.brittle {
        journal.panicked.insert(self.value);
      }
    }
    assert!(!self.brittle || meets, "the destructor of {:?}", self.value);
  }
}

impl Marked {
  fn hear(&self) {
    self.journal.lock().unwrap().told.insert(self.value);
  }
}

impl Subscriber<u32> for Marked {
  fn on_subscribe(&self, _: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _: u32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _: StreamError) -> Result<(), StreamError> {
    self.hear();
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.hear();
    Ok(())
  }
}

impl Publisher<u32> for Marked {
  fn subscribe(&self, _: Arc<dyn Subscriber<u32>>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// Ends the owner of the values.
type End = Box<dyn FnOnce(&mut Bench)>;

/// An owner that holds the three values.
struct Releasing {
  bench: Bench,
  end: Option<End>,
  journal: Arc<Mutex<Seen>>,
  /// The releases that the spec has taken since the owner ended. Before and after that the whole journal counts.
  taken: Option<BTreeSet<Value>>,
  escaped: bool,
  over: bool,
}

impl Releasing {
  fn new(route: Route, brittle: &BTreeSet<Value>) -> Self {
    let journal = Arc::new(Mutex::new(Seen::default()));
    let marked = VALUES.map(|value| Marked { value, brittle: brittle.contains(&value), journal: journal.clone() });
    let mut bench = match route {
      | Route::Unhandled => Bench::with_limit(1),
      | _ => Bench::with_limit(SyncProcessingLimitAttribute::DEFAULT_LIMIT),
    };
    let end = hold(route, marked, &mut bench);
    Self { bench, end: Some(end), journal, taken: None, escaped: false, over: false }
  }

  fn tear_down(&mut self) {
    let end = self.end.take().expect("the owner ends once");
    let bench = &mut self.bench;
    self.escaped = catch_unwind(AssertUnwindSafe(|| end(bench))).is_err();
    self.taken = Some(BTreeSet::new());
  }

  fn take(&mut self, value: Value) {
    self.taken.as_mut().expect("the owner has ended").insert(value);
  }
}

/// Gives the values to the owner of the route, and returns what ends it.
fn hold(route: Route, values: [Marked; 3], bench: &mut Bench) -> End {
  let never = |bench: &Bench| Source::<u32, _>::never().run_with(&Sink::as_publisher(true), &bench.materializer);
  match route {
    | Route::Registered => {
      let publisher = never(bench).expect("the stream runs");
      for value in values {
        publisher.subscribe(Arc::new(value)).expect("subscribe");
      }
      bench.settle();
    },
    | Route::Waiting => {
      let publisher = never(bench).expect("the stream runs");
      bench.settle();
      for value in values {
        publisher.subscribe(Arc::new(value)).expect("subscribe");
      }
    },
    | Route::Finished => {
      let (end, publisher) = Source::<u32, _>::maybe()
        .to_mat(Sink::as_publisher(true), Keep::both)
        .run(&bench.materializer)
        .expect("the stream runs");
      for value in values {
        publisher.subscribe(Arc::new(value)).expect("subscribe");
      }
      bench.settle();
      return Box::new(move |bench| {
        assert!(end.try_success(None), "the source ends");
        bench.settle();
      });
    },
    | Route::Retained => {
      for value in values {
        Source::from_publisher(Arc::new(value))
          .run_with(&Sink::from_subscriber(Arc::new(Quiet::new())), &bench.materializer)
          .expect("the stream runs");
      }
    },
    | Route::Unhandled => {
      let (logic, send) = sends_to_itself(values.into());
      let island = bench.host(logic);
      send.invoke(false);
      assert!(bench.turns.step(), "the stage sends the events");
      // The actor stops alone. The shutdown of the materializer would forget the island in any case.
      return Box::new(move |bench| {
        bench.system.stop(&island);
        bench.settle();
      });
    },
  }
  Box::new(Bench::shut_down)
}

impl ReplayDriver for Releasing {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => *self = Self::new(pick(step, "route"), &pick(step, "brittle")),
      | "TearDown" => self.tear_down(),
      | "Release" | "ReleasePanics" => self.take(pick(step, "value")),
      | "Finish" => {
        self.taken = None;
        self.over = true;
      },
      // The model has ended: the state is only compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let mut seen = self.journal.lock().unwrap().clone();
    if let Some(taken) = &self.taken {
      seen.released.retain(|value| taken.contains(value));
      seen.panicked.retain(|value| taken.contains(value));
    }
    seen.ended = self.over && !self.escaped && self.bench.materializer.retained_count() == 0;
    Ok(seen)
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

/// The first action builds the owner of the run.
fn nothing_held() -> Releasing {
  Releasing::new(Route::Registered, &BTreeSet::new())
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn user_value_release_replays_the_runs() {
  replay_mbt(SPEC, RUNS, nothing_held);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn user_value_release_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, nothing_held);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn user_value_release_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, nothing_held);
}

/// The mutants from the cached traces, which need no quint either.
#[test]
fn user_value_release_rejects_the_cached_mutants() {
  let divergences: Vec<_> = MUTANTS
    .iter()
    .map(|mutant| (mutant.name, mutant.diverges.split_once(' ').expect("the run and its divergence").1))
    .collect();
  assert_rejects_cached_run_mutants("user_value_release_contract/mutant", &divergences, nothing_held);
}
