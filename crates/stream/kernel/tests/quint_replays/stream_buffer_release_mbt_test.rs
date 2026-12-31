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

//! Replays `specs/interface/stream_buffer_release_contract.qnt`: lets a real stage or boundary go of a buffer with
//! three values of the user. The destructors and the receiver of the last signal write a journal while that happens, and
//! each step of the spec is compared with the next entry of it.

use std::{
  collections::BTreeSet,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_stream_kernel::kernel::{
  boundary::{BatchingActorInputBoundary, Subscription},
  error::StreamError,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use super::{
  buffer_owner::{fill, End, Owner, Upstream},
  marked_value::{Event, Journal, Marked, Meeting, Value},
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant,
  },
};

const SPEC: &str = "specs/interface/stream_buffer_release_contract.qnt";
const CACHE: &str = "stream_buffer_release_contract";

const RUNS: &[(&str, usize)] = &[
  ("aCancelReleasesEveryBatchedElementTest", 6),
  ("aCancelReleasesAnElementItsSubscriberAndItsHookTest", 6),
  ("aCancelReleasesEveryPrefetchedElementTest", 6),
  ("anOverflowReleasesEveryElementOfABoundedBufferTest", 6),
  ("anOverflowReleasesEveryElementOfAFixedBufferTest", 6),
  ("anOverflowReleasesEveryMessageTest", 6),
  ("aCancelReleasesEveryOfferedElementTest", 6),
  ("aFailureReleasesEveryQueuedElementTest", 6),
  ("aFailureReleasesEveryPendingElementTest", 6),
  ("aFailureReleasesTheWholeRingTest", 6),
  ("aFailureReleasesTheLastElementsTest", 6),
  ("aFailureReleasesTheOpenWindowTest", 6),
  ("aCancelReleasesTheElementOfEveryInnerSourceTest", 6),
  ("aFailureReleasesTheKeyOfEverySubstreamTest", 6),
  ("onePanicKeepsNoQuietElementTest", 6),
  ("onePanicKeepsNoLastSignalTest", 6),
  ("quietElementsGoWithoutAPanicTest", 6),
];

const RELEASED: &str = "      released: s.seen.released.union(Set(value)),\n";
const PANICKED: &str = "      panicked: if (panics) s.seen.panicked.union(Set(value)) else s.seen.panicked,\n";
const NOT_MET: &str = "      ended: false,\n      met: 0,\n";
const ENDED: &str = "      ended: true,\n";

const MUTANTS: &[Mutant<'_>] = &[
  // What a cleared buffer did before #3923: the first panic unwinds through the destructors of the others.
  Mutant {
    name: "BugBulkDrop",
    run: "aCancelReleasesEveryBatchedElementTest",
    edits: &[(
      NOT_MET,
      "      ended: false,\n      met: if (panics and s.seen.panicked != Set()) s.seen.met + 1 else s.seen.met,\n",
    )],
    violates: ("noTwoPanicsMeet", "releasePanics"),
    diverges: "aCancelReleasesEveryBatchedElementTest step 3 ReleasePanics.met: expected 1, got 0",
  },
  Mutant {
    name: "BugStopAfterFirstPanic",
    run: "onePanicKeepsNoQuietElementTest",
    edits: &[(
      RELEASED,
      "      released: if (s.seen.panicked == Set()) s.seen.released.union(Set(value)) else s.seen.released,\n",
    )],
    violates: ("aPanicKeepsNoOtherElement", "releasePanics"),
    diverges: r#"onePanicKeepsNoQuietElementTest step 4 Release.released: expected [{"tag":"First"},{"tag":"Second"}], got [{"tag":"First"},{"tag":"Second"},{"tag":"Third"}]"#,
  },
  // What a source queue did before #3923 with one such element: `watchCompletion` failed in place of completing.
  Mutant {
    name: "BugAPanicKeepsTheLastSignal",
    run: "onePanicKeepsNoLastSignalTest",
    edits: &[(ENDED, "      ended: s.seen.panicked == Set(),\n")],
    violates: ("theOwnerGivesItsLastSignal", "finish"),
    diverges: "onePanicKeepsNoLastSignalTest step 5 Finish.ended: expected false, got true",
  },
  Mutant {
    name: "BugTheSignalComesBeforeTheRest",
    run: "aFailureReleasesEveryQueuedElementTest",
    edits: &[(NOT_MET, "      ended: true,\n      met: 0,\n")],
    violates: ("theOwnerGivesItsLastSignal", "releasePanics"),
    diverges: "aFailureReleasesEveryQueuedElementTest step 2 ReleasePanics.ended: expected true, got false",
  },
  Mutant {
    name: "BugAPanicOfADestructorIsLost",
    run: "aFailureReleasesEveryPendingElementTest",
    edits: &[(PANICKED, "      panicked: if (panics) s.seen.panicked else s.seen.panicked,\n")],
    violates: ("onlyBrittleElementsPanic", "releasePanics"),
    diverges: r#"aFailureReleasesEveryPendingElementTest step 2 ReleasePanics.panicked: expected [], got [{"tag":"First"}]"#,
  },
];

/// The part of the state of the spec that the replay reads from the elements and their owner.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Default)]
struct Seen {
  released: BTreeSet<Value>,
  panicked: BTreeSet<Value>,
  ended: bool,
  met: usize,
}

type Fill = fn(Owner, [Marked; 3], &Journal) -> End;

/// An owner that holds the three elements, and what the replay has read of the journal so far.
struct Releasing {
  fill: Fill,
  end: Option<End>,
  /// The last signal was the right one, and no panic left the owner.
  went_well: bool,
  journal: Journal,
  read: usize,
  seen: Seen,
}

impl Releasing {
  fn new(fill: Fill, route: Owner, brittle: &BTreeSet<Value>) -> Self {
    let journal = Journal::default();
    let end = fill(route, Marked::three(brittle, Meeting::Counted, &journal), &journal);
    Self { fill, end: Some(end), went_well: false, journal, read: 0, seen: Seen::default() }
  }

  /// Runs the whole cleanup. Its events stay in the journal, in the order in which they happened.
  fn let_go(&mut self) {
    assert_eq!(self.journal.events(), [], "the owner did not hold everything");
    let end = self.end.take().expect("the owner lets go once");
    let failure = StreamError::from_message("the stream fails");
    self.went_well = catch_unwind(AssertUnwindSafe(|| end(&failure))).unwrap_or(false);
  }

  /// Reads the next thing that has really happened, whatever the spec expects there.
  fn read_next(&mut self) {
    let Some(event) = self.journal.events().get(self.read).copied() else {
      return;
    };
    self.read += 1;
    match event {
      | Event::Released { value, panicked, met } => {
        self.seen.released.insert(value);
        self.seen.panicked.extend(panicked.then_some(value));
        self.seen.met += usize::from(met);
      },
      | Event::Signalled => self.seen.ended = true,
    }
  }
}

impl ReplayDriver for Releasing {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => *self = Self::new(self.fill, pick(step, "route"), &pick(step, "brittle")),
      | "LetGo" => self.let_go(),
      | "Release" | "ReleasePanics" => self.read_next(),
      | "Finish" => {
        self.read_next();
        assert_eq!(self.read, self.journal.events().len(), "nothing follows the last signal");
        assert_eq!(self.seen.ended, self.went_well, "a wrong signal, or a panic that left the owner");
      },
      // The model has ended: the state is only compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen.clone())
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

/// The first action fills the owner of the run.
fn nothing_held() -> Releasing {
  Releasing::new(fill, Owner::InputBoundary, &BTreeSet::new())
}

/// A broken owner: it cancels its upstream, and only then lets go of a real boundary with the elements.
fn signals_first(_: Owner, values: [Marked; 3], journal: &Journal) -> End {
  let mut boundary = BatchingActorInputBoundary::try_new(4).expect("a power of two");
  let upstream = Arc::new(Upstream::new(journal));
  boundary.receive_subscribe(upstream.clone());
  values.into_iter().for_each(|value| boundary.receive_next(value).expect("room"));
  Box::new(move |_| {
    let cancelled = upstream.cancel().is_ok();
    drop(boundary);
    cancelled
  })
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stream_buffer_release_replays_the_runs() {
  replay_mbt(SPEC, RUNS, nothing_held);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn stream_buffer_release_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, nothing_held);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stream_buffer_release_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, nothing_held);
}

/// The mutants from the cached traces, which need no quint either.
#[test]
fn stream_buffer_release_rejects_the_cached_mutants() {
  let divergences: Vec<_> = MUTANTS
    .iter()
    .map(|mutant| (mutant.name, mutant.diverges.split_once(' ').expect("the run and its divergence").1))
    .collect();
  assert_rejects_cached_run_mutants("stream_buffer_release_contract/mutant", &divergences, nothing_held);
}

/// The replay reads the order in which things have really happened: a signal in front of the releases is seen at once.
#[test]
fn stream_buffer_release_rejects_an_owner_that_signals_first() {
  let divergences = [
    ("aCancelReleasesEveryPrefetchedElementTest", "step 2 ReleasePanics.ended: expected false, got true"),
    ("quietElementsGoWithoutAPanicTest", "step 2 Release.ended: expected false, got true"),
  ];
  let broken = || Releasing::new(signals_first, Owner::InputBoundary, &BTreeSet::new());
  assert_rejects_cached_run_mutants(CACHE, &divergences, broken);
}
