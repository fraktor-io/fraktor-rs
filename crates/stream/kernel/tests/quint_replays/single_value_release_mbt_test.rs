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

//! Replays `specs/interface/single_value_release_contract.qnt`: makes every real stage of a route let go of the
//! values of the user that it holds, and compares what their destructors and the neighbour of the stage have seen with
//! every step of the spec.

use std::collections::BTreeSet;

use fraktor_stream_kernel::kernel::error::{AbruptStageTerminationError, AbruptTerminationError, StreamError};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use super::{
  brittle_value::{Meeting, Value, DESTRUCTOR},
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant,
  },
  releasing_stages::Holder,
  single_value_stages::FAILURE,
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
  ("aStageAsksAgainWithoutItsValueTest", 4),
  ("aStageAsksAgainAfterAFailureTest", 5),
  ("aStagePassesAFailureOnWithoutItsValueTest", 4),
  ("aStagePassesACancellationOnWithoutItsValueTest", 4),
  ("aStageTellsOfTheShutdownWithoutItsValueTest", 4),
  ("aStagePassesAnElementOnWithoutTheLastOneTest", 4),
  ("aRetryPassesItsSecondResultOnTest", 6),
  ("aStageLetsGoOfAValueThatNobodyWaitsForTest", 4),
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
  // What the other stages did before #3935, one mutant for each route. The replay moves every stage of the route.
  Mutant {
    name: "BugAPanicFailsAStageThatAsksAgain",
    run: "aStageAsksAgainWithoutItsValueTest",
    edits: &[(
      SIGNAL,
      "      signal: if (s.route == AsksAgain and s.seen.panicked != Set()) Panic else nextSignal(s.route),\n",
    )],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aStageAsksAgainWithoutItsValueTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Demand"}"#,
  },
  Mutant {
    name: "BugThePanicOfAFailureFailsAStageThatResumes",
    run: "aStageAsksAgainAfterAFailureTest",
    edits: &[(
      SIGNAL,
      "      signal: if (s.route == AsksAfterFailure and s.seen.panicked.contains(Second)) Panic else nextSignal(s.route),\n",
    )],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aStageAsksAgainAfterAFailureTest step 4 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Demand"}"#,
  },
  Mutant {
    name: "BugAPanicTakesThePlaceOfAFailure",
    run: "aStagePassesAFailureOnWithoutItsValueTest",
    edits: &[(
      SIGNAL,
      "      signal: if (s.route == FailsWithValue and s.seen.panicked != Set()) Panic else nextSignal(s.route),\n",
    )],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aStagePassesAFailureOnWithoutItsValueTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Failure"}"#,
  },
  Mutant {
    name: "BugAPanicTakesThePlaceOfACancellation",
    run: "aStagePassesACancellationOnWithoutItsValueTest",
    edits: &[(
      SIGNAL,
      "      signal: if (s.route == LeavesWithValue and s.seen.panicked != Set()) Panic else nextSignal(s.route),\n",
    )],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aStagePassesACancellationOnWithoutItsValueTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Cancellation"}"#,
  },
  Mutant {
    name: "BugAPanicTakesThePlaceOfTheShutdown",
    run: "aStageTellsOfTheShutdownWithoutItsValueTest",
    edits: &[(
      SIGNAL,
      "      signal: if (s.route == StopsWithValue and s.seen.panicked != Set()) Panic else nextSignal(s.route),\n",
    )],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aStageTellsOfTheShutdownWithoutItsValueTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"AbruptEnd"}"#,
  },
  Mutant {
    name: "BugAPanicTakesThePlaceOfAnElement",
    run: "aStagePassesAnElementOnWithoutTheLastOneTest",
    edits: &[(
      SIGNAL,
      "      signal: if (s.route == PassesOn and s.seen.panicked != Set()) Panic else nextSignal(s.route),\n",
    )],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aStagePassesAnElementOnWithoutTheLastOneTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Element"}"#,
  },
  Mutant {
    name: "BugAPanicEndsTheRetry",
    run: "aRetryPassesItsSecondResultOnTest",
    edits: &[(
      SIGNAL,
      "      signal: if (s.route == Retries and s.seen.panicked != Set()) Panic else nextSignal(s.route),\n",
    )],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aRetryPassesItsSecondResultOnTest step 5 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Element"}"#,
  },
  Mutant {
    name: "BugAPanicReachesTheCaller",
    run: "aStageLetsGoOfAValueThatNobodyWaitsForTest",
    edits: &[(
      SIGNAL,
      "      signal: if (s.route == NobodyWaits and s.seen.panicked != Set()) Panic else nextSignal(s.route),\n",
    )],
    violates: ("aPanicReplacesNoSignal", "finish"),
    diverges: r#"aStageLetsGoOfAValueThatNobodyWaitsForTest step 3 Finish.signal: expected {"tag":"Panic"}, got {"tag":"Unheard"}"#,
  },
  Mutant {
    name: "BugAPanicOfADestructorIsLost",
    run: "aPartitionPassesTheFailureOfItsFunctionOnTest",
    edits: &[(PANICKED, "      panicked: if (panics) s.seen.panicked else s.seen.panicked,\n")],
    violates: ("onlyBrittleValuesPanic", "releasePanics"),
    diverges: r#"aPartitionPassesTheFailureOfItsFunctionOnTest step 2 ReleasePanics.panicked: expected [], got [{"tag":"First"}]"#,
  },
];

/// The failures that a stage makes itself.
const OWN_FAILURES: [&str; 5] = [
  "CannotPushWithoutPull",
  "Input buffer overrun across async island boundary",
  "Maximum throttle throughput exceeded.",
  "inner flow emitted unexpected element",
  "onNext was signaled from upstream without demand",
];

/// The signal that a neighbour of the stage gets when the stage lets go of its values.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Signal {
  /// Nobody waits for one.
  #[default]
  Unheard,
  Failure,
  AbruptEnd,
  Cancellation,
  Demand,
  Element,
  /// The panic of a destructor, in place of the signal.
  Panic,
}

impl Signal {
  /// What `error` says to the one that got it.
  pub(crate) fn of(error: &StreamError) -> Self {
    let text = error.to_string();
    if text.contains(DESTRUCTOR) {
      Self::Panic
    } else if error.downcast_ref::<AbruptStageTerminationError>().is_some()
      || error.downcast_ref::<AbruptTerminationError>().is_some()
    {
      Self::AbruptEnd
    } else if text.contains(FAILURE) || OWN_FAILURES.iter().any(|own| text.contains(own)) {
      Self::Failure
    } else {
      panic!("nobody expects the error {text}")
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

/// Every stage that takes the route of the run. All of them do each step.
#[derive(Default)]
struct Releasing {
  holders: Vec<(Holder, Signal)>,
  /// The releases that the spec has taken since the stages let go. Before that the whole journal counts.
  taken: Option<BTreeSet<Value>>,
  finished: bool,
}

impl Releasing {
  fn take(&mut self, value: Value) {
    self.taken.as_mut().expect("the stages have let go").insert(value);
  }

  fn seen(&self, holder: &Holder, signal: Signal) -> Seen {
    let record = holder.stream.journal.record();
    let counts = |value: &Value| self.taken.as_ref().is_none_or(|taken| taken.contains(value));
    Seen {
      released: record.released.iter().copied().filter(counts).collect(),
      panicked: record.panicked.iter().copied().filter(counts).collect(),
      signal: if self.finished { signal } else { Signal::Unheard },
      met: record.met,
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
      | "Begin" => {
        let holders = Holder::all(pick(step, "route"), &pick(step, "brittle"), Meeting::Counted);
        let holders = holders.into_iter().map(|holder| (holder, Signal::Unheard)).collect();
        *self = Self { holders, ..Self::default() };
      },
      | "LetGo" => {
        for (holder, signal) in &mut self.holders {
          *signal = holder.let_go();
        }
        self.taken = Some(BTreeSet::new());
      },
      | "Release" | "ReleasePanics" => self.take(pick(step, "value")),
      | "Finish" => (self.finished, self.taken) = (true, None),
      // The model has ended: the state is only compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    Ok(())
  }

  /// What the stages have seen. The replay compares it with the spec, so a stage that differs from the others
  /// fails here with its name.
  fn observe_state(&self) -> QuintResult<Self::State> {
    let mut seen = self.holders.iter().map(|(holder, signal)| (holder.name, self.seen(holder, *signal)));
    let (first, common) = seen.next().expect("a stage takes the route");
    for (name, other) in seen {
      assert_eq!(other, common, "{name} differs from {first}");
    }
    Ok(common)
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
