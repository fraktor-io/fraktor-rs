// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Replays the walks of `async_time_probe_contract.qnt` on real [`AsyncTimeProbe`]s (#1267).
//!
//! At the end of a walk the probe must still have exactly the signals that the spec has left in it.
//!
//! [`AsyncTimeProbe`]: fraktor_stream_testkit::testkit::async_time::AsyncTimeProbe

use std::{collections::BTreeSet, path::Path, time::Duration};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayMode};
use serde::Deserialize;

use crate::{
  async_time::{
    probe::{Named, Scene, Seen, Setup, Signal, Verdict},
    walk::{replay, Expected, Recorder, Taken, Walks},
  },
  mbt_support_test::{run_mbt, QuintRun},
};

const SPEC: &str = "specs/interface/async_time_probe_contract.qnt";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Phase {
  Running,
  Completed,
  Failed,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Timer {
  NoTimer,
  DueIn(u64),
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Config {
  operators: usize,
}

/// The counters of the signals that arrived and that the test took.
#[derive(Clone, Copy, Debug, Deserialize)]
struct Counters {
  arrived: i32,
  taken: i32,
}

/// What the spec has after a step.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Promised {
  setup: Setup,
  config: Config,
  phase: Phase,
  end_taken: bool,
  cancel_heard: bool,
  elapsed: u64,
  timer: Timer,
  verdict: Verdict,
  seen: Counters,
}

impl Expected for Promised {
  fn setup(&self) -> Setup {
    self.setup
  }

  fn taken(&self) -> i32 {
    self.seen.taken
  }

  fn compared(&self, scene: &mut Scene) -> (Vec<Named>, Vec<Named>) {
    let spec = Seen {
      verdict: self.verdict,
      elapsed: Duration::from_secs(self.elapsed),
      cancellation: self.cancel_heard.then_some(None),
      completed: self.phase != Phase::Running,
      timer: match self.timer {
        | Timer::NoTimer => None,
        | Timer::DueIn(seconds) => Some(Duration::from_secs(seconds)),
      },
      operators: self.config.operators,
    };
    (spec.values(), scene.seen().values())
  }

  fn leftover(&self, scene: &mut Scene) -> (Vec<Named>, Vec<Named>) {
    let signal = match self.phase {
      | Phase::Completed if !self.end_taken => Verdict::Got(Signal::Completion),
      | Phase::Failed if !self.end_taken => Verdict::Got(Signal::Failure),
      | _ => Verdict::GotNothing,
    };
    let elements: Vec<i32> = (self.seen.taken + 1..=self.seen.arrived).collect();
    let named = |left: (Vec<i32>, Verdict)| vec![("signals", format!("{left:?}"))];
    (named((elements, signal)), named(scene.leftover()))
  }
}

/// The walks that `run` describes, from the ITF cache or from the Quint CLI.
fn walks(mode: ReplayMode, run: &QuintRun<'_>) -> Vec<Vec<Taken<Promised>>> {
  let walks = Walks::default();
  let recorder = || Recorder { walks: walks.clone() };
  let outcome = match mode {
    | ReplayMode::Cache => ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), run.entry, recorder()),
    | ReplayMode::Live => run_mbt(SPEC, run, recorder),
  };
  outcome.unwrap_or_else(|error| panic!("the walks of `{}` cannot be read: {error:#}", run.step));
  walks.take()
}

/// The steps with what they gave to the test. An element, a number of elements and a signal count by their kind.
fn outcomes(walks: &[Vec<Taken<Promised>>]) -> BTreeSet<(&str, &'static str)> {
  let kind = |verdict| match verdict {
    | Verdict::NotAsked => "-",
    | Verdict::Got(Signal::Element(_)) => "element",
    | Verdict::Got(Signal::Completion) => "completion",
    | Verdict::Got(Signal::Failure) => "failure",
    | Verdict::GotNothing | Verdict::Collected(0) => "nothing",
    | Verdict::Collected(_) => "elements",
    | Verdict::Passed => "passed",
    | Verdict::Refused => "refused",
  };
  walks.iter().flatten().map(|taken| (taken.action.as_str(), kind(taken.expected().verdict))).collect()
}

/// Every call of the spec, with everything that it can give.
fn every_outcome() -> BTreeSet<(&'static str, &'static str)> {
  let calls: [(&[&str], &[&str]); 5] = [
    (&["init", "request", "sendComplete", "sendError", "cancel", "invoke", "advance", "advanceInSteps"], &["-"]),
    (&["sendNext"], &["passed"]),
    (
      &[
        "advanceToNextTimer",
        "expectNext",
        "requestNext",
        "expectNextN",
        "expectComplete",
        "expectError",
        "expectNoMessage",
      ],
      &["passed", "refused"],
    ),
    (&["nextSignal", "nextSignalWithin"], &["element", "completion", "failure", "nothing"]),
    (&["receiveWithin", "receivedElements"], &["elements", "nothing"]),
  ];
  let outcomes = |(calls, kinds): (&'static [&'static str], &'static [&'static str])| {
    calls.iter().flat_map(move |call| kinds.iter().map(move |kind| (*call, *kind)))
  };
  calls.into_iter().flat_map(outcomes).collect()
}

fn assert_matches_the_spec(mode: ReplayMode) {
  let entry = "async_time_probe_contract/init";
  let walks = walks(mode, &QuintRun { entry, step: "step", seed: "0x3e9", max_samples: 70, max_steps: 12 });
  let divergences = replay(&walks);
  assert!(divergences.is_empty(), "the probes diverge at {divergences:?}");
  assert_eq!(outcomes(&walks), every_outcome(), "the walks see everything that a call can give");
  let ends = walks.iter().map(|walk| walk.last().expect("a walk has steps").expected());
  let delivering: BTreeSet<String> =
    ends.filter(|end| end.seen.taken > 0).map(|end| format!("{:?}", end.setup)).collect();
  assert_eq!(delivering.len(), 7, "each stream delivers an element, not only {delivering:?}");
}

/// A publisher probe that has completed does not hear of a cancellation, also while its element still waits. An
/// open publisher probe and a list do.
fn assert_cancels_behind_a_completion(mode: ReplayMode) {
  let step = "cancelBehindCompletionStep";
  let entry = "async_time_probe_contract/cancelBehindCompletionStep";
  let walks = walks(mode, &QuintRun { entry, step, seed: "0x3e9", max_samples: 30, max_steps: 4 });
  let divergences = replay(&walks);
  assert!(divergences.is_empty(), "the probes diverge at {divergences:?}");
  let taken: BTreeSet<(String, Vec<&str>)> = walks
    .iter()
    .map(|walk| (format!("{:?}", walk[0].expected().setup), walk.iter().map(|taken| taken.action.as_str()).collect()))
    .collect();
  let publisher = ["ManualProbe", "SmallBuffer", "LateStart", "ManualVia"];
  let list = ["ListOnly", "FailingList", "ListVia"];
  let behind_completion = publisher.map(|setup| (setup, ["init", "sendNext", "sendComplete", "cancel", "cancel"]));
  let at_once = list.map(|setup| (setup, ["init", "cancel", "cancel", "cancel", "cancel"]));
  let every = behind_completion.into_iter().chain(at_once).map(|(setup, calls)| (setup.to_owned(), calls.to_vec()));
  assert_eq!(taken, every.collect(), "each stream is cancelled");
}

/// Each broken rule must part from the probe at its own action, and only in the value that it breaks.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let mutants = [
    ("mutantMissTimer", "verdict: expected GotNothing, got Got(Element(1))", 3),
    ("mutantCloseWindow", "verdict: expected Refused, got Passed", 3),
    ("mutantForgiveFailure", "verdict: expected Passed, got Refused", 5),
    ("mutantOvertake", "completed: expected true, got false", 2),
    ("mutantLoseCancel", "cancellation: expected None, got Some(None)", 1),
    ("mutantPushUnasked", "verdict: expected Collected(1), got Collected(0)", 1),
  ];
  for (mutant, difference, first_step) in mutants {
    let step = format!("{mutant}Step");
    let entry = format!("async_time_probe_contract/{step}");
    let run = QuintRun { entry: &entry, step: &step, seed: "0x1267", max_samples: 30, max_steps: 12 };
    let divergences = replay(&walks(mode, &run));
    let places: Vec<_> = divergences.keys().cloned().collect();
    let expected = [(mutant.to_owned(), vec![difference.to_owned()])];
    assert_eq!(places, expected, "`{mutant}` must diverge at its own action in this value alone");
    let first = divergences.values().flatten().min();
    assert_eq!(first, Some(&first_step), "`{mutant}` must first diverge at step {first_step}");
  }
}

fn mode_from_env() -> ReplayMode {
  ReplayMode::from_env().expect("a valid FRAKTOR_MBT_MODE")
}

#[test]
fn async_time_probe_matches_cached_walks() {
  assert_matches_the_spec(ReplayMode::Cache);
}

#[test]
fn async_time_probe_hears_no_cancellation_behind_a_cached_completion() {
  assert_cancels_behind_a_completion(ReplayMode::Cache);
}

#[test]
fn async_time_probe_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn async_time_probe_matches_quint_spec() {
  assert_matches_the_spec(mode_from_env());
  assert_cancels_behind_a_completion(mode_from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn async_time_probe_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_from_env());
}
