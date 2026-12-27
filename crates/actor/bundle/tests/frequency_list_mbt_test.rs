// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the frequency list traces on the real frequency list.

use core::{
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};
use std::{
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::collections::frequency_list::FrequencyList;
use fraktor_actor_port::Clock;
use itf::from_str;
use serde::Deserialize;

mod support {
  mod frequency_list_properties;
  mod split_mix64;
}

type Key = u64;
const KEYS: [Key; 8] = [1, 2, 3, 4, 5, 6, 7, 8];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
  Tick(u64),
  Update(Key),
  Remove(Key),
  Least(usize, Option<Key>),
  Most(usize, Option<Key>),
  Oldest(usize),
  Newest(usize),
  Outside(u64),
  Within(u64),
}

impl Operation {
  fn requires_clock(self) -> bool {
    matches!(self, Self::Oldest(_) | Self::Newest(_) | Self::Outside(_) | Self::Within(_))
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Observation {
  frequency: Vec<Key>,
  reverse_frequency: Vec<Key>,
  oldest_first: Vec<Key>,
  newest_first: Vec<Key>,
  members: Vec<Key>,
  len: usize,
  empty: bool,
  removed: Vec<Key>,
  unsupported: bool,
}

#[derive(Default)]
struct TestClock(AtomicU64);

impl Clock for TestClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(Ordering::Relaxed))
  }
}

struct Driver {
  list: FrequencyList<Key>,
  clock: Arc<TestClock>,
  track_recency: bool,
}

impl Driver {
  fn new(aging: bool, track_recency: bool) -> Self {
    let clock = Arc::new(TestClock::default());
    let list = if track_recency { FrequencyList::new(aging, Some(clock.clone())) } else { FrequencyList::empty(aging) };
    Self { list, clock, track_recency }
  }

  fn contains(&self, key: Key) -> bool {
    self.list.contains(&key)
  }

  fn apply(&mut self, operation: Operation) -> Observation {
    if !self.track_recency && operation.requires_clock() {
      return match catch_unwind(AssertUnwindSafe(|| self.execute(operation))) {
        | Ok(removed) => self.observe(removed, false),
        | Err(error) => {
          let message =
            error.downcast_ref::<&str>().copied().or_else(|| error.downcast_ref::<String>().map(String::as_str));
          if message != Some("overall recency is not enabled") {
            resume_unwind(error);
          }
          self.observe(Vec::new(), true)
        },
      };
    }
    let removed = self.execute(operation);
    self.observe(removed, false)
  }

  fn execute(&mut self, operation: Operation) -> Vec<Key> {
    match operation {
      | Operation::Tick(amount) => {
        self.clock.0.fetch_add(amount, Ordering::Relaxed);
      },
      | Operation::Update(key) => {
        self.list.update(key);
      },
      | Operation::Remove(key) => {
        self.list.remove(key);
      },
      | Operation::Least(n, None) => return self.list.remove_least_frequent(n),
      | Operation::Least(n, Some(skip)) => return self.list.remove_least_frequent_skipping(n, &skip),
      | Operation::Most(n, None) => return self.list.remove_most_frequent(n),
      | Operation::Most(n, Some(skip)) => return self.list.remove_most_frequent_skipping(n, &skip),
      | Operation::Oldest(n) => return self.list.remove_overall_least_recent(n),
      | Operation::Newest(n) => return self.list.remove_overall_most_recent(n),
      | Operation::Outside(window) => {
        return self.list.remove_overall_least_recent_outside(Duration::from_secs(window))
      },
      | Operation::Within(window) => return self.list.remove_overall_most_recent_within(Duration::from_secs(window)),
    }
    Vec::new()
  }

  fn observe(&self, removed: Vec<Key>, unsupported: bool) -> Observation {
    // One extra value makes an overlong traversal differ even if its prefix is correct.
    let limit = KEYS.len() + 1;
    Observation {
      frequency: self.list.least_to_most_frequent().take(limit).copied().collect(),
      reverse_frequency: self.list.most_to_least_frequent().take(limit).copied().collect(),
      oldest_first: self.list.overall_least_to_most_recent().take(limit).copied().collect(),
      newest_first: self.list.overall_most_to_least_recent().take(limit).copied().collect(),
      members: KEYS.into_iter().filter(|&key| self.contains(key)).collect(),
      len: self.list.len(),
      empty: self.list.is_empty(),
      removed,
      unsupported,
    }
  }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  s: Observation,
}

#[derive(Debug)]
struct Mismatch {
  index: usize,
  action: String,
  expected: Observation,
  actual: Observation,
}

fn start(action: &str) -> Driver {
  match action {
    | "start(false, false)" => Driver::new(false, false),
    | "start(false, true)" => Driver::new(false, true),
    | "start(true, false)" => Driver::new(true, false),
    | "start(true, true)" => Driver::new(true, true),
    | other => panic!("expected a list constructor, got {other}"),
  }
}

fn operation(action: &str) -> Operation {
  if action == "tick" {
    return Operation::Tick(1);
  }
  let (name, args) = action.split_once('(').expect("action with arguments");
  let args = args.strip_suffix(')').expect("closing parenthesis");
  let args: Vec<u64> = args.split(',').map(|arg| arg.trim().parse().expect("numeric action argument")).collect();
  let count = |n| usize::try_from(n).expect("eviction count fits usize");
  let skip = |key| (key != 0).then_some(key);
  match (name, args.as_slice()) {
    | ("update", [key]) => Operation::Update(*key),
    | ("remove", [key]) => Operation::Remove(*key),
    | ("least", [n, key]) => Operation::Least(count(*n), skip(*key)),
    | ("most", [n, key]) => Operation::Most(count(*n), skip(*key)),
    | ("oldest", [n]) => Operation::Oldest(count(*n)),
    | ("newest", [n]) => Operation::Newest(count(*n)),
    | ("outside", [window]) => Operation::Outside(*window),
    | ("within", [window]) => Operation::Within(*window),
    | _ => panic!("unknown FrequencyList action {action}"),
  }
}

fn replay(steps: Vec<Step>) -> Result<(), Box<Mismatch>> {
  let mut steps = steps.into_iter().enumerate();
  let (index, initial) = steps.next().expect("trace starts with construction");
  let mut driver = start(&initial.action);
  let actual = driver.observe(Vec::new(), false);
  if actual != initial.s {
    return Err(Box::new(Mismatch { index, action: initial.action, expected: initial.s, actual }));
  }
  for (index, step) in steps {
    let actual = driver.apply(operation(&step.action));
    if actual != step.s {
      return Err(Box::new(Mismatch { index, action: step.action, expected: step.s, actual }));
    }
  }
  Ok(())
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
struct Runs {
  moves_between_buckets_test: Vec<Step>,
  updates_both_recency_directions_test: Vec<Step>,
  recency_windows_exclude_the_cutoff_test: Vec<Step>,
  aging_promotes_new_keys_past_older_entries_test: Vec<Step>,
  aging_can_fall_after_skipping_test: Vec<Step>,
  disabled_recency_rejects_removal_test: Vec<Step>,
}

fn traces(fixture: &str) -> [(&'static str, Vec<Step>); 6] {
  let runs: Runs = from_str(fixture).expect("decode Quint FrequencyList traces");
  [
    ("movesBetweenBucketsTest", runs.moves_between_buckets_test),
    ("updatesBothRecencyDirectionsTest", runs.updates_both_recency_directions_test),
    ("recencyWindowsExcludeTheCutoffTest", runs.recency_windows_exclude_the_cutoff_test),
    ("agingPromotesNewKeysPastOlderEntriesTest", runs.aging_promotes_new_keys_past_older_entries_test),
    ("agingCanFallAfterSkippingTest", runs.aging_can_fall_after_skipping_test),
    ("disabledRecencyRejectsRemovalTest", runs.disabled_recency_rejects_removal_test),
  ]
}

#[test]
fn frequency_list_replays_all_quint_runs() {
  for (run, steps) in traces(include_str!("frequency_list_traces.json")) {
    if let Err(mismatch) = replay(steps) {
      panic!(
        "{run} step {} ({}): expected {:?}, got {:?}",
        mismatch.index, mismatch.action, mismatch.expected, mismatch.actual
      );
    }
  }
}

#[test]
fn frequency_list_rejects_each_quint_mutant() {
  let mutants = [
    (include_str!("frequency_list_no_promotion_traces.json"), "movesBetweenBucketsTest", 7, "update(2)"),
    (
      include_str!("frequency_list_stale_reverse_recency_traces.json"),
      "updatesBothRecencyDirectionsTest",
      5,
      "update(1)",
    ),
    (include_str!("frequency_list_no_aging_traces.json"), "agingPromotesNewKeysPastOlderEntriesTest", 8, "update(3)"),
  ];
  for (fixture, run, index, action) in mutants {
    let mut broken = traces(fixture).into_iter().filter(|(_, steps)| !steps.is_empty());
    let (actual_run, steps) = broken.next().expect("mutant run exists");
    assert_eq!(actual_run, run);
    assert!(broken.next().is_none());
    let mismatch = replay(steps).expect_err("production replay must reject the mutant");
    assert_eq!((mismatch.index, mismatch.action.as_str()), (index, action), "{mismatch:?}");
    if run == "updatesBothRecencyDirectionsTest" {
      assert_eq!(mismatch.actual.oldest_first, mismatch.expected.oldest_first);
      assert_ne!(mismatch.actual.newest_first, mismatch.expected.newest_first);
    } else {
      assert_ne!(mismatch.actual.frequency, mismatch.expected.frequency);
    }
  }
}
