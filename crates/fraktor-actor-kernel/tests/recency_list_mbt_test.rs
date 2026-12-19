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

//! Replays `crates/fraktor-actor/specs/recency_list.qnt` against the kernel
//! `RecencyList` and compares every observable after each step. The
//! `trackRecencyTest` run follows Pekko v2.0.0's `RecencyListSpec.scala:34-119`.

use core::{
  cmp::Ordering,
  sync::atomic::{self, AtomicU64},
  time::Duration,
};
use std::{collections::BTreeMap, sync::Arc};

use fraktor_actor_kernel::kernel::collections::recency_list::RecencyList;
use fraktor_actor_port::Clock;
use serde::Deserialize;

const KEY_COUNT: u8 = 26;

#[derive(Default)]
struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(atomic::Ordering::Relaxed))
  }
}

/// Equality and order look only at the key, so the tag shows which of two
/// equal values the list holds and returns.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Item {
  key: u8,
  tag: u8,
}

impl Item {
  const fn held(self) -> (u8, u8) {
    (self.key, self.tag)
  }
}

impl PartialEq for Item {
  fn eq(&self, other: &Self) -> bool {
    self.key == other.key
  }
}

impl Eq for Item {}

impl PartialOrd for Item {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Item {
  fn cmp(&self, other: &Self) -> Ordering {
    self.key.cmp(&other.key)
  }
}

#[derive(Debug)]
enum Operation {
  Tick,
  Update(Item),
  Remove(u8),
  RemoveLeastRecent(usize),
  RemoveLeastRecentSkipping(usize, usize),
  RemoveMostRecent(usize),
  RemoveMostRecentSkipping(usize, usize),
  RemoveLeastRecentOutside(u64),
  RemoveMostRecentWithin(u64),
}

impl Operation {
  fn parse(action: &str) -> Self {
    let (name, args) = action.split_once('(').map_or((action, ""), |(name, args)| {
      (name, args.strip_suffix(')').expect("closing parenthesis in Quint action"))
    });
    let numbers: Vec<u64> = args.split(", ").filter(|arg| !arg.is_empty()).map(|arg| arg.parse().unwrap()).collect();
    let small = |index: usize| usize::try_from(numbers[index]).unwrap();
    let key = |index: usize| u8::try_from(numbers[index]).unwrap();
    match (name, numbers.len()) {
      | ("tick", 0) => Self::Tick,
      | ("update", 1) => Self::Update(Item { key: key(0), tag: 0 }),
      | ("updateTagged", 2) => Self::Update(Item { key: key(0), tag: key(1) }),
      | ("remove", 1) => Self::Remove(key(0)),
      | ("removeLeastRecent", 1) => Self::RemoveLeastRecent(small(0)),
      | ("removeLeastRecentSkipping", 2) => Self::RemoveLeastRecentSkipping(small(0), small(1)),
      | ("removeMostRecent", 1) => Self::RemoveMostRecent(small(0)),
      | ("removeMostRecentSkipping", 2) => Self::RemoveMostRecentSkipping(small(0), small(1)),
      | ("removeLeastRecentOutside", 1) => Self::RemoveLeastRecentOutside(numbers[0]),
      | ("removeMostRecentWithin", 1) => Self::RemoveMostRecentWithin(numbers[0]),
      | _ => panic!("unknown Quint action {action}"),
    }
  }
}

struct Runtime {
  list:  RecencyList<Item>,
  clock: Arc<ManualClock>,
}

impl Runtime {
  fn new() -> Self {
    let clock = Arc::<ManualClock>::default();
    Self { list: RecencyList::new(clock.clone()), clock }
  }

  fn apply(&mut self, operation: Operation) -> Vec<Item> {
    match operation {
      | Operation::Tick => {
        self.clock.0.fetch_add(1, atomic::Ordering::Relaxed);
        Vec::new()
      },
      | Operation::Update(item) => {
        self.list.update(item);
        Vec::new()
      },
      | Operation::Remove(key) => {
        self.list.remove(&Item { key, tag: 0 });
        Vec::new()
      },
      | Operation::RemoveLeastRecent(n) => self.list.remove_least_recent(n),
      | Operation::RemoveLeastRecentSkipping(n, skip) => self.list.remove_least_recent_skipping(n, skip),
      | Operation::RemoveMostRecent(n) => self.list.remove_most_recent(n),
      | Operation::RemoveMostRecentSkipping(n, skip) => self.list.remove_most_recent_skipping(n, skip),
      | Operation::RemoveLeastRecentOutside(seconds) => {
        self.list.remove_least_recent_outside(Duration::from_secs(seconds))
      },
      | Operation::RemoveMostRecentWithin(seconds) => self.list.remove_most_recent_within(Duration::from_secs(seconds)),
    }
  }

  fn observe(&self, removed: Vec<Item>) -> Observation {
    Observation {
      least_to_most: self.list.least_to_most_recent().map(|item| item.held()).collect(),
      most_to_least: self.list.most_to_least_recent().map(|item| item.held()).collect(),
      len:           self.list.len(),
      is_empty:      self.list.is_empty(),
      contains:      (0..KEY_COUNT).filter(|key| self.list.contains(&Item { key: *key, tag: 0 })).collect(),
      removed:       removed.into_iter().map(Item::held).collect(),
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
  least_to_most: Vec<(u8, u8)>,
  most_to_least: Vec<(u8, u8)>,
  len:           usize,
  is_empty:      bool,
  contains:      Vec<u8>,
  removed:       Vec<(u8, u8)>,
}

impl Observation {
  fn expected(order: &[Item], removed: &[Item]) -> Self {
    let least_to_most: Vec<_> = order.iter().map(|item| item.held()).collect();
    let mut contains: Vec<_> = order.iter().map(|item| item.key).collect();
    contains.sort_unstable();
    Self {
      most_to_least: least_to_most.iter().rev().copied().collect(),
      len: least_to_most.len(),
      is_empty: least_to_most.is_empty(),
      least_to_most,
      contains,
      removed: removed.iter().map(|item| item.held()).collect(),
    }
  }

  fn first_difference(&self, other: &Self) -> &'static str {
    [
      ("least_to_most", self.least_to_most != other.least_to_most),
      ("most_to_least", self.most_to_least != other.most_to_least),
      ("len", self.len != other.len),
      ("is_empty", self.is_empty != other.is_empty),
      ("contains", self.contains != other.contains),
      ("removed", self.removed != other.removed),
    ]
    .into_iter()
    .find_map(|(field, differs)| differs.then_some(field))
    .expect("observations differ in some field")
  }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action:  String,
  order:   Vec<Item>,
  removed: Vec<Item>,
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step:     usize,
  action:   String,
  field:    &'static str,
  expected: Observation,
  actual:   Observation,
}

fn replay(steps: Vec<Step>) -> Option<Divergence> {
  assert_eq!(steps.first().map(|step| step.action.as_str()), Some("init"), "a Quint run starts with init");
  let mut runtime = Runtime::new();
  for (step, Step { action, order, removed }) in steps.into_iter().enumerate() {
    let returned = if step == 0 { Vec::new() } else { runtime.apply(Operation::parse(&action)) };
    let expected = Observation::expected(&order, &removed);
    let actual = runtime.observe(returned);
    if actual != expected {
      let field = expected.first_difference(&actual);
      return Some(Divergence { step, action, field, expected, actual });
    }
  }
  None
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Runs {
  track_recency_test:           Option<Vec<Step>>,
  update_keeps_held_value_test: Option<Vec<Step>>,
  window_boundary_test:         Option<Vec<Step>>,
  count_clipping_test:          Option<Vec<Step>>,
}

fn runs(fixture: &str) -> BTreeMap<&'static str, Vec<Step>> {
  let runs: Runs = itf::from_str(fixture).expect("decode the Quint runs");
  [
    ("trackRecencyTest", runs.track_recency_test),
    ("updateKeepsHeldValueTest", runs.update_keeps_held_value_test),
    ("windowBoundaryTest", runs.window_boundary_test),
    ("countClippingTest", runs.count_clipping_test),
  ]
  .into_iter()
  .filter_map(|(name, steps)| steps.map(|steps| (name, steps)))
  .collect()
}

#[test]
fn recency_list_replays_the_quint_runs() {
  let runs = runs(include_str!("recency_list_traces.json"));
  assert_eq!(runs.len(), 4, "all four Quint runs must be replayed");
  for (run, steps) in runs {
    assert_eq!(replay(steps), None, "{run}");
  }
}

#[test]
fn recency_list_replay_rejects_each_broken_mode() {
  let cases = [
    (
      include_str!("recency_list_replaces_held_value_traces.json"),
      "updateKeepsHeldValueTest",
      5,
      "updateTagged(0, 1)",
      "least_to_most",
    ),
    (
      include_str!("recency_list_keeps_stale_stamp_traces.json"),
      "updateKeepsHeldValueTest",
      6,
      "removeLeastRecentOutside(1)",
      "least_to_most",
    ),
    (
      include_str!("recency_list_removes_boundary_outside_traces.json"),
      "windowBoundaryTest",
      7,
      "removeLeastRecentOutside(1)",
      "least_to_most",
    ),
    (
      include_str!("recency_list_removes_boundary_within_traces.json"),
      "windowBoundaryTest",
      8,
      "removeMostRecentWithin(1)",
      "least_to_most",
    ),
    (
      include_str!("recency_list_skips_from_least_recent_traces.json"),
      "trackRecencyTest",
      35,
      "removeMostRecent(3)",
      "least_to_most",
    ),
  ];
  for (fixture, run, step, action, field) in cases {
    let mut runs = runs(fixture);
    let steps = runs.remove(run).unwrap_or_else(|| panic!("missing broken run {run}"));
    assert!(runs.is_empty(), "{run}: unexpected extra runs");
    let divergence = replay(steps).unwrap_or_else(|| panic!("{run}: the list accepted the broken run"));
    assert_eq!(
      (divergence.step, divergence.action.as_str(), divergence.field),
      (step, action, field),
      "{run}: {divergence:?}"
    );
  }
}
