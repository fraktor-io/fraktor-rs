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

//! Replays `../kernel/specs/interface/segmented_recency_list_contract.qnt` against the kernel collection.

use core::{
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};
use std::{collections::BTreeMap, sync::Arc};

use fraktor_actor_kernel::kernel::collections::segmented_recency_list::SegmentedRecencyList;
use fraktor_actor_port::Clock;
use itf::from_str;
use serde::Deserialize;

mod segmented_recency_list {
  mod seeded_property;
}

const KEY_COUNT: u8 = 16;
const TRACE: &str = include_str!("segmented_recency_list_traces.json");

#[derive(Default)]
struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(Ordering::Relaxed))
  }
}

#[derive(Debug, PartialEq, Eq)]
enum Operation {
  Update(u8),
  UpdateLimits(Vec<usize>),
  EvictOverLimit,
  AdvanceTime(u64),
  Expire(u64),
}

impl Operation {
  fn parse(action: &str) -> Self {
    let (name, args) = action.split_once('(').map_or((action, ""), |(name, args)| {
      (name, args.strip_suffix(')').expect("closing parenthesis in Quint action"))
    });
    match (name, args) {
      | ("update", key) => Self::Update(key.parse().expect("Quint update key")),
      | ("updateLimits", limits) => Self::UpdateLimits(from_str(limits).expect("Quint limit list")),
      | ("evictOverLimit", "") => Self::EvictOverLimit,
      | ("advanceTime", seconds) => Self::AdvanceTime(seconds.parse().expect("Quint clock advance")),
      | ("expire", seconds) => Self::Expire(seconds.parse().expect("Quint expiry window")),
      | _ => panic!("unknown Quint action {action}"),
    }
  }
}

struct Runtime {
  list: SegmentedRecencyList<u8>,
  clock: Arc<ManualClock>,
  levels: usize,
}

impl Runtime {
  fn new(limits: &[usize], clock_enabled: bool) -> Self {
    let clock = Arc::<ManualClock>::default();
    let list = if clock_enabled {
      SegmentedRecencyList::new(limits, Some(clock.clone()))
    } else {
      SegmentedRecencyList::empty(limits)
    }
    .expect("the model has a segment");
    Self { list, clock, levels: limits.len() }
  }

  fn apply(&mut self, operation: &Operation) -> Vec<u8> {
    match operation {
      | Operation::Update(key) => {
        self.list.update(*key);
      },
      | Operation::UpdateLimits(limits) => {
        self.list.update_limits(limits).expect("the model keeps the number of segments");
      },
      | Operation::EvictOverLimit => return self.list.remove_least_recent_over_limit(),
      | Operation::AdvanceTime(seconds) => {
        self.clock.0.fetch_add(*seconds, Ordering::Relaxed);
      },
      | Operation::Expire(seconds) => {
        return self
          .list
          .remove_overall_least_recent_outside(Duration::from_secs(*seconds))
          .expect("the model expires values only with a clock")
      },
    }
    Vec::new()
  }

  fn observe(&self, removed: Vec<u8>) -> Observation {
    Observation {
      removed,
      segments: (0..self.levels).map(|level| self.list.least_to_most_recent_of(level).copied().collect()).collect(),
      sizes: (0..self.levels).map(|level| self.list.len_of(level)).collect(),
      len: self.list.len(),
      is_empty: self.list.is_empty(),
      contains: (0..KEY_COUNT).filter(|key| self.list.contains(key)).collect(),
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
  removed: Vec<u8>,
  segments: Vec<Vec<u8>>,
  sizes: Vec<usize>,
  len: usize,
  is_empty: bool,
  contains: Vec<u8>,
}

impl Observation {
  fn expected(segments: Vec<Vec<u8>>, removed: Vec<u8>) -> Self {
    let sizes = segments.iter().map(Vec::len).collect();
    let mut contains: Vec<_> = segments.iter().flatten().copied().collect();
    contains.sort_unstable();
    let len = contains.len();
    Self { removed, segments, sizes, len, is_empty: len == 0, contains }
  }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TraceState {
  segments: Vec<Vec<u8>>,
  removed: Vec<u8>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  state: TraceState,
}

#[derive(Debug, PartialEq, Eq)]
struct ReplayDifference {
  step: usize,
  expected: Observation,
  actual: Observation,
}

fn replay(steps: Vec<Step>) -> Option<ReplayDifference> {
  let init = steps.first().expect("Quint trace must start with initWith");
  let arguments = init.action.strip_prefix("initWith(").and_then(|args| args.strip_suffix(')')).expect("initWith");
  let (clock_enabled, limits) = arguments.split_once(',').expect("initWith(clockEnabled, limits)");
  let limits: Vec<usize> = from_str(limits).expect("Quint initial limits");
  let mut runtime = Runtime::new(&limits, clock_enabled.parse().expect("Quint clock flag"));
  for (step, Step { action, state }) in steps.into_iter().enumerate() {
    let removed = if step == 0 { Vec::new() } else { runtime.apply(&Operation::parse(&action)) };
    let expected = Observation::expected(state.segments, state.removed);
    let actual = runtime.observe(removed);
    if actual != expected {
      return Some(ReplayDifference { step, expected, actual });
    }
  }
  None
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Traces {
  two_segments_test: Option<Vec<Step>>,
  four_segments_test: Option<Vec<Step>>,
  updated_limits_test: Option<Vec<Step>>,
  overall_recency_test: Option<Vec<Step>>,
  deferred_limits_test: Option<Vec<Step>>,
}

fn traces(fixture: &str) -> BTreeMap<&'static str, Vec<Step>> {
  let runs: Traces = from_str(fixture).expect("decode the Quint traces");
  [
    ("twoSegmentsTest", runs.two_segments_test),
    ("fourSegmentsTest", runs.four_segments_test),
    ("updatedLimitsTest", runs.updated_limits_test),
    ("overallRecencyTest", runs.overall_recency_test),
    ("deferredLimitsTest", runs.deferred_limits_test),
  ]
  .into_iter()
  .filter_map(|(name, steps)| steps.map(|steps| (name, steps)))
  .collect()
}

#[test]
fn segmented_recency_list_replays_pekko_runs() {
  let runs = traces(TRACE);
  assert_eq!(runs.len(), 5, "all five Quint runs must be replayed");
  for (run, steps) in runs {
    assert_eq!(replay(steps), None, "{run}");
  }
}

#[test]
fn segmented_recency_list_rejects_mutant_traces() {
  let cases = [
    (include_str!("segmented_recency_list_demotes_newest_traces.json"), "twoSegmentsTest", 13, "update(0)"),
    (include_str!("segmented_recency_list_skips_rebalance_traces.json"), "deferredLimitsTest", 16, "evictOverLimit"),
    (include_str!("segmented_recency_list_reverses_expiry_traces.json"), "overallRecencyTest", 31, "expire(2)"),
  ];
  for (fixture, run, step, action) in cases {
    let mut runs = traces(fixture);
    let steps = runs.remove(run).unwrap_or_else(|| panic!("missing mutant run {run}"));
    assert!(runs.is_empty(), "unexpected mutant runs");
    assert_eq!(steps[step].action, action, "{run}");
    let difference = replay(steps).unwrap_or_else(|| panic!("Rust accepted mutant run {run}"));
    assert_eq!(difference.step, step, "{run}: {difference:?}");
  }
}
