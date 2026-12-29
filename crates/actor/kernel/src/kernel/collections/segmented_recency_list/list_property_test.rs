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

use alloc::{vec, vec::Vec};

use super::segmented_recency_list_mbt_test::{Modelled, Observation, Operation, Runtime, KEY_COUNT};

const SEEDS: [u64; 4] = [0x1550, 0x46ca_0b74, 0x91a6_cd17, 0xf5de_7831];
const STEPS: usize = 512;

struct Rng(u64);

impl Rng {
  fn below(&mut self, bound: u64) -> u64 {
    self.0 ^= self.0 << 13;
    self.0 ^= self.0 >> 7;
    self.0 ^= self.0 << 17;
    (self.0 >> 32) % bound
  }

  fn operation(&mut self, levels: usize, clock_enabled: bool) -> Operation {
    match self.below(if clock_enabled { 12 } else { 10 }) {
      | 8 => Operation::UpdateLimits((0..levels).map(|_| self.below(6) as usize).collect()),
      | 9 => Operation::EvictOverLimit,
      | 10 => Operation::AdvanceTime(1 + self.below(3)),
      | 11 => Operation::Expire(self.below(9)),
      | _ => Operation::Update(self.below(u64::from(KEY_COUNT)) as u8),
    }
  }
}

struct Entry {
  key: u8,
  level: usize,
  touched: usize,
  timestamp: u64,
}

struct Reference {
  limits: Vec<usize>,
  // One list of placements. The step number orders touches at the same timestamp.
  entries: Vec<Entry>,
  now: u64,
}

impl Reference {
  fn promoted_level(&self, key: u8) -> Option<usize> {
    let entry = self.entries.iter().find(|entry| entry.key == key)?;
    let level = entry.level + 1;
    (level < self.limits.len()).then_some(level)
  }

  fn update(&mut self, key: u8, step: usize) {
    let promoted = self.promoted_level(key);
    let position = self.entries.iter().position(|entry| entry.key == key);
    let level = position.map_or(0, |position| self.entries.remove(position).level);
    self.entries.push(Entry { key, level: promoted.unwrap_or(level), touched: step, timestamp: self.now });
    if let Some(level) = promoted {
      self.demote_excess(level);
    }
  }

  fn demote_excess(&mut self, level: usize) {
    let count = self.entries.iter().filter(|entry| entry.level == level).count();
    for _ in self.limits[level]..count {
      let oldest = self.entries.iter().position(|entry| entry.level == level).expect("overfull segment");
      let mut entry = self.entries.remove(oldest);
      entry.level -= 1;
      self.entries.push(entry);
    }
  }

  fn evict_over_limit(&mut self, excess: usize) -> Vec<u8> {
    if excess == 0 {
      return Vec::new();
    }
    for level in (1..self.limits.len()).rev() {
      self.demote_excess(level);
    }
    (0..excess)
      .map(|_| {
        let oldest = self.entries.iter().position(|entry| entry.level == 0).expect("probationary value to evict");
        self.entries.remove(oldest).key
      })
      .collect()
  }

  fn expire(&mut self, window: u64) -> Vec<u8> {
    let mut expired = Vec::new();
    self.entries.retain(|entry| {
      if self.now - entry.timestamp > window {
        expired.push((entry.touched, entry.key));
        false
      } else {
        true
      }
    });
    expired.sort_unstable();
    expired.into_iter().map(|(_, key)| key).collect()
  }

  fn apply(&mut self, operation: &Operation, step: usize, excess: usize) -> Observation {
    let removed = match operation {
      | Operation::Update(key) => {
        self.update(*key, step);
        Vec::new()
      },
      | Operation::UpdateLimits(limits) => {
        self.limits.clone_from(limits);
        Vec::new()
      },
      | Operation::EvictOverLimit => self.evict_over_limit(excess),
      | Operation::AdvanceTime(seconds) => {
        self.now += seconds;
        Vec::new()
      },
      | Operation::Expire(window) => self.expire(*window),
    };
    let mut segments = vec![Vec::new(); self.limits.len()];
    for entry in &self.entries {
      segments[entry.level].push(entry.key);
    }
    Observation::from(Modelled { segments, removed })
  }
}

#[derive(Debug, PartialEq, Eq)]
struct PropertyDifference {
  step: usize,
  operation: Operation,
  expected: Observation,
  actual: Observation,
}

fn check_seed(
  seed: u64,
  limits: &[usize],
  clock_enabled: bool,
  apply: impl Fn(&mut Runtime, &Operation) -> Vec<u8>,
) -> Option<PropertyDifference> {
  let mut rng = Rng(seed);
  let mut runtime = Runtime::new(limits, clock_enabled);
  let mut model = Reference { limits: limits.to_vec(), entries: Vec::new(), now: 0 };
  for step in 0..STEPS {
    let operation = rng.operation(limits.len(), clock_enabled);
    let promoted = match operation {
      | Operation::Update(key) => model.promoted_level(key),
      | _ => None,
    };
    let total: usize = model.limits.iter().sum();
    let excess = model.entries.len().saturating_sub(total);
    let expected = model.apply(&operation, step, excess);
    let removed = apply(&mut runtime, &operation);
    let actual = runtime.observe(removed);
    if actual != expected {
      return Some(PropertyDifference { step, operation, expected, actual });
    }
    if let Some(level) = promoted {
      assert!(actual.sizes[level] <= model.limits[level], "seed {seed}, step {step}, promoted to {level}");
    }
    if matches!(operation, Operation::EvictOverLimit) && excess > 0 {
      assert_eq!(actual.len, total, "seed {seed}, step {step}");
      for level in 1..limits.len() {
        assert!(actual.sizes[level] <= model.limits[level], "seed {seed}, step {step}, protected level {level}");
      }
    }
  }
  None
}

#[test]
fn seeded_properties_match_the_public_collection() {
  for seed in SEEDS {
    for limits in [&[2, 3][..], &[4, 3, 2, 1]] {
      for clock_enabled in [false, true] {
        assert_eq!(check_seed(seed, limits, clock_enabled, Runtime::apply), None, "seed {seed}, limits {limits:?}");
      }
    }
  }
}

#[test]
fn seeded_properties_reject_reversed_expiry() {
  let mutant = |runtime: &mut Runtime, operation: &Operation| {
    let mut removed = runtime.apply(operation);
    if matches!(operation, Operation::Expire(_)) {
      removed.reverse();
    }
    removed
  };
  let failure = check_seed(SEEDS[0], &[2, 3], true, mutant).expect("the seed must distinguish reversed expiry");
  assert!(matches!(failure.operation, Operation::Expire(_)), "{failure:?}");
  assert_eq!(failure.expected.segments, failure.actual.segments);
  assert_ne!(failure.expected.removed, failure.actual.removed);
  assert!(failure.expected.removed.iter().rev().eq(&failure.actual.removed));
}
