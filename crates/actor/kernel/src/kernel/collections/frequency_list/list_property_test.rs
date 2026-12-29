// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2021-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::{boxed::Box, format, string::String, vec, vec::Vec};

use fraktor_testkit_pbt::rng::SplitMix64;

use super::frequency_list_mbt_test::{Key, Observation, Operation, Runtime, KEYS};

const SEEDS: [u64; 8] = [0, 1, 0x1551, 0x2222, 0xabcd, 0x7c15, 0x6a09_e667_f3bc_c909, u64::MAX];
const STEPS: usize = 1024;

struct Entry {
  key: Key,
  accesses: u64,
  time: i64,
  touch: usize,
}

struct Bucket {
  priority: u64,
  entries: Vec<Entry>,
}

struct Model {
  buckets: Vec<Bucket>,
  age: Option<u64>,
  track_recency: bool,
  time: i64,
  touches: usize,
}

impl Model {
  fn new(aging: bool, track_recency: bool) -> Self {
    Self { buckets: Vec::new(), age: aging.then_some(0), track_recency, time: 0, touches: 0 }
  }

  fn find(&self, key: Key) -> Option<(usize, usize)> {
    self.buckets.iter().enumerate().find_map(|(bucket, values)| {
      values.entries.iter().position(|entry| entry.key == key).map(|index| (bucket, index))
    })
  }

  fn update(&mut self, key: Key) {
    let location = self.find(key);
    let accesses = location.map_or(1, |(bucket, index)| self.buckets[bucket].entries.remove(index).accesses + 1);
    let priority = accesses + self.age.unwrap_or(0);
    self.touches += 1;
    let entry = Entry { key, accesses, time: self.time, touch: self.touches };
    // An existing key searches only the buckets after its previous bucket.
    let start = location.map_or(0, |(bucket, _)| bucket + 1);
    let destination = start + self.buckets[start..].iter().take_while(|bucket| bucket.priority < priority).count();
    match self.buckets.get_mut(destination) {
      | Some(bucket) if bucket.priority == priority => bucket.entries.push(entry),
      | _ => self.buckets.insert(destination, Bucket { priority, entries: vec![entry] }),
    }
    self.buckets.retain(|bucket| !bucket.entries.is_empty());
  }

  fn remove(&mut self, key: Key, least_frequent: bool) {
    if let Some((index, position)) = self.find(key) {
      let bucket = &mut self.buckets[index];
      if least_frequent && self.age.is_some() {
        self.age = Some(bucket.priority);
      }
      bucket.entries.remove(position);
      if bucket.entries.is_empty() {
        self.buckets.remove(index);
      }
    }
  }

  fn entries(&self) -> impl Iterator<Item = &Entry> {
    self.buckets.iter().flat_map(|bucket| &bucket.entries)
  }

  fn by_recency(&self) -> Vec<&Entry> {
    let mut entries: Vec<_> = self.entries().collect();
    entries.sort_unstable_by_key(|entry| entry.touch);
    entries
  }

  fn frequency_victims(&self, count: usize, skip: Option<Key>, backwards: bool) -> Vec<Key> {
    let mut keys: Vec<_> = self.entries().map(|entry| entry.key).collect();
    if backwards {
      keys.reverse();
    }
    keys.into_iter().filter(|&key| Some(key) != skip).take(count).collect()
  }

  fn window_victims(&self, window: u64, backwards: bool) -> Vec<Key> {
    let cutoff = self.time - i64::try_from(window).expect("bounded virtual window");
    let entries = self.by_recency();
    if backwards {
      entries.into_iter().rev().take_while(|entry| entry.time > cutoff).map(|entry| entry.key).collect()
    } else {
      entries.into_iter().take_while(|entry| entry.time < cutoff).map(|entry| entry.key).collect()
    }
  }

  fn apply(&mut self, operation: Operation) -> Observation {
    if !self.track_recency && operation.requires_clock() {
      return self.observe(Vec::new(), true);
    }
    let removed = match operation {
      | Operation::Tick(ticks) => {
        self.time += i64::try_from(ticks).expect("bounded virtual tick");
        Vec::new()
      },
      | Operation::Update(key) => {
        self.update(key);
        Vec::new()
      },
      | Operation::Remove(key) => {
        self.remove(key, false);
        Vec::new()
      },
      | Operation::Least(n, skip) => self.frequency_victims(n, skip, false),
      | Operation::Most(n, skip) => self.frequency_victims(n, skip, true),
      | Operation::Oldest(n) => self.by_recency().into_iter().take(n).map(|entry| entry.key).collect(),
      | Operation::Newest(n) => self.by_recency().into_iter().rev().take(n).map(|entry| entry.key).collect(),
      | Operation::Outside(window) => self.window_victims(window, false),
      | Operation::Within(window) => self.window_victims(window, true),
    };
    for &key in &removed {
      self.remove(key, matches!(operation, Operation::Least(..)));
    }
    self.observe(removed, false)
  }

  fn observe(&self, removed: Vec<Key>, unsupported: bool) -> Observation {
    let frequency: Vec<_> = self.entries().map(|entry| entry.key).collect();
    let oldest_first: Vec<_> =
      if self.track_recency { self.by_recency().into_iter().map(|entry| entry.key).collect() } else { Vec::new() };
    let members: Vec<_> = KEYS.into_iter().filter(|&key| self.find(key).is_some()).collect();
    Observation {
      reverse_frequency: frequency.iter().rev().copied().collect(),
      newest_first: oldest_first.iter().rev().copied().collect(),
      len: members.len(),
      empty: members.is_empty(),
      frequency,
      oldest_first,
      members,
      removed,
      unsupported,
    }
  }
}

#[derive(Debug)]
struct Mismatch {
  index: usize,
  action: String,
  expected: Observation,
  actual: Observation,
}

fn draw(random: &mut SplitMix64, track_recency: bool) -> Operation {
  let key = 1 + random.next_u64_below(u64::try_from(KEYS.len()).expect("key domain fits u64"));
  let count = usize::try_from(random.next_u64_below(4)).expect("count fits usize");
  let count = if random.next_u64_below(8) == 0 { KEYS.len() + 1 } else { count };
  match random.next_u64_below(if track_recency { 19 } else { 15 }) {
    | 0..=8 => Operation::Update(key),
    | 9 => Operation::Remove(key),
    | 10 => Operation::Tick(random.next_u64_below(4)),
    | 11 => Operation::Least(count, None),
    | 12 => Operation::Least(count, Some(key)),
    | 13 => Operation::Most(count, None),
    | 14 => Operation::Most(count, Some(key)),
    | 15 => Operation::Oldest(count),
    | 16 => Operation::Newest(count),
    | 17 => Operation::Outside(random.next_u64_below(8)),
    | 18 => Operation::Within(random.next_u64_below(8)),
    | value => panic!("unknown generated operation {value}"),
  }
}

fn compare(
  seed: u64,
  aging: bool,
  track_recency: bool,
  apply: fn(&mut Runtime, Operation) -> Observation,
) -> Result<(), Box<Mismatch>> {
  let mut random = SplitMix64::new(seed);
  let mut model = Model::new(aging, track_recency);
  let mut runtime = Runtime::new(aging, track_recency);
  for index in 0..STEPS {
    let operation = draw(&mut random, track_recency);
    let expected = model.apply(operation);
    let actual = apply(&mut runtime, operation);
    if actual != expected {
      return Err(Box::new(Mismatch { index, action: format!("{operation:?}"), expected, actual }));
    }
  }
  Ok(())
}

fn without_promotion(runtime: &mut Runtime, operation: Operation) -> Observation {
  if let Operation::Update(key) = operation {
    if runtime.contains(key) {
      return runtime.observe(Vec::new(), false);
    }
  }
  runtime.apply(operation)
}

fn without_aging(runtime: &mut Runtime, operation: Operation) -> Observation {
  let Operation::Least(count, skip) = operation else {
    return runtime.apply(operation);
  };
  let removed: Vec<_> =
    runtime.list.least_to_most_frequent().copied().filter(|&key| Some(key) != skip).take(count).collect();
  for &key in &removed {
    runtime.list.remove(key);
  }
  runtime.observe(removed, false)
}

#[test]
fn frequency_list_matches_the_model_on_seeded_sequences() {
  for aging in [false, true] {
    for track_recency in [false, true] {
      for seed in SEEDS {
        if let Err(mismatch) = compare(seed, aging, track_recency, Runtime::apply) {
          panic!(
            "seed {seed:#x}, aging {aging}, recency {track_recency}, step {} ({}): expected {:?}, got {:?}",
            mismatch.index, mismatch.action, mismatch.expected, mismatch.actual
          );
        }
      }
    }
  }
}

#[test]
fn frequency_list_properties_reject_broken_updates_and_evictions() {
  let promotion = compare(0x1551, false, false, without_promotion).expect_err("repeated updates must promote");
  assert!(promotion.action.starts_with("Update("), "{promotion:?}");
  assert_ne!(promotion.actual.frequency, promotion.expected.frequency);
  let aging = compare(0x1551, true, false, without_aging).expect_err("LFU evictions must advance age");
  assert!(aging.action.starts_with("Update("), "{aging:?}");
  assert_ne!(aging.actual.frequency, aging.expected.frequency);
}
