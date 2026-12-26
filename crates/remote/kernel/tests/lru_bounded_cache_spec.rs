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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/LruBoundedCacheSpec.scala`
//! (Pekko v2.0.0) onto `LruBoundedCache`.

extern crate fraktor_remote_testkit;

use fraktor_remote_kernel::kernel::artery::lru_bounded_cache::{LruBoundedCache, LruCachePolicy};

fn fast_hash(input: &str) -> i32 {
  input.bytes().fold(0x811c_9dc5_u32, |h, b| (h ^ u32::from(b)).wrapping_mul(0x0100_0193)) as i32
}

struct TestPolicy {
  counter: usize,
  hash_seed: String,
  broken_hash: bool,
}

impl TestPolicy {
  fn new(hash_seed: impl Into<String>) -> Self {
    Self { counter: 0, hash_seed: hash_seed.into(), broken_hash: false }
  }
}

impl LruCachePolicy<String, String> for TestPolicy {
  fn compute(&mut self, key: &String) -> String {
    let id = self.counter;
    self.counter += 1;
    format!("{key}:{id}")
  }

  fn hash(&self, key: &String) -> i32 {
    if self.broken_hash {
      0
    } else {
      fast_hash(&format!("{}{}{}", self.hash_seed, key, self.hash_seed))
    }
  }

  fn is_key_cacheable(&self, key: &String) -> bool {
    !key.starts_with('!')
  }

  fn is_value_cacheable(&self, value: &String) -> bool {
    !value.starts_with('#')
  }
}

type TestCache = LruBoundedCache<String, String, TestPolicy>;

fn check_pairs(cache: &mut TestCache, pairs: &[(&str, &str)], before: bool, after: bool) {
  for &(key, value) in pairs {
    let k = key.to_string();
    assert_eq!(cache.get(&k).map(String::as_str), before.then_some(value));
    assert_eq!(cache.get_or_compute(k.clone()), value);
    assert_eq!(cache.get(&k).map(String::as_str), after.then_some(value));
  }
}

fn expect_computed(cache: &mut TestCache, pairs: &[(&str, &str)]) {
  check_pairs(cache, pairs, false, true);
}

fn expect_cached(cache: &mut TestCache, pairs: &[(&str, &str)]) {
  check_pairs(cache, pairs, true, true);
}

fn expect_computed_only(cache: &mut TestCache, key: &str, ids: &[usize]) {
  for &id in ids {
    let expected = format!("{key}:{id}");
    check_pairs(cache, &[(key, expected.as_str())], false, false);
  }
}

fn assert_eviction_cycle(cache: &mut TestCache) {
  expect_computed(cache, &[("A", "A:0"), ("B", "B:1"), ("C", "C:2"), ("D", "D:3"), ("E", "E:4")]);
  expect_cached(cache, &[("B", "B:1"), ("C", "C:2"), ("D", "D:3"), ("E", "E:4")]);
  expect_computed(cache, &[("A", "A:5"), ("B", "B:6"), ("C", "C:7"), ("D", "D:8"), ("E", "E:9")]);
  expect_cached(cache, &[("B", "B:6"), ("C", "C:7"), ("D", "D:8"), ("E", "E:9")]);
}

fn assert_uncacheable_ignored(uncacheable_key: &str) {
  let mut cache = LruBoundedCache::new(4, 4, TestPolicy::new("")).expect("valid cache");
  expect_computed_only(&mut cache, uncacheable_key, &[0, 1, 2, 3]);
  expect_computed(&mut cache, &[("A", "A:4"), ("B", "B:5"), ("C", "C:6"), ("D", "D:7"), ("E", "E:8")]);
  let retained = [("B", "B:5"), ("C", "C:6"), ("D", "D:7"), ("E", "E:8")];
  expect_cached(&mut cache, &retained);
  expect_computed_only(&mut cache, uncacheable_key, &[9, 10, 11, 12]);
  expect_cached(&mut cache, &retained);
}

#[test]
fn work_in_the_happy_case() {
  let mut cache = LruBoundedCache::new(4, 4, TestPolicy::new("")).expect("valid cache");
  assert!(cache.stats().average_probe_distance().is_nan());
  let entries = [("A", "A:0"), ("B", "B:1"), ("C", "C:2"), ("D", "D:3")];
  expect_computed(&mut cache, &entries);
  expect_cached(&mut cache, &entries);
}

#[test]
fn evict_oldest_when_full() {
  for seed in 0..10_u32 {
    let mut cache = LruBoundedCache::new(4, 4, TestPolicy::new(seed.to_string())).expect("valid cache");
    assert_eviction_cycle(&mut cache);
  }
}

#[test]
fn work_with_low_quality_hash_function() {
  let policy = TestPolicy { counter: 0, hash_seed: String::new(), broken_hash: true };
  let mut cache = LruBoundedCache::new(4, 4, policy).expect("valid cache");
  assert_eviction_cycle(&mut cache);
}

#[test]
fn calculate_probe_distance_correctly() {
  let cache = LruBoundedCache::new(4, 4, TestPolicy::new("")).expect("valid cache");
  for ideal in 0..4 {
    for dist in 0..4 {
      assert_eq!(cache.probe_distance_of(ideal, (ideal + dist) % 4), dist);
    }
  }
}

#[test]
fn work_with_a_lower_age_threshold() {
  for seed in 0..10_u32 {
    let mut cache = LruBoundedCache::new(4, 2, TestPolicy::new(seed.to_string())).expect("valid cache");
    expect_computed(&mut cache, &[("A", "A:0"), ("B", "B:1"), ("C", "C:2"), ("D", "D:3"), ("E", "E:4")]);
    expect_cached(&mut cache, &[("D", "D:3"), ("E", "E:4")]);
    expect_computed(&mut cache, &[("F", "F:5"), ("G", "G:6"), ("H", "H:7"), ("I", "I:8"), ("J", "J:9")]);
    expect_cached(&mut cache, &[("I", "I:8"), ("J", "J:9")]);
  }
}

#[test]
fn must_not_cache_noncacheable_values() {
  assert_uncacheable_ignored("#A");
}

#[test]
fn not_cache_non_cacheable_keys() {
  assert_uncacheable_ignored("!A");
}

#[test]
fn maintain_a_good_average_probe_distance() {
  let mut state: u64 = 0x1234_5678_9ABC_DEF0;
  let mut next_u64 = || {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    state
  };
  for variant in 0..10_u32 {
    let mut cache = LruBoundedCache::new(1024, 600, TestPolicy::new(variant.to_string())).expect("valid cache");
    for _ in 0..10_000 {
      let key: String = (0..32).map(|_| (b'a' + (next_u64() % 26) as u8) as char).collect();
      let _ = cache.get_or_compute(key);
    }
    let stats = cache.stats();
    assert!(stats.entries() > 750 && stats.average_probe_distance() < 2.5 && stats.max_probe_distance() < 25);
  }
}
