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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/ImmutableLongMapSpec.scala`
//! (Pekko v2.0.0) onto `ImmutableLongMap`.

extern crate fraktor_remote_testkit;

use std::{
  collections::{hash_map::DefaultHasher, BTreeMap},
  hash::{Hash, Hasher},
};

use fraktor_remote_kernel::kernel::artery::ImmutableLongMap;

fn hash_of<T: Hash>(value: &T) -> u64 {
  let mut hasher = DefaultHasher::new();
  value.hash(&mut hasher);
  hasher.finish()
}

fn assert_entries(map: &ImmutableLongMap<&str>, expected_keys: &[i64], expected_vals: &[&str]) {
  assert_eq!(map.keys_iter().collect::<Vec<_>>(), expected_keys);
  let got: Vec<&str> = map.keys_iter().map(|k| *map.get(k).expect("key present")).collect();
  assert_eq!(got, expected_vals);
}

#[test]
fn have_no_entries_when_empty() {
  let empty: ImmutableLongMap<String> = ImmutableLongMap::empty();
  assert_eq!(empty.size(), 0);
  assert!(empty.keys_iter().collect::<Vec<_>>().is_empty());
}

#[test]
fn add_and_get_entries() {
  let m1 = ImmutableLongMap::empty().updated(10, "10");
  assert_entries(&m1, &[10], &["10"]);
  let m2 = m1.updated(20, "20");
  assert_entries(&m2, &[10, 20], &["10", "20"]);
  assert_entries(&m1.updated(5, "5"), &[5, 10], &["5", "10"]);
  let m4 = m2.updated(5, "5");
  assert_entries(&m4, &[5, 10, 20], &["5", "10", "20"]);
  assert_entries(&m4.updated(15, "15"), &[5, 10, 15, 20], &["5", "10", "15", "20"]);
}

#[test]
fn replace_entries() {
  let m1 = ImmutableLongMap::empty().updated(10, "10a").updated(10, "10b");
  assert_entries(&m1, &[10], &["10b"]);
  let m2 = m1.updated(20, "20a").updated(30, "30a").updated(20, "20b").updated(30, "30b");
  assert_entries(&m2, &[10, 20, 30], &["10b", "20b", "30b"]);
}

#[test]
fn have_to_string() {
  let m = ImmutableLongMap::empty().updated(10, "a");
  assert_eq!(ImmutableLongMap::<&str>::empty().to_string(), "ImmutableLongMap()");
  assert_eq!(m.to_string(), "ImmutableLongMap(10 -> a)");
  assert_eq!(m.updated(20, "b").to_string(), "ImmutableLongMap(10 -> a, 20 -> b)");
}

#[test]
fn have_equals_and_hash_code() {
  let a1 = ImmutableLongMap::empty().updated(10, "10");
  let a2 = ImmutableLongMap::empty().updated(10, "10");
  assert_eq!((&a1, hash_of(&a1)), (&a2, hash_of(&a2)));
  let b1 = ImmutableLongMap::empty().updated(10, "10").updated(20, "20").updated(30, "30");
  let b2 = ImmutableLongMap::empty().updated(10, "10").updated(20, "20").updated(30, "30");
  assert_eq!((&b1, hash_of(&b1)), (&b2, hash_of(&b2)));
  assert_ne!(ImmutableLongMap::empty().updated(10, "10").updated(20, "20"), a1);
  assert_ne!(b1, ImmutableLongMap::empty().updated(10, "10").updated(20, "20b").updated(30, "30"));
  assert_ne!(b1, ImmutableLongMap::empty().updated(10, "10").updated(20, "20b").updated(31, "30"));
  let (e1, e2) = (ImmutableLongMap::<&str>::empty(), ImmutableLongMap::<&str>::empty());
  assert_eq!((&e1, hash_of(&e1)), (&e2, hash_of(&e2)));
}

#[test]
fn remove_entries() {
  let m1 = ImmutableLongMap::empty().updated(10, "10").updated(20, "20").updated(30, "30");
  assert_entries(&m1.remove(10), &[20, 30], &["20", "30"]);
  assert_entries(&m1.remove(20), &[10, 30], &["10", "30"]);
  assert_entries(&m1.remove(30), &[10, 20], &["10", "20"]);
  assert_eq!(m1.remove(5), m1);
  assert_eq!(m1.remove(10).remove(20).remove(30), ImmutableLongMap::empty());
}

#[test]
fn get_none_when_entry_does_not_exist() {
  let m1 = ImmutableLongMap::empty().updated(10, "10").updated(20, "20").updated(30, "30");
  assert!([5, 15, 25, 35].into_iter().all(|missing| m1.get(missing).is_none()));
}

#[test]
fn contain_keys() {
  let m1 = ImmutableLongMap::empty().updated(10, "10").updated(20, "20").updated(30, "30");
  assert!([10, 20, 30].into_iter().all(|present| m1.contains(present)));
  assert!([5, 25].into_iter().all(|missing| !m1.contains(missing)));
}

#[test]
fn have_correct_behavior_for_random_operations() {
  let mut state: u64 = 0x5EED_CAFE_BABE_1234;
  let mut next_u64 = || {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    state
  };
  let mut long_map = ImmutableLongMap::empty();
  let mut reference: BTreeMap<i64, String> = BTreeMap::new();
  for i in 1..=1000 {
    let key = (next_u64() % 100) as i64;
    let value = ((b'!' + (next_u64() % 94) as u8) as char).to_string();
    if next_u64() % 3 < 2 {
      long_map = long_map.updated(key, value.clone());
      reference.insert(key, value);
    } else {
      long_map = long_map.remove(key);
      reference.remove(&key);
    }
    assert_eq!((long_map.size(), long_map.is_empty()), (reference.len(), reference.is_empty()));
    assert_eq!(long_map.contains(key), reference.contains_key(&key));
    let got: BTreeMap<_, _> = long_map.keys_iter().map(|k| (k, long_map.get(k).cloned().expect("k"))).collect();
    assert_eq!(got, reference, "mismatch at iteration {i}");
  }
}
