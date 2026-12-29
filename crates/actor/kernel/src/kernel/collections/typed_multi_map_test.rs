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

// What `TypedMultiMapSpec` leaves open: values of several types in one map, the
// key without a value, and the comparison of maps.

use alloc::{borrow::ToOwned, format, string::String, vec::Vec};
use core::borrow::Borrow;
use std::{
  hash::{BuildHasher, RandomState},
  panic::{catch_unwind, AssertUnwindSafe},
};

use super::{TypeFunction, TypedMultiMap};

/// A key of numbers.
struct Number(&'static str);

/// A key of texts.
struct Text(&'static str);

impl Borrow<&'static str> for Number {
  fn borrow(&self) -> &&'static str {
    &self.0
  }
}

impl Borrow<&'static str> for Text {
  fn borrow(&self) -> &&'static str {
    &self.0
  }
}

struct Kv;

impl TypeFunction<Number> for Kv {
  type Value = i32;
}

impl TypeFunction<Text> for Kv {
  type Value = String;
}

type Map = TypedMultiMap<&'static str, Kv>;

fn numbers(map: &Map, key: &'static str) -> Vec<i32> {
  map.get(&Number(key)).copied().collect()
}

#[test]
fn one_map_holds_values_of_several_types() {
  let map = Map::empty().inserted(&Number("n"), 1).inserted(&Text("t"), "a".to_owned());
  assert_eq!(numbers(&map, "n"), [1]);
  assert_eq!(map.get(&Text("t")).collect::<Vec<_>>(), ["a"]);

  let without_text = map.value_removed(&"a".to_owned());
  assert_eq!(without_text.key_set().collect::<Vec<_>>(), [&"n"]);
}

#[test]
fn get_fails_when_iteration_reaches_an_incompatible_value() {
  let map = Map::empty().inserted(&Number("k"), 1).inserted(&Text("k"), "a".to_owned());
  let mut numbers = map.get(&Number("k"));
  assert_eq!(numbers.next(), Some(&1));
  assert!(catch_unwind(AssertUnwindSafe(|| numbers.next())).is_err());

  let mut texts = map.get(&Text("k"));
  assert!(catch_unwind(AssertUnwindSafe(|| texts.next())).is_err());
  let only_text = map.removed(&Number("k"), &1);
  assert_eq!(only_text.get(&Text("k")).collect::<Vec<_>>(), ["a"]);
  assert_eq!(map.value_removed(&"a".to_owned()).get(&Number("k")).copied().collect::<Vec<_>>(), [1]);
}

#[test]
fn removing_a_missing_value_preserves_both_empty_and_nonempty_entries() {
  let map = Map::empty().set_all(&Number("empty"), []).inserted(&Number("other"), 1);
  assert_eq!(map.removed(&Number("absent"), &2), map);
  assert_eq!(map.removed(&Number("empty"), &2), map);
  assert_eq!(map.removed(&Number("other"), &2), map);
  assert_eq!(map.value_removed(&2), map);
}

#[test]
fn a_value_is_held_once() {
  let map = Map::empty().inserted(&Number("n"), 1).inserted(&Number("n"), 1);
  assert_eq!(numbers(&map, "n"), [1]);
  assert_eq!(numbers(&map.set_all(&Number("n"), [2, 3, 2]), "n"), [2, 3]);
}

#[test]
fn equal_maps_are_equal_in_any_order_of_insertion() {
  let ascending = Map::empty().inserted(&Number("n"), 1).inserted(&Number("n"), 2);
  let descending = Map::empty().inserted(&Number("n"), 2).inserted(&Number("n"), 1);
  assert_eq!(ascending, descending);
  let hasher = RandomState::new();
  assert_eq!(hasher.hash_one(&ascending), hasher.hash_one(&descending));

  assert_ne!(ascending, ascending.removed(&Number("n"), &2));
  assert_ne!(ascending, ascending.removed(&Number("n"), &2).inserted(&Number("n"), 3));
  assert_ne!(Map::default(), Map::empty().set_all(&Number("n"), []));
}

#[test]
fn the_debug_text_shows_the_keys_and_values() {
  let map = Map::empty().inserted(&Number("n"), 1).inserted(&Text("t"), "a".to_owned());
  assert_eq!(format!("{map:?}"), r#"TypedMultiMap({"n": {1}, "t": {"a"}})"#);
}
