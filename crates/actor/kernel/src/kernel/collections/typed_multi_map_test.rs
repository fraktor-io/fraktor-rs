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
use std::hash::{BuildHasher, RandomState};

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
fn an_equal_key_of_another_type_does_not_show_values_of_the_wrong_type() {
  let map = Map::empty().inserted(&Number("k"), 1).inserted(&Text("k"), "a".to_owned());
  assert_eq!(numbers(&map, "k"), [1]);
  assert_eq!(map.get(&Text("k")).collect::<Vec<_>>(), ["a"]);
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
