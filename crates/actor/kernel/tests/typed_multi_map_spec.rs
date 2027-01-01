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

//! Port of Pekko's `TypedMultiMapSpec`.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala-2/org/apache/pekko/util/TypedMultiMapSpec.scala
//
// The original's six cases under "A TypedMultiMap must" are kept as one test
// each, in the original order and with the original name as a comment.
//
// `Key[T]` is a subtype of `AbstractKey` in the original. Here `Key<V>` borrows
// the `AbstractKey` that it stands for.
//
// The last two cases of the original say that a call with a `MyValue[Long]`
// for a `Key[Int]` does not compile. A test cannot hold code that does not
// compile, so each of them reads the value type that the method takes for a
// `Key<i32>` from the signature of the method: it is `MyValue<i32>` and no other
// type. The calls themselves are `compile_fail` examples in the documentation of
// `TypedMultiMap::inserted` and `TypedMultiMap::removed`.

mod support {
  mod plain_host;
}

use std::{any::TypeId, borrow::Borrow, collections::BTreeSet, fmt::Debug, marker::PhantomData};

use fraktor_actor_kernel::kernel::collections::typed_multi_map::{TypeFunction, TypedMultiMap};

/// What every key is kept as.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct AbstractKey(i64);

struct Key<V>(AbstractKey, PhantomData<V>);

impl<V> Borrow<AbstractKey> for Key<V> {
  fn borrow(&self) -> &AbstractKey {
    &self.0
  }
}

fn key(number: i32) -> Key<i32> {
  Key(AbstractKey(number.into()), PhantomData)
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct MyValue<V>(V);

struct Kv;

impl<V: Debug + Eq + Send + Sync + 'static> TypeFunction<Key<V>> for Kv {
  type Value = MyValue<V>;
}

type Map = TypedMultiMap<AbstractKey, Kv>;

fn values_of(map: &Map, number: i32) -> BTreeSet<MyValue<i32>> {
  map.get(&key(number)).copied().collect()
}

fn values<const N: usize>(numbers: [i32; N]) -> BTreeSet<MyValue<i32>> {
  numbers.map(MyValue).into()
}

fn key_set(map: &Map) -> BTreeSet<AbstractKey> {
  map.key_set().copied().collect()
}

// "retain and remove values for the same key"
#[test]
fn retain_and_remove_values_for_the_same_key() {
  let m1 = Map::empty();
  let m2 = m1.inserted(&key(1), MyValue(42));
  assert_eq!(values_of(&m2, 1), values([42]));
  assert_eq!(values_of(&m2.removed(&key(1), &MyValue(42)), 1), values([]));
  let m3 = m2.inserted(&key(1), MyValue(43));
  assert_eq!(values_of(&m3, 1), values([42, 43]));
  assert_eq!(values_of(&m3.removed(&key(1), &MyValue(42)), 1), values([43]));
}

// "retain and remove values for multiple keys"
#[test]
fn retain_and_remove_values_for_multiple_keys() {
  let m1 = Map::empty();
  let m2 = m1.inserted(&key(1), MyValue(42)).inserted(&key(2), MyValue(43));
  assert_eq!(values_of(&m2, 1), values([42]));
  assert_eq!(values_of(&m2.removed(&key(1), &MyValue(42)), 1), values([]));
  assert_eq!(values_of(&m2, 2), values([43]));
  assert_eq!(values_of(&m2.removed(&key(1), &MyValue(42)), 2), values([43]));
}

// "remove a value from all keys"
#[test]
fn remove_a_value_from_all_keys() {
  let m1 = Map::empty();
  let m2 = m1.inserted(&key(1), MyValue(42)).inserted(&key(2), MyValue(43)).inserted(&key(2), MyValue(42));
  let m3 = m2.value_removed(&MyValue(42));
  assert_eq!(values_of(&m3, 1), values([]));
  assert_eq!(values_of(&m3, 2), values([43]));
  assert_eq!(key_set(&m3), BTreeSet::from([AbstractKey(2)]));
}

// "remove all values from a key"
#[test]
fn remove_all_values_from_a_key() {
  let m1 = Map::empty();
  let m2 = m1.inserted(&key(1), MyValue(42)).inserted(&key(2), MyValue(43)).inserted(&key(2), MyValue(42));
  let m3 = m2.key_removed(&key(1));
  assert_eq!(values_of(&m3, 1), values([]));
  assert_eq!(values_of(&m3, 2), values([42, 43]));
  assert_eq!(key_set(&m3), BTreeSet::from([AbstractKey(2)]));
}

// "reject invalid insertions"
#[test]
fn reject_invalid_insertions() {
  /// The type of the value that `insert` takes.
  fn taken<V: 'static>(_insert: fn(&Map, &Key<i32>, V) -> Map) -> TypeId {
    TypeId::of::<V>()
  }
  assert_eq!(taken(Map::inserted), TypeId::of::<MyValue<i32>>());
  assert_ne!(taken(Map::inserted), TypeId::of::<MyValue<i64>>());
}

// "reject invalid removals"
#[test]
fn reject_invalid_removals() {
  /// The type of the value that `remove` takes.
  fn taken<V: 'static>(_remove: fn(&Map, &Key<i32>, &V) -> Map) -> TypeId {
    TypeId::of::<V>()
  }
  assert_eq!(taken(Map::removed), TypeId::of::<MyValue<i32>>());
  assert_ne!(taken(Map::removed), TypeId::of::<MyValue<i64>>());
}
