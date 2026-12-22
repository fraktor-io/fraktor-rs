// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Trait Law unit tests (`PartialEq`, `Eq`, `Hash`) for [`EventClass`].

use alloc::string::String;
use core::{
  any::TypeId,
  fmt,
  hash::{Hash, Hasher},
};
use std::collections::hash_map::DefaultHasher;

use super::EventClass;

trait MarkerEvent: Send + Sync {}

struct EventAlpha;
struct EventBeta;

struct Fnv1aHasher(u64);

impl Fnv1aHasher {
  fn new() -> Self {
    Self(0xcbf2_9ce4_8422_2325)
  }
}

impl Hasher for Fnv1aHasher {
  fn finish(&self) -> u64 {
    self.0
  }

  fn write(&mut self, bytes: &[u8]) {
    for &byte in bytes {
      self.0 ^= u64::from(byte);
      self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
    }
  }
}

fn deterministic_hashes<T: Hash>(value: &T) -> (u64, u64) {
  let mut std_hasher = DefaultHasher::new();
  value.hash(&mut std_hasher);
  let mut fnv_hasher = Fnv1aHasher::new();
  value.hash(&mut fnv_hasher);
  (std_hasher.finish(), fnv_hasher.finish())
}

fn assert_eq_hash_laws<T: Eq + Hash + fmt::Debug>(samples: &[T]) {
  for (i, a) in samples.iter().enumerate() {
    assert!(PartialEq::eq(a, a), "PartialEq reflexivity violated at index {i}: {a:?}");
    assert_eq!(deterministic_hashes(a), deterministic_hashes(a), "Hash determinism violated at index {i}: {a:?}");
    for (j, b) in samples.iter().enumerate() {
      let ab = a == b;
      let ba = b == a;
      assert_eq!(ab, ba, "PartialEq symmetry violated at ({i}, {j}): {a:?} vs {b:?}");
      if ab {
        assert_eq!(
          deterministic_hashes(a),
          deterministic_hashes(b),
          "Eq/Hash consistency violated at ({i}, {j}): {a:?} vs {b:?}"
        );
      }
      for (k, c) in samples.iter().enumerate() {
        if ab && b == c {
          assert!(a == c, "PartialEq transitivity violated at ({i}, {j}, {k}): {a:?}, {b:?}, {c:?}");
        }
      }
    }
  }
}

#[test]
fn event_class_satisfies_eq_and_hash_trait_laws() {
  let of_u32 = EventClass::of::<u32>();
  let by_id_u32 = EventClass::of_type_id(TypeId::of::<u32>());
  assert_eq!(of_u32, by_id_u32, "diagnostic name must not affect EventClass equality");
  assert_eq!(
    deterministic_hashes(&of_u32),
    deterministic_hashes(&by_id_u32),
    "diagnostic name must not affect EventClass hash"
  );

  let samples = [
    EventClass::any(),
    EventClass::any(),
    of_u32,
    by_id_u32,
    EventClass::of::<String>(),
    EventClass::of_type_id(TypeId::of::<String>()),
    EventClass::of::<EventAlpha>(),
    EventClass::of_type_id(TypeId::of::<EventAlpha>()),
    EventClass::of::<EventBeta>(),
    EventClass::of::<dyn MarkerEvent>(),
    EventClass::of_type_id(TypeId::of::<dyn MarkerEvent>()),
  ];

  assert_eq_hash_laws(&samples);
}
