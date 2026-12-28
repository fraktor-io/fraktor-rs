// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Deterministic Trait Law tests (`PartialEq`, `Eq`, `Hash`) and negative
//! controls for typed core key types ([`TimerKey`] and [`ServiceKey`]).

use core::{
  any::Any,
  fmt,
  hash::{Hash, Hasher},
};
use std::collections::hash_map::DefaultHasher;
use std::panic;

use fraktor_actor_typed_kernel::receptionist::ServiceKey;
use fraktor_actor_typed_kernel::timer::TimerKey;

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

fn panic_message<F: FnOnce() + panic::UnwindSafe>(f: F) -> String {
  let payload = panic::catch_unwind(f).expect_err("broken implementation must fail trait law helper");
  if let Some(msg) = payload.downcast_ref::<String>() {
    msg.clone()
  } else if let Some(msg) = payload.downcast_ref::<&'static str>() {
    String::from(*msg)
  } else {
    String::from("<non-string panic>")
  }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CustomKeyA(u32);

#[derive(Debug, PartialEq, Eq, Hash)]
struct CustomKeyB(u32);

struct ProtocolAlpha;
struct ProtocolBeta;

#[test]
fn timer_key_satisfies_eq_and_hash_trait_laws() {
  let str_alpha = TimerKey::from("alpha");
  let cloned_alpha = str_alpha.clone();
  let owned_alpha = TimerKey::new(String::from("alpha"));
  assert_eq!(str_alpha, owned_alpha);
  assert_ne!(TimerKey::new(1_u32), TimerKey::new(1_u64));
  assert_ne!(TimerKey::new(CustomKeyA(1)), TimerKey::new(CustomKeyB(1)));

  let samples = vec![
    str_alpha,
    cloned_alpha,
    owned_alpha,
    TimerKey::from(""),
    TimerKey::from(""),
    TimerKey::from("beta"),
    TimerKey::from("1"),
    TimerKey::new(0_u32),
    TimerKey::new(1_u32),
    TimerKey::new(1_u32),
    TimerKey::new(u32::MAX),
    TimerKey::new(1_u64),
    TimerKey::new(1_i32),
    TimerKey::new(CustomKeyA(1)),
    TimerKey::new(CustomKeyA(1)),
    TimerKey::new(CustomKeyA(2)),
    TimerKey::new(CustomKeyB(1)),
  ];

  assert_eq_hash_laws(&samples);
}

#[test]
fn service_key_satisfies_eq_and_hash_trait_laws() {
  let typed_alpha_svc = ServiceKey::<ProtocolAlpha>::new("svc");
  let typed_alpha_svc_clone = typed_alpha_svc.clone();
  let typed_alpha_svc_fresh = ServiceKey::<ProtocolAlpha>::new("svc");
  let typed_alpha_empty = ServiceKey::<ProtocolAlpha>::new("");
  let typed_alpha_other = ServiceKey::<ProtocolAlpha>::new("other");
  let typed_beta_svc = ServiceKey::<ProtocolBeta>::new("svc");

  let typed_samples = vec![
    typed_alpha_svc.clone(),
    typed_alpha_svc_clone,
    typed_alpha_svc_fresh,
    typed_alpha_empty.clone(),
    ServiceKey::<ProtocolAlpha>::new(""),
    typed_alpha_other.clone(),
  ];
  assert_eq_hash_laws(&typed_samples);

  let erased_samples: Vec<ServiceKey<Box<dyn Any + Send>>> = vec![
    typed_alpha_svc.to_any(),
    ServiceKey::<ProtocolAlpha>::new("svc").to_any(),
    typed_alpha_empty.to_any(),
    typed_alpha_other.to_any(),
    typed_beta_svc.to_any(),
    ServiceKey::<ProtocolBeta>::new("svc").to_any(),
    ServiceKey::<ProtocolBeta>::new("").to_any(),
    ServiceKey::<ProtocolBeta>::new("other").to_any(),
  ];
  assert_eq_hash_laws(&erased_samples);

  let erased_alpha = typed_alpha_svc.to_any();
  let erased_beta = typed_beta_svc.to_any();
  assert!(typed_alpha_svc == erased_alpha);
  assert!(erased_alpha == typed_alpha_svc);
  assert_eq!(deterministic_hashes(&typed_alpha_svc), deterministic_hashes(&erased_alpha));
  assert!(typed_alpha_svc != typed_beta_svc);
  assert!(typed_beta_svc != typed_alpha_svc);
  assert!(typed_alpha_svc != erased_beta);
  assert!(erased_beta != typed_alpha_svc);
}

#[test]
fn eq_hash_law_helper_rejects_broken_implementations() {
  #[derive(Debug)]
  struct NonReflexive(u8);
  impl PartialEq for NonReflexive {
    fn eq(&self, _other: &Self) -> bool {
      false
    }
  }
  impl Eq for NonReflexive {}
  impl Hash for NonReflexive {
    fn hash<H: Hasher>(&self, state: &mut H) {
      self.0.hash(state);
    }
  }

  #[derive(Debug)]
  struct Asymmetric(u8);
  impl PartialEq for Asymmetric {
    fn eq(&self, other: &Self) -> bool {
      self.0 <= other.0
    }
  }
  impl Eq for Asymmetric {}
  impl Hash for Asymmetric {
    fn hash<H: Hasher>(&self, state: &mut H) {
      0_u8.hash(state);
    }
  }

  #[derive(Debug)]
  struct NonTransitive(u8);
  impl PartialEq for NonTransitive {
    fn eq(&self, other: &Self) -> bool {
      self.0.abs_diff(other.0) <= 1
    }
  }
  impl Eq for NonTransitive {}
  impl Hash for NonTransitive {
    fn hash<H: Hasher>(&self, state: &mut H) {
      0_u8.hash(state);
    }
  }

  #[derive(Debug)]
  struct BrokenHash(u8);
  impl PartialEq for BrokenHash {
    fn eq(&self, other: &Self) -> bool {
      self.0 % 2 == other.0 % 2
    }
  }
  impl Eq for BrokenHash {}
  impl Hash for BrokenHash {
    fn hash<H: Hasher>(&self, state: &mut H) {
      self.0.hash(state);
    }
  }

  let msg = panic_message(|| assert_eq_hash_laws(&[NonReflexive(0)]));
  assert!(msg.contains("PartialEq reflexivity"), "unexpected message: {msg}");

  let msg = panic_message(|| assert_eq_hash_laws(&[Asymmetric(0), Asymmetric(1)]));
  assert!(msg.contains("PartialEq symmetry"), "unexpected message: {msg}");

  let msg = panic_message(|| assert_eq_hash_laws(&[NonTransitive(0), NonTransitive(1), NonTransitive(2)]));
  assert!(msg.contains("PartialEq transitivity"), "unexpected message: {msg}");

  let msg = panic_message(|| assert_eq_hash_laws(&[BrokenHash(0), BrokenHash(2)]));
  assert!(msg.contains("Eq/Hash consistency"), "unexpected message: {msg}");
}
