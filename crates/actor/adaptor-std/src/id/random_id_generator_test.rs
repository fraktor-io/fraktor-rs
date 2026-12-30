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

//! Unit tests for [`RandomIdGenerator`](super::RandomIdGenerator).

use alloc::collections::BTreeSet;
use alloc::string::ToString;
use std::thread;

use fraktor_actor_port::id::{IdGenerationError, IdGenerator, IdGeneratorPolicy};

use super::{DrawSources, RandomIdGenerator};

fn generator(policy: IdGeneratorPolicy) -> RandomIdGenerator {
  RandomIdGenerator::new(policy).expect("the entropy source gives seeds")
}

// The policies are kept; reading `policy()` back proves `new` stored
// the requested policy rather than falling back to another one.
#[test]
fn thread_local_random_is_kept() {
  assert_eq!(generator(IdGeneratorPolicy::ThreadLocalRandom).policy(), IdGeneratorPolicy::ThreadLocalRandom);
}

#[test]
fn secure_random_is_kept() {
  assert_eq!(generator(IdGeneratorPolicy::SecureRandom).policy(), IdGeneratorPolicy::SecureRandom);
}

#[test]
fn enhanced_double_hash_random_is_kept() {
  let policy = IdGeneratorPolicy::EnhancedDoubleHashRandom;
  assert_eq!(generator(policy).policy(), policy);
}

fn assert_varied_ids(generator: &RandomIdGenerator) {
  let ids: BTreeSet<_> = (0..64).map(|_| generator.next_id().expect("the generator produces an ID")).collect();
  assert!(ids.len() >= 2, "64 draws yielded only one ID: {ids:?}");
}

#[test]
fn the_thread_local_generator_produces_varied_ids() {
  assert_varied_ids(&generator(IdGeneratorPolicy::ThreadLocalRandom));
}

#[test]
fn the_secure_generator_produces_varied_ids() {
  assert_varied_ids(&generator(IdGeneratorPolicy::SecureRandom));
}

#[test]
fn the_enhanced_double_hash_generator_produces_varied_ids() {
  assert_varied_ids(&generator(IdGeneratorPolicy::EnhancedDoubleHashRandom));
}

#[test]
fn the_thread_local_generator_produces_varied_ids_when_shared_across_threads() {
  let generator = generator(IdGeneratorPolicy::ThreadLocalRandom);
  thread::scope(|scope| {
    let worker = scope.spawn(|| assert_varied_ids(&generator));
    assert_varied_ids(&generator);
    worker.join().expect("the worker generates varied IDs");
  });
}

// `next_id(&self)` must be callable from several threads at once, which the
// original's rustdoc promises.
#[test]
fn the_generator_is_send_and_sync() {
  fn assert_send_and_sync<T: Send + Sync>() {}
  assert_send_and_sync::<RandomIdGenerator>();
}

// The original maps a `nextInt(65536)` draw `x` to `x + Short.MinValue`. These
// three draws are the range ends and the point that maps to zero; an `as i16`
// cast without the offset, or an offset in the wrong direction, breaks them.
#[test]
fn a_draw_of_zero_maps_to_the_minimum() {
  assert_eq!(super::to_id(0), i16::MIN);
}

#[test]
fn a_draw_of_32768_maps_to_zero() {
  assert_eq!(super::to_id(32768), 0);
}

#[test]
fn a_draw_of_65535_maps_to_the_maximum() {
  assert_eq!(super::to_id(65535), i16::MAX);
}

// Every `u16` draw must map into `i16` without panicking; the cast is the only
// step, so this guards against a subtraction done in the narrower type.
#[test]
fn every_draw_maps_into_the_short_range() {
  for draw in u16::MIN..=u16::MAX {
    let id = super::to_id(draw);
    assert_eq!(i32::from(id), i32::from(draw) - 32768);
  }
}

#[test]
fn the_entropy_error_names_the_failure() {
  assert!(!IdGenerationError::EntropyUnavailable.to_string().is_empty());
}

// The first ids that Pekko v2.0.0 gives for the seeds 1 and 2.
const PEKKO_IDS_OF_1_2: [i16; 4] = [1, -1, -2, -1];

// Controlled sources that return fixed, different draws, so a test can tell
// which source a policy read without depending on random values.
const CONTROLLED: DrawSources = DrawSources { thread_local: || 1, secure: || Ok(2), seeds: || Ok((1, 2)) };

// Both sources of the operating system fail.
const FAILING_SECURE: DrawSources = DrawSources {
  thread_local: || 1,
  secure: || Err(IdGenerationError::EntropyUnavailable),
  seeds: || Err(IdGenerationError::EntropyUnavailable),
};

#[test]
fn thread_local_random_reads_the_thread_local_source() {
  assert_eq!(generator(IdGeneratorPolicy::ThreadLocalRandom).next_id_from(&CONTROLLED), Ok(super::to_id(1)));
}

#[test]
fn secure_random_reads_the_secure_source() {
  assert_eq!(generator(IdGeneratorPolicy::SecureRandom).next_id_from(&CONTROLLED), Ok(super::to_id(2)));
}

// A failing secure source is reported as is; the thread-local source is not
// used in its place.
#[test]
fn a_secure_source_failure_is_returned_without_falling_back() {
  assert_eq!(
    generator(IdGeneratorPolicy::SecureRandom).next_id_from(&FAILING_SECURE),
    Err(IdGenerationError::EntropyUnavailable)
  );
}

// Fixed seeds give the ids that Pekko v2.0.0 gives for them, whatever the other sources hold.
#[test]
fn enhanced_double_hash_random_hashes_its_seeds() {
  let generator = RandomIdGenerator::seeded_from(IdGeneratorPolicy::EnhancedDoubleHashRandom, &CONTROLLED)
    .expect("the controlled source gives seeds");
  let ids = [(); 4].map(|()| generator.next_id_from(&FAILING_SECURE).expect("an id needs no source"));
  assert_eq!(ids, PEKKO_IDS_OF_1_2);
}

// A missing seed is an error of `new`, and no other policy takes its place.
#[test]
fn a_missing_seed_is_an_error_of_new() {
  let made = RandomIdGenerator::seeded_from(IdGeneratorPolicy::EnhancedDoubleHashRandom, &FAILING_SECURE);
  assert_eq!(made.map(|generator| generator.policy()), Err(IdGenerationError::EntropyUnavailable));
}
