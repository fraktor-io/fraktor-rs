// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An identifier generator that draws DNS message ids from randomness.

use core::cell::Cell;
use core::hash::BuildHasher;
use core::hash::Hasher;

use fraktor_actor_port::id::{IdGenerationError, IdGenerator, IdGeneratorPolicy};

use super::EnhancedDoubleHashGenerator;

#[cfg(test)]
#[path = "random_id_generator_test.rs"]
mod tests;

// The increment added to the per-thread state on each draw, as in the
// SplitMix-style state of Java's `ThreadLocalRandom`.
use std::collections::hash_map::RandomState;
const THREAD_LOCAL_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;

thread_local! {
  /// The current thread's pseudo-random state, created on first use.
  static THREAD_LOCAL_STATE: Cell<Option<u64>> = const { Cell::new(None) };
}

/// Produces DNS message identifiers from a pseudo-random or secure source.
///
/// Mirrors the original's `IdGenerator(policy)`. `new` keeps the requested policy.
/// `ThreadLocalRandom` and `SecureRandom` draw each id and follow the original's
/// `(rand.nextInt(65536) + Short.MinValue).toShort` mapping.
/// `EnhancedDoubleHashRandom` draws two seeds once and hashes them.
#[derive(Debug)]
pub struct RandomIdGenerator {
  policy: RandomSource,
}

#[derive(Debug)]
enum RandomSource {
  ThreadLocalRandom,
  SecureRandom,
  EnhancedDoubleHash(EnhancedDoubleHashGenerator),
}

impl RandomIdGenerator {
  /// Creates a generator for `policy`.
  ///
  /// # Errors
  ///
  /// Returns [`IdGenerationError::EntropyUnavailable`] when `policy` is
  /// [`IdGeneratorPolicy::EnhancedDoubleHashRandom`] and the operating system's
  /// entropy source gives no seeds.
  pub fn new(policy: IdGeneratorPolicy) -> Result<Self, IdGenerationError> {
    Self::seeded_from(policy, &SYSTEM_SOURCES)
  }

  fn seeded_from(policy: IdGeneratorPolicy, sources: &DrawSources) -> Result<Self, IdGenerationError> {
    let policy = match policy {
      | IdGeneratorPolicy::ThreadLocalRandom => RandomSource::ThreadLocalRandom,
      | IdGeneratorPolicy::SecureRandom => RandomSource::SecureRandom,
      | IdGeneratorPolicy::EnhancedDoubleHashRandom => {
        let (index, increment) = (sources.seeds)()?;
        RandomSource::EnhancedDoubleHash(EnhancedDoubleHashGenerator::new(index, increment))
      },
    };
    Ok(Self { policy })
  }

  /// Returns the policy this generator uses.
  pub fn policy(&self) -> IdGeneratorPolicy {
    match self.policy {
      | RandomSource::ThreadLocalRandom => IdGeneratorPolicy::ThreadLocalRandom,
      | RandomSource::SecureRandom => IdGeneratorPolicy::SecureRandom,
      | RandomSource::EnhancedDoubleHash(_) => IdGeneratorPolicy::EnhancedDoubleHashRandom,
    }
  }

  fn next_id_from(&self, sources: &DrawSources) -> Result<i16, IdGenerationError> {
    let draw = match &self.policy {
      | RandomSource::ThreadLocalRandom => (sources.thread_local)(),
      | RandomSource::SecureRandom => (sources.secure)()?,
      | RandomSource::EnhancedDoubleHash(generator) => return generator.next_id(),
    };
    Ok(to_id(draw))
  }
}

impl IdGenerator for RandomIdGenerator {
  fn next_id(&self) -> Result<i16, IdGenerationError> {
    self.next_id_from(&SYSTEM_SOURCES)
  }
}

// The sources of the draws, one per policy. Production uses
// `SYSTEM_SOURCES`; unit tests pass controlled sources to tell which one a
// policy reads and that a failing source's error comes back unchanged.
struct DrawSources {
  thread_local: fn() -> u16,
  secure: fn() -> Result<u16, IdGenerationError>,
  seeds: fn() -> Result<(i64, i64), IdGenerationError>,
}

const SYSTEM_SOURCES: DrawSources =
  DrawSources { thread_local: next_thread_local_draw, secure: next_secure_draw, seeds: next_seeds };

// The original adds `Short.MinValue` (-32768) to a `nextInt(65536)` draw.
fn to_id(draw: u16) -> i16 {
  (i32::from(draw) - 32768) as i16
}

// One draw from this thread's SplitMix-style state, seeded on first use.
fn next_thread_local_draw() -> u16 {
  THREAD_LOCAL_STATE.with(|state| {
    let current = state.get().unwrap_or_else(seed);
    let next = current.wrapping_add(THREAD_LOCAL_GAMMA);
    state.set(Some(next));
    (mix32(next) & 0xFFFF) as u16
  })
}

// The original's `mix32` over the SplitMix output.
fn mix32(mut value: u64) -> u32 {
  value = (value ^ (value >> 33)).wrapping_mul(0x62A9_D9ED_7997_05F5);
  ((value ^ (value >> 28)).wrapping_mul(0xCB24_D0A5_C88C_35B3) >> 32) as u32
}

// A fresh per-thread seed, from the standard library's random hasher key.
fn seed() -> u64 {
  RandomState::new().build_hasher().finish()
}

// Two bytes from the operating system's entropy source, as the original's
// `nextInt(65536)` draw.
fn next_secure_draw() -> Result<u16, IdGenerationError> {
  let mut bytes = [0_u8; 2];
  getrandom::fill(&mut bytes).map_err(|_| IdGenerationError::EntropyUnavailable)?;
  Ok(u16::from_ne_bytes(bytes))
}

// Sixteen bytes from the operating system's entropy source, as the original's
// two `nextLong` draws from a `SecureRandom`.
fn next_seeds() -> Result<(i64, i64), IdGenerationError> {
  let (mut index, mut increment) = ([0_u8; 8], [0_u8; 8]);
  for seed in [&mut index, &mut increment] {
    getrandom::fill(seed).map_err(|_| IdGenerationError::EntropyUnavailable)?;
  }
  Ok((i64::from_ne_bytes(index), i64::from_ne_bytes(increment)))
}
