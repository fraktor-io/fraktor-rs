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

use std::hash::{BuildHasher, RandomState};
use std::process;
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(test)]
#[path = "retry_jitter_test.rs"]
mod tests;

/// Set once a seed is in its place.
static SEEDED: AtomicBool = AtomicBool::new(false);

/// Hands `seed` a value that differs between processes, unless this process
/// has a seed already.
///
/// The value comes from the standard library's per-process random keys, as
/// Pekko's `ThreadLocalRandom` differs between processes. `seed` stores it as
/// the seed of the kernel's back-off jitter, which this crate cannot name.
///
/// When this function returns, a seed is in its place, and a call that begins
/// after that does nothing. Nobody waits for that: calls that begin before the
/// first one has returned may each run their `seed`, and the last value stays.
/// So an application that wants a seed of its own sets it when no first
/// boundary is being made at the same time.
///
/// When `seed` panics, the process counts as not seeded, and the next call
/// runs its own.
pub fn seed_retry_jitter(seed: fn(u64)) {
  seed_unless_seeded(&SEEDED, seed);
}

fn seed_unless_seeded(seeded: &AtomicBool, seed: impl FnOnce(u64)) {
  // `Acquire` belongs to the `Release` below: who finds the mark finds the
  // seed as well.
  if !seeded.load(Ordering::Acquire) {
    seed(RandomState::new().hash_one(process::id()));
    seeded.store(true, Ordering::Release);
  }
}
