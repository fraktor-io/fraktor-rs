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
use std::sync::Once;

#[cfg(test)]
#[path = "retry_jitter_test.rs"]
mod tests;

/// Hands `seed` a value that differs between processes, once per process.
///
/// The value comes from the standard library's per-process random keys, as
/// Pekko's `ThreadLocalRandom` differs between processes. `seed` stores it as
/// the seed of the kernel's back-off jitter, which this crate cannot name.
/// A later call does nothing, and a concurrent one returns after the first
/// has stored the seed.
///
/// Only the `seed` of the first call in the process runs. It runs inside a
/// [`Once`], while concurrent callers wait, so it must:
///
/// - return at once, as a single atomic store does;
/// - take no lock;
/// - not call `seed_retry_jitter`, which would enter the same `Once` again and
///   deadlock or panic.
///
/// # Panics
///
/// Panics when `seed` panics. The `Once` is then poisoned, and every later
/// call panics too.
pub fn seed_retry_jitter(seed: fn(u64)) {
  static SEED_JITTER: Once = Once::new();
  SEED_JITTER.call_once(|| seed(RandomState::new().hash_one(process::id())));
}
