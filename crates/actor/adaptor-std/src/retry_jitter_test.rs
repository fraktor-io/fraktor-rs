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

use std::panic;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

use super::{seed_retry_jitter, seed_unless_seeded};

mod retry_jitter_mbt_test;

const THREADS: usize = 8;

static SEEDED: AtomicUsize = AtomicUsize::new(0);

fn count(_seed: u64) {
  thread::yield_now();
  SEEDED.fetch_add(1, Ordering::SeqCst);
}

#[test]
fn threads_seeding_at_once_all_return_after_a_seed_and_later_calls_seed_no_more() {
  let barrier = Arc::new(Barrier::new(THREADS));
  let handles: Vec<_> = (0..THREADS)
    .map(|_| {
      let barrier = Arc::clone(&barrier);
      thread::spawn(move || {
        barrier.wait();
        seed_retry_jitter(count);
        SEEDED.load(Ordering::SeqCst)
      })
    })
    .collect();
  let mut seen = Vec::with_capacity(THREADS);
  for handle in handles {
    seen.push(handle.join().expect("no panic"));
  }
  assert!(seen.iter().all(|&seeds| seeds > 0), "a call returned before there was a seed: {seen:?}");

  let seeds = SEEDED.load(Ordering::SeqCst);
  seed_retry_jitter(count);
  assert_eq!(SEEDED.load(Ordering::SeqCst), seeds);
}

#[test]
fn the_call_after_a_seed_that_panicked_seeds() {
  let seeded = AtomicBool::new(false);
  panic::catch_unwind(|| seed_unless_seeded(&seeded, |_| panic::resume_unwind(Box::new("the seed is not stored"))))
    .expect_err("the panic reaches the caller");

  let mut seeds = 0;
  seed_unless_seeded(&seeded, |_| seeds += 1);
  seed_unless_seeded(&seeded, |_| seeds += 1);
  assert_eq!(seeds, 1);
}
