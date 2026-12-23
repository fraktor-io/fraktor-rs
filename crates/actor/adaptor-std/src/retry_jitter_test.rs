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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

use super::seed_retry_jitter;

const THREADS: usize = 8;

static SEEDED: AtomicUsize = AtomicUsize::new(0);

fn count(_seed: u64) {
  thread::yield_now();
  SEEDED.fetch_add(1, Ordering::SeqCst);
}

#[test]
fn threads_seeding_at_once_all_return_after_one_seed() {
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
  let seen: Vec<usize> = handles.into_iter().map(|handle| handle.join().expect("no panic")).collect();

  assert_eq!(seen, [1; THREADS]);
}
