// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::{string::String, vec::Vec};
use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Barrier,
  thread,
};

pub const EXHAUSTION_START: u64 = u64::MAX - 1;
pub const CARRY_START: u64 = 0xffff_ffff;
pub const LIST_PANIC: &str = "fewer than 2^64 lists are created: 18446744073709551615";

pub fn wrapping(take: impl Fn() -> u64) {
  assert_eq!([take(), take(), take()], [EXHAUSTION_START, u64::MAX, 0]);
}

pub fn exhaustion(take: impl Fn() -> u64, read: impl Fn() -> u64, message: Option<&str>) {
  assert_eq!(take(), EXHAUSTION_START);
  assert_eq!(read(), u64::MAX);
  for attempt in [2, 3] {
    let panic = catch_unwind(AssertUnwindSafe(&take)).expect_err("allocation must panic at MAX");
    if let Some(expected) = message {
      let actual = panic.downcast_ref::<String>().map(String::as_str).or_else(|| panic.downcast_ref::<&str>().copied());
      assert_eq!(actual, Some(expected), "panic text on attempt {attempt}");
    }
    assert_eq!(read(), u64::MAX, "counter after attempt {attempt}");
  }
}

pub fn carry(take: impl Fn() -> u64) {
  assert_eq!([take(), take()], [CARRY_START, 0x1_0000_0000]);
}

pub fn concurrent(take: impl Fn() -> u64 + Sync) {
  const THREADS: usize = 4;
  const PER_THREAD: usize = 1024;
  let start = Barrier::new(THREADS);
  let mut values = thread::scope(|scope| {
    let workers: Vec<_> = (0..THREADS)
      .map(|_| {
        scope.spawn(|| {
          start.wait();
          (0..PER_THREAD).map(|_| take()).collect::<Vec<_>>()
        })
      })
      .collect();
    workers.into_iter().flat_map(|worker| worker.join().expect("allocator thread panicked")).collect::<Vec<_>>()
  });
  values.sort_unstable();
  assert_eq!(values, (CARRY_START..CARRY_START + (THREADS * PER_THREAD) as u64).collect::<Vec<_>>());
}
