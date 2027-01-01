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

//! Unit tests for [`SenderThreadTrampoline`], whose queued jobs panic when they are dropped (#3953).

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor_port::DeadLetterTrampoline;

use super::SenderThreadTrampoline;

/// What a queued job carries. Two that panic in one unwind would end the process.
struct Held(u8, Arc<AtomicUsize>);

impl Drop for Held {
  fn drop(&mut self) {
    self.1.fetch_add(1, Ordering::SeqCst);
    panic!("the drop of {} panics (expected)", self.0);
  }
}

#[test]
fn a_panic_drops_each_queued_job_by_itself() {
  let trampoline = Arc::new(SenderThreadTrampoline::new());
  let (ran, dropped) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  let (nested, counts) = (Arc::clone(&trampoline), (Arc::clone(&ran), Arc::clone(&dropped)));
  let outcome = catch_unwind(AssertUnwindSafe(|| {
    trampoline.run(Box::new(move || {
      for number in [1, 2] {
        let (held, ran) = (Held(number, Arc::clone(&counts.1)), Arc::clone(&counts.0));
        nested.run(Box::new(move || {
          ran.fetch_add(1, Ordering::SeqCst);
          drop(held);
        }));
      }
      panic!("the first job panics (expected)");
    }));
  }));
  let payload = outcome.expect_err("the panic of the first job goes on");
  assert_eq!(payload.downcast_ref::<&str>(), Some(&"the first job panics (expected)"));
  assert_eq!((ran.load(Ordering::SeqCst), dropped.load(Ordering::SeqCst)), (0, 2));

  let later = Arc::clone(&ran);
  trampoline.run(Box::new(move || {
    later.fetch_add(1, Ordering::SeqCst);
  }));
  assert_eq!(ran.load(Ordering::SeqCst), 1, "the trampoline runs the next job");
}
