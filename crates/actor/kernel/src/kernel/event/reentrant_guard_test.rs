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

use crate::kernel::tests::dilated;
use std::{sync::mpsc, thread, time::Duration};

use super::ReentrantGuard;
use crate::kernel::sync::Arc;

#[test]
fn the_holding_context_enters_again_and_leaves_once_per_entry() {
  let guard = ReentrantGuard::new();
  let outer = guard.enter(Some(1));
  let inner = guard.try_enter(Some(1)).expect("the holder enters again");
  assert!(guard.try_enter(Some(2)).is_none(), "another context waits while the holder is inside");
  drop(inner);
  assert!(guard.try_enter(Some(2)).is_none(), "the holder still holds the guard after leaving the inner entry");
  drop(outer);
  assert!(guard.try_enter(Some(2)).is_some(), "the guard is free once the holder left every entry");
}

#[test]
fn another_thread_waits_until_the_holder_leaves() {
  let guard = Arc::new(ReentrantGuard::new());
  let held = guard.enter(Some(1));
  let (entered, entries) = mpsc::channel();
  let waiter = {
    let guard = guard.clone();
    thread::spawn(move || {
      let _entered = guard.enter(Some(2));
      entered.send(()).expect("the test is still waiting");
    })
  };
  assert!(
    entries.recv_timeout(dilated(Duration::from_millis(100))).is_err(),
    "the other context waits while the guard is held"
  );
  drop(held);
  entries.recv_timeout(dilated(Duration::from_secs(10))).expect("the other context enters once the holder left");
  waiter.join().expect("the waiting thread ends");
}

#[test]
#[should_panic(expected = "re-entrant or concurrent use cannot be told apart")]
fn a_caller_that_names_no_context_fails_on_a_held_guard() {
  let guard = ReentrantGuard::new();
  let _held = guard.enter(None);
  let _again = guard.enter(None);
}

#[test]
fn a_caller_that_names_no_context_enters_a_free_guard() {
  let guard = ReentrantGuard::new();
  drop(guard.enter(None));
  assert!(guard.try_enter(Some(1)).is_some(), "leaving frees the guard");
}
