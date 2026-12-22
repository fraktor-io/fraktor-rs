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

//! Tests of the reentrant monitor on the test host, which names each
//! thread: the holder enters again at once, another thread waits until the
//! outermost section ends, and a section that unwinds leaves the monitor.

use crate::kernel::tests::dilated;
use std::{
  panic::{self, AssertUnwindSafe},
  sync::{mpsc, Arc},
  thread,
  time::Duration,
};

use super::ReentrantMonitor;

const PATIENCE: Duration = Duration::from_secs(5);
const WINDOW: Duration = Duration::from_millis(200);

// A thread that never returns is left behind instead of joined, so a
// monitor that does not let its holder enter again fails the test rather
// than hanging it.
#[test]
fn the_holder_enters_again_and_the_monitor_is_free_after_the_outermost_section() {
  let monitor = Arc::new(ReentrantMonitor::new());
  let (done_tx, done_rx) = mpsc::channel();
  let nested = Arc::clone(&monitor);
  thread::spawn(move || {
    let value = nested.enter(|| nested.enter(|| nested.enter(|| 3)));
    done_tx.send(value).expect("report the nested value");
  });
  assert_eq!(done_rx.recv_timeout(dilated(PATIENCE)), Ok(3), "entering again from the holder returned");
  assert!(!monitor.is_held(), "the outermost section freed the monitor");
}

#[test]
fn another_thread_waits_until_the_outermost_section_ends() {
  let monitor = Arc::new(ReentrantMonitor::new());
  let (inner_left_tx, inner_left_rx) = mpsc::channel::<()>();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  let (entered_tx, entered_rx) = mpsc::channel::<()>();
  let held = Arc::clone(&monitor);
  thread::spawn(move || {
    held.enter(|| {
      held.enter(|| {});
      inner_left_tx.send(()).expect("report that the inner section ended");
      release_rx.recv().expect("wait for the release signal");
    });
  });
  inner_left_rx.recv_timeout(dilated(PATIENCE)).expect("the holder left its inner section");
  let other = Arc::clone(&monitor);
  thread::spawn(move || other.enter(|| entered_tx.send(()).expect("report the entry")));

  let early = entered_rx.recv_timeout(dilated(WINDOW)).is_ok();
  release_tx.send(()).expect("release the holder");
  assert!(!early, "another thread entered while the holder was still in its outer section");
  entered_rx.recv_timeout(dilated(PATIENCE)).expect("the other thread enters once the holder is out");
}

#[test]
fn a_section_that_unwinds_leaves_the_monitor() {
  let monitor = Arc::new(ReentrantMonitor::new());
  let (unwound_tx, unwound_rx) = mpsc::channel();
  let nested = Arc::clone(&monitor);
  thread::spawn(move || {
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      nested.enter(|| nested.enter(|| panic!("section failed")));
    }));
    unwound_tx.send(outcome.is_err()).expect("report the unwind");
  });
  assert_eq!(unwound_rx.recv_timeout(dilated(PATIENCE)), Ok(true), "the panic itself propagates");
  assert!(!monitor.is_held(), "both sections left the monitor while unwinding");
  let (done_tx, done_rx) = mpsc::channel();
  let other = Arc::clone(&monitor);
  thread::spawn(move || done_tx.send(other.enter(|| 1)).expect("report the entry"));
  assert_eq!(done_rx.recv_timeout(dilated(PATIENCE)), Ok(1), "another thread enters after the unwind");
}
