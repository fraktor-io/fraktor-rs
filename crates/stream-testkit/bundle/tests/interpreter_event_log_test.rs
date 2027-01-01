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

//! No code of the user runs while the event log of `GraphInterpreterSpecKit` is locked (#4037).
//!
//! An error or an element that looks at the log would wait for itself. Pekko's log is an unlocked field
//! (`GraphInterpreterSpecKit.scala:366-374`), so there it can look at any time.

use std::{
  error::Error,
  fmt::{Debug, Display, Formatter, Result as FmtResult},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_stream_kernel::kernel::{error::StreamError, interpreter::GraphInterpreter};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

/// Looks at the event log in its `Debug` and in its `Drop`, and counts how often the log was free and how
/// often it was locked. It does not wait for the lock, because a red test would never end.
struct LooksAtTheLog {
  is_free: Box<dyn Fn() -> bool + Send + Sync>,
  counts: Arc<Counts>,
}

#[derive(Default)]
struct Counts {
  free: AtomicUsize,
  locked: AtomicUsize,
}

impl Counts {
  fn get(&self) -> (usize, usize) {
    (self.free.load(Ordering::SeqCst), self.locked.load(Ordering::SeqCst))
  }
}

impl LooksAtTheLog {
  fn of(kit: &GraphInterpreterSpecKit, counts: &Arc<Counts>) -> Self {
    let log = Arc::downgrade(&kit.event_log());
    let is_free = move || log.upgrade().is_some_and(|log| log.try_lock().is_ok());
    Self { is_free: Box::new(is_free), counts: counts.clone() }
  }

  fn look(&self) {
    let count = if (self.is_free)() { &self.counts.free } else { &self.counts.locked };
    count.fetch_add(1, Ordering::SeqCst);
  }
}

impl Debug for LooksAtTheLog {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    self.look();
    formatter.write_str("LooksAtTheLog")
  }
}

impl Display for LooksAtTheLog {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    formatter.write_str("LooksAtTheLog")
  }
}

impl Error for LooksAtTheLog {}

impl Drop for LooksAtTheLog {
  fn drop(&mut self) {
    self.look();
  }
}

/// A kit whose log holds the only reference to two errors that look at it.
fn kit_with_errors() -> (GraphInterpreterSpecKit, Arc<Counts>) {
  let kit = GraphInterpreterSpecKit::from_interpreter(GraphInterpreter::new(Vec::new(), Vec::new()), Arc::default());
  let counts = Arc::default();
  let failure = StreamError::from_error(LooksAtTheLog::of(&kit, &counts));
  let cause = StreamError::from_error(LooksAtTheLog::of(&kit, &counts));
  let log = kit.event_log();
  log.lock().unwrap().push(InterpreterTestEvent::OnError("downstream".into(), failure));
  log.lock().unwrap().push(InterpreterTestEvent::Cancel("upstream".into(), Some(cause)));
  (kit, counts)
}

#[test]
fn clear_events_drops_the_errors_outside_the_lock() {
  let (mut kit, counts) = kit_with_errors();
  kit.clear_events();
  assert_eq!(counts.get(), (2, 0), "each error sees a free log");
  assert!(kit.last_events().is_empty());
}

#[test]
fn last_events_hands_the_errors_out_of_the_lock() {
  let (mut kit, counts) = kit_with_errors();
  let events = kit.last_events();
  assert_eq!((events.len(), counts.get()), (2, (0, 0)));
  drop(events);
  assert_eq!(counts.get(), (2, 0), "each error sees a free log");
}

#[test]
fn a_probe_formats_an_element_outside_the_lock() {
  let counts = Arc::default();
  let mut kit = GraphInterpreterSpecKit::one_bounded::<LooksAtTheLog>(Vec::new());
  kit.request_downstream(1, 10);
  kit.clear_events();
  let element = LooksAtTheLog::of(&kit, &counts);
  kit.push_upstream(0, element, 10);
  assert_eq!(counts.get(), (2, 0), "its `Debug` and its `Drop` see a free log");
  assert_eq!(kit.last_events().len(), 1);
}
