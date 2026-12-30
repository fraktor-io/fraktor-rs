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

use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;

use tracing_core::dispatcher::{self, Dispatch};
use tracing_core::event::Event;
use tracing_core::metadata::{Level, Metadata};
use tracing_core::span;
use tracing_core::subscriber::{Interest, Subscriber};

use super::{callsite, fallbacks_in, leak, table, Fallbacks, RuntimeCallsite, FALLBACK_TARGET, MAX_SHAPE_BYTES};

mod runtime_callsite_mbt_test;

const THREADS: usize = 8;

/// Keeps the tests of this process apart, since they share one table, and
/// empties it for the caller.
fn own_table() -> MutexGuard<'static, ()> {
  static TURN: Mutex<()> = Mutex::new(());
  let turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
  table().lock().unwrap_or_else(PoisonError::into_inner).clear();
  turn
}

fn shapes_of(target: &str) -> usize {
  table().lock().unwrap_or_else(PoisonError::into_inner).keys().filter(|shape| shape.target == target).count()
}

/// A subscriber that wants every event of one target and counts what it gets.
struct Listener {
  target: &'static str,
  registered: AtomicUsize,
  asked: AtomicUsize,
  events: AtomicUsize,
  /// Runs while a callsite of the target is registered.
  on_register: Box<dyn Fn() + Send + Sync>,
}

impl Listener {
  fn new(target: &'static str, on_register: impl Fn() + Send + Sync + 'static) -> Arc<Self> {
    let on_register = Box::new(on_register);
    Arc::new(Self { target, registered: 0.into(), asked: 0.into(), events: 0.into(), on_register })
  }

  fn counts(&self) -> [usize; 3] {
    [&self.registered, &self.asked, &self.events].map(|count| count.load(Ordering::SeqCst))
  }
}

impl Subscriber for Listener {
  fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
    if metadata.target() != self.target {
      return Interest::never();
    }
    self.registered.fetch_add(1, Ordering::SeqCst);
    (self.on_register)();
    Interest::always()
  }

  fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
    self.asked.fetch_add(1, Ordering::SeqCst);
    true
  }

  fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
    span::Id::from_u64(1)
  }

  fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

  fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

  fn event(&self, _event: &Event<'_>) {
    self.events.fetch_add(1, Ordering::SeqCst);
  }

  fn enter(&self, _span: &span::Id) {}

  fn exit(&self, _span: &span::Id) {}
}

#[test]
fn threads_asking_for_one_shape_at_once_share_one_callsite() {
  let _turn = own_table();
  const TARGET: &str = "tracing_callsites_test::one_shape";
  let barrier = Arc::new(Barrier::new(THREADS));
  let handles: Vec<_> = (0..THREADS)
    .map(|_| {
      let barrier = Arc::clone(&barrier);
      thread::spawn(move || {
        barrier.wait();
        callsite(Level::INFO, TARGET, &["message", "key"]).map(|made| made as *const RuntimeCallsite as usize)
      })
    })
    .collect();
  let mut made = Vec::with_capacity(THREADS);
  for handle in handles {
    made.push(handle.join().expect("no panic").expect("the table has room"));
  }

  assert!(made.windows(2).all(|pair| pair[0] == pair[1]), "{made:?}");
  assert_eq!(shapes_of(TARGET), 1);
}

#[test]
fn another_level_or_field_list_is_another_shape() {
  let _turn = own_table();
  const TARGET: &str = "tracing_callsites_test::shapes";
  let info = callsite(Level::INFO, TARGET, &["message"]).expect("the table has room");
  let debug = callsite(Level::DEBUG, TARGET, &["message"]).expect("the table has room");
  let more = callsite(Level::INFO, TARGET, &["message", "key"]).expect("the table has room");
  let again = callsite(Level::INFO, TARGET, &["message"]).expect("the table has room");

  assert!(core::ptr::eq(info, again));
  assert!(!core::ptr::eq(info, debug));
  assert!(!core::ptr::eq(info, more));
  assert_eq!(shapes_of(TARGET), 3);
}

#[test]
fn a_shape_with_names_past_the_byte_limit_is_not_leaked() {
  let _turn = own_table();
  let target = "t".repeat(MAX_SHAPE_BYTES - "message".len() + 1);
  let fitting = &target[1..];

  assert!(callsite(Level::INFO, &target, &["message"]).is_none());
  assert_eq!(shapes_of(&target), 0);
  assert!(callsite(Level::INFO, fitting, &["message"]).is_some());
  assert_eq!(shapes_of(fitting), 1);
}

#[test]
fn an_event_through_a_callsite_that_is_not_registered_yet_asks_and_arrives() {
  let _turn = own_table();
  const TARGET: &str = "tracing_callsites_test::unregistered";
  let listener = Listener::new(TARGET, || {});
  dispatcher::with_default(&Dispatch::new(Arc::clone(&listener)), || {
    leak(Level::INFO, TARGET, &["message"]).dispatch(&["hello"]);
  });
  assert_eq!(listener.counts(), [0, 1, 1]);
}

#[test]
fn a_callsite_is_registered_once() {
  let _turn = own_table();
  const TARGET: &str = "tracing_callsites_test::once";
  let listener = Listener::new(TARGET, || {});
  dispatcher::with_default(&Dispatch::new(Arc::clone(&listener)), || {
    for _ in 0..3 {
      callsite(Level::INFO, TARGET, &["message"]).expect("the table has room").dispatch(&["hello"]);
    }
  });
  assert_eq!(listener.counts(), [1, 0, 3]);
}

#[test]
fn a_callsite_whose_registration_panicked_still_delivers_events() {
  let _turn = own_table();
  const TARGET: &str = "tracing_callsites_test::panics";
  let listener = Listener::new(TARGET, || panic::resume_unwind(Box::new("the subscriber fails")));
  dispatcher::with_default(&Dispatch::new(Arc::clone(&listener)), || {
    let failed = panic::catch_unwind(AssertUnwindSafe(|| callsite(Level::INFO, TARGET, &["message"]).is_some()));
    failed.expect_err("the panic of the subscriber reaches the caller");
    callsite(Level::INFO, TARGET, &["message"]).expect("the shape is in the table").dispatch(&["hello"]);
  });
  assert_eq!(listener.counts(), [1, 1, 1]);
  assert_eq!(shapes_of(TARGET), 1);
}

#[test]
fn a_subscriber_may_ask_for_the_fallbacks_while_one_is_registered() {
  let _turn = own_table();
  static FALLBACKS: OnceLock<Fallbacks> = OnceLock::new();
  static FILLED: AtomicBool = AtomicBool::new(true);
  // Asking inside the initialization of the cell would never return, so the
  // subscriber looks first whether the cell is filled.
  let listener = Listener::new(FALLBACK_TARGET, || {
    if FALLBACKS.get().is_some() {
      fallbacks_in(&FALLBACKS);
    } else {
      FILLED.store(false, Ordering::SeqCst);
    }
  });
  dispatcher::with_default(&Dispatch::new(Arc::clone(&listener)), || {
    // `tracing` tells a new subscriber of the fallbacks that other tests made.
    let before = listener.counts()[0];
    FILLED.store(true, Ordering::SeqCst);
    fallbacks_in(&FALLBACKS);
    fallbacks_in(&FALLBACKS);
    assert!(FILLED.load(Ordering::SeqCst), "a callsite was registered before the cell was filled");
    assert_eq!(listener.counts()[0] - before, 5, "each fallback is registered once");
  });
}
