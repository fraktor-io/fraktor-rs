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

//! Concrete persistence operations that borrow their inputs.

use std::{
  future::{ready, Future, Ready},
  marker::PhantomPinned,
  pin::Pin,
  sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
  },
  task::{Context, Poll, Wake, Waker},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::PortFuture;

struct Signal(AtomicU32);

impl Wake for Signal {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Release);
  }
}

struct BorrowedRead<'a> {
  polls: &'a AtomicU32,
  id: &'a str,
  _pin: PhantomPinned,
}

impl<'a> Future for BorrowedRead<'a> {
  type Output = Result<&'a str, &'a str>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    match self.polls.fetch_add(1, Ordering::Relaxed) {
      | 0 => {
        cx.waker().wake_by_ref();
        cx.waker().wake_by_ref();
        Poll::Pending
      },
      | 1 => Poll::Ready(Ok(self.id)),
      | _ => panic!("polled after Ready"),
    }
  }
}

trait Read {
  type Op<'a>: PortFuture<Output = Result<&'a str, &'a str>> + 'a
  where
    Self: 'a;
  fn read<'a>(&'a self, id: &'a str) -> Self::Op<'a>;
}

struct Store(AtomicU32);

impl Read for Store {
  type Op<'a> = BorrowedRead<'a>;

  fn read<'a>(&'a self, id: &'a str) -> Self::Op<'a> {
    BorrowedRead { polls: &self.0, id, _pin: PhantomPinned }
  }
}

struct Unavailable;

impl Read for Unavailable {
  type Op<'a> = Ready<Result<&'a str, &'a str>>;

  fn read<'a>(&'a self, id: &'a str) -> Self::Op<'a> {
    ready(Err(id))
  }
}

#[test]
fn concrete_read_borrows_both_arguments_and_latches_early_wakes() {
  let id = String::from("order-1");
  let store = Store(AtomicU32::new(0));
  let signal = Arc::new(Signal(AtomicU32::new(0)));
  let waker = Waker::from(Arc::clone(&signal));
  let concrete: BorrowedRead<'_> = store.read(&id);
  let result = drive(concrete, &waker, || {
    assert_eq!(signal.0.swap(0, Ordering::Acquire), 2);
    Ok::<_, ()>(())
  });
  assert_eq!(result, Ok(Ok(id.as_str())));
  assert_eq!(store.0.load(Ordering::Relaxed), 2);
}

#[test]
fn immediate_plugin_error_returns_without_waiting() {
  let result = drive(Unavailable.read("order"), Waker::noop(), || -> Result<(), ()> { panic!("unexpected wait") });
  assert_eq!(result, Ok(Err("order")));
}

#[test]
fn dropping_unpolled_operations_starts_no_work() {
  let store = Store(AtomicU32::new(0));
  {
    let _unpolled = store.read("order");
  }
  assert_eq!(store.0.load(Ordering::Relaxed), 0);
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown", not(target_feature = "atomics"))))]
fn require_send<F: PortFuture>(op: F) {
  fn check<T: Send>(_: T) {}
  check(op);
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown", not(target_feature = "atomics"))))]
#[test]
fn native_operations_are_send() {
  let store = Store(AtomicU32::new(0));
  require_send(store.read("order"));
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown", not(target_feature = "atomics")))]
#[test]
fn browser_futures_can_capture_local_state() {
  use std::rc::Rc;

  let state = Rc::new(42);
  let op = async move { *state };
  assert_eq!(drive(op, Waker::noop(), || Err(())), Ok(42));
}
