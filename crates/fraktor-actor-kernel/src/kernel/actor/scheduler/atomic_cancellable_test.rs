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

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::kernel::actor::scheduler::{AlreadyCancelled, AtomicCancellable, Cancellable, NotCancellable};
use crate::kernel::sync::Arc;

struct ProbeCancellable {
  cancelled: AtomicBool,
  cancel_calls: AtomicUsize,
}

impl ProbeCancellable {
  fn new() -> Self {
    Self { cancelled: AtomicBool::new(false), cancel_calls: AtomicUsize::new(0) }
  }

  fn cancel_calls(&self) -> usize {
    self.cancel_calls.load(Ordering::SeqCst)
  }
}

impl Cancellable for ProbeCancellable {
  fn cancel(&self) -> bool {
    self.cancel_calls.fetch_add(1, Ordering::SeqCst);
    self.cancelled.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
  }

  fn is_cancelled(&self) -> bool {
    self.cancelled.load(Ordering::Acquire)
  }
}

#[test]
fn cancel_is_idempotent_and_cancels_active_inner() {
  let inner = Arc::new(ProbeCancellable::new());
  let atomic = AtomicCancellable::new(Arc::clone(&inner) as Arc<dyn Cancellable>);

  assert!(!atomic.is_cancelled());
  assert!(atomic.cancel());
  assert!(atomic.is_cancelled());
  assert!(inner.is_cancelled());
  assert_eq!(inner.cancel_calls(), 1);

  assert!(!atomic.cancel());
  assert!(atomic.is_cancelled());
  assert_eq!(inner.cancel_calls(), 1);
}

#[test]
fn swap_while_active_replaces_inner_and_cancels_latest_on_cancel() {
  let first = Arc::new(ProbeCancellable::new());
  let second = Arc::new(ProbeCancellable::new());
  let atomic = AtomicCancellable::new(Arc::clone(&first) as Arc<dyn Cancellable>);

  atomic.swap(Arc::clone(&second) as Arc<dyn Cancellable>);
  assert!(!first.is_cancelled());
  assert!(!second.is_cancelled());

  assert!(atomic.cancel());
  assert!(!first.is_cancelled());
  assert!(second.is_cancelled());
  assert_eq!(second.cancel_calls(), 1);
}

#[test]
fn swap_after_cancel_immediately_cancels_incoming_handle() {
  let first = Arc::new(ProbeCancellable::new());
  let late = Arc::new(ProbeCancellable::new());
  let atomic = AtomicCancellable::new(Arc::clone(&first) as Arc<dyn Cancellable>);

  assert!(atomic.cancel());
  atomic.swap(Arc::clone(&late) as Arc<dyn Cancellable>);

  assert!(late.is_cancelled());
  assert_eq!(late.cancel_calls(), 1);
  assert!(atomic.is_cancelled());
}

#[test]
fn already_cancelled_and_not_cancellable_behave_as_specified() {
  let already = AlreadyCancelled::new();
  assert!(!already.cancel());
  assert!(already.is_cancelled());

  let not_cancellable = NotCancellable::new();
  assert!(!not_cancellable.cancel());
  assert!(!not_cancellable.is_cancelled());
}

#[test]
fn cancel_returns_inner_result_when_inner_is_already_cancelled() {
  let atomic = AtomicCancellable::new(Arc::new(AlreadyCancelled::new()));

  assert!(!atomic.is_cancelled());
  assert!(!atomic.cancel());
  assert!(atomic.is_cancelled());
  assert!(!atomic.cancel());
}

struct ReentrantDropCancellable {
  owner: Arc<AtomicCancellable>,
  dropped: Arc<AtomicBool>,
}

impl Cancellable for ReentrantDropCancellable {
  fn cancel(&self) -> bool {
    false
  }

  fn is_cancelled(&self) -> bool {
    false
  }
}

impl Drop for ReentrantDropCancellable {
  fn drop(&mut self) {
    // Calling cancel() on the owner from Drop must not deadlock on slot's lock.
    self.owner.cancel();
    self.dropped.store(true, Ordering::SeqCst);
  }
}

#[test]
fn swap_drops_replaced_handle_outside_lock() {
  let dropped = Arc::new(AtomicBool::new(false));
  let atomic = Arc::new(AtomicCancellable::new(Arc::new(NotCancellable::new())));
  let first = Arc::new(ReentrantDropCancellable { owner: Arc::clone(&atomic), dropped: Arc::clone(&dropped) });

  atomic.swap(first);
  atomic.swap(Arc::new(NotCancellable::new()));

  assert!(dropped.load(Ordering::SeqCst));
  assert!(atomic.is_cancelled());
}
