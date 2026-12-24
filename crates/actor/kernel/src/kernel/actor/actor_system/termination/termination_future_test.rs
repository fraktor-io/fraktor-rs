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

//! Unit tests for the termination future.

use alloc::boxed::Box;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Wake, Waker};

use fraktor_actor_kernel_domain::actor::Address;

use super::{TerminationFuture, TerminationOutcome};
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::Terminated;
use crate::kernel::executor::{NoOpBoundary, ShardBoundary};
use crate::kernel::sync;

struct CountingWaker {
  wakes: AtomicUsize,
}

impl Wake for CountingWaker {
  fn wake(self: Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::SeqCst);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.wakes.fetch_add(1, Ordering::SeqCst);
  }
}

/// The outcome of the system `name`, whose `/` has ended.
fn end_of(name: &str) -> TerminationOutcome {
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", name)));
  let boundary = sync::Arc::from(Box::new(NoOpBoundary) as Box<dyn ShardBoundary>);
  Ok(Terminated::new(next_actor_ref(root, boundary), true, true))
}

#[test]
fn future_starts_incomplete_and_reads_the_recorded_end() {
  let future = TerminationFuture::new();
  let end = end_of("Home");

  assert!(!future.is_completed());
  assert_eq!(future.result(), None);

  assert!(future.complete(end.clone()).is_empty());
  assert!(future.is_completed());
  assert_eq!(future.result(), Some(end.clone()));

  // A later completion keeps the first outcome, as a Pekko promise does.
  assert!(future.complete(end_of("Other")).is_empty());
  assert_eq!(future.result(), Some(end));
}

#[test]
fn poll_registers_a_waker_and_returns_the_outcome_after_completion() {
  let mut future = TerminationFuture::new();
  let counter = Arc::new(CountingWaker { wakes: AtomicUsize::new(0) });
  let waker = Waker::from(Arc::clone(&counter));
  let mut context = Context::from_waker(&waker);

  assert!(matches!(Pin::new(&mut future).poll(&mut context), Poll::Pending));
  assert_eq!(counter.wakes.load(Ordering::SeqCst), 0);

  let end = end_of("Home");
  let wakers = future.complete(end.clone());
  assert_eq!(wakers.len(), 1);
  for waker in wakers {
    waker.wake();
  }
  assert_eq!(counter.wakes.load(Ordering::SeqCst), 1);

  match Pin::new(&mut future).poll(&mut context) {
    | Poll::Ready(outcome) => assert_eq!(outcome, end),
    | Poll::Pending => panic!("a completed future must answer Poll::Ready"),
  }
}

#[test]
fn a_second_poll_keeps_a_single_registration() {
  let mut future = TerminationFuture::new();
  let counter = Arc::new(CountingWaker { wakes: AtomicUsize::new(0) });
  let waker = Waker::from(Arc::clone(&counter));
  let mut context = Context::from_waker(&waker);

  assert!(matches!(Pin::new(&mut future).poll(&mut context), Poll::Pending));
  assert!(matches!(Pin::new(&mut future).poll(&mut context), Poll::Pending));

  let wakers = future.complete(end_of("Home"));
  assert_eq!(wakers.len(), 1);
}
