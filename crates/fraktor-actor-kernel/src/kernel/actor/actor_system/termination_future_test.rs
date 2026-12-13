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

//! Unit tests for the termination future and its failure.

use alloc::string::ToString;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Wake, Waker};

use super::TerminationFailure;
use super::TerminationFuture;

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

fn killed() -> TerminationFailure {
  TerminationFailure::new("ActorKilledException", Some("Kill"))
}

#[test]
fn failure_reports_its_cause_and_message() {
  let failure = killed();

  assert_eq!(failure.cause_name(), "ActorKilledException");
  assert_eq!(failure.message(), Some("Kill"));
  assert_eq!(failure.to_string(), "actor system root guardian failed: ActorKilledException (Kill)");
  assert_eq!(failure, killed());
}

#[test]
fn future_starts_incomplete_and_reads_the_recorded_failure() {
  let future = TerminationFuture::new();

  assert!(!future.is_completed());
  assert_eq!(future.result(), None);

  assert!(future.complete(Err(killed())).is_empty());
  assert!(future.is_completed());
  assert_eq!(future.result(), Some(Err(killed())));

  // A later completion keeps the first outcome, as a Pekko promise does.
  assert!(future.complete(Err(TerminationFailure::new("Other", Some("later")))).is_empty());
  assert_eq!(future.result(), Some(Err(killed())));
}

#[test]
fn poll_registers_a_waker_and_returns_the_outcome_after_completion() {
  let mut future = TerminationFuture::new();
  let counter = Arc::new(CountingWaker { wakes: AtomicUsize::new(0) });
  let waker = Waker::from(Arc::clone(&counter));
  let mut context = Context::from_waker(&waker);

  assert!(matches!(Pin::new(&mut future).poll(&mut context), Poll::Pending));
  assert_eq!(counter.wakes.load(Ordering::SeqCst), 0);

  let wakers = future.complete(Err(killed()));
  assert_eq!(wakers.len(), 1);
  for waker in wakers {
    waker.wake();
  }
  assert_eq!(counter.wakes.load(Ordering::SeqCst), 1);

  match Pin::new(&mut future).poll(&mut context) {
    | Poll::Ready(Err(failure)) => assert_eq!(failure, killed()),
    | Poll::Ready(Ok(_)) => panic!("a recorded failure must not answer Ok"),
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

  let wakers = future.complete(Err(killed()));
  assert_eq!(wakers.len(), 1);
}
