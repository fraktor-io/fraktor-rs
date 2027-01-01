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
#[cfg(feature = "blocking-api")]
use core::time::Duration;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Wake, Waker};

use fraktor_actor_domain::actor::Address;

use super::TerminationFuture;
#[cfg(feature = "blocking-api")]
use super::TerminationWaitError;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::actor_system::termination::TerminationFailure;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::Terminated;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::sync;
#[cfg(feature = "blocking-api")]
use crate::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{EventSink, LogEvent},
    setup::ActorSystemSetup,
  },
  executor::ShardBoundary,
  tests::ChannelBoundary,
};
#[cfg(feature = "blocking-api")]
use core::any::Any;
#[cfg(feature = "blocking-api")]
use fraktor_actor_port::supervision::FailureCatcher;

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
fn end_of(name: &str) -> Terminated {
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", name)));
  let boundary = sync::Arc::new(FunctionBoundary::ignoring());
  Terminated::new(next_actor_ref(root, boundary), true, true)
}

#[test]
fn future_starts_incomplete_and_reads_the_recorded_end() {
  let future = TerminationFuture::new();
  let end = end_of("Home");

  assert!(!future.is_completed());
  assert_eq!(future.result(), None);

  assert!(future.complete(end.clone()).is_empty());
  assert!(future.is_completed());
  assert_eq!(future.result(), Some(Ok(end.clone())));

  // A later completion keeps the first outcome, as a Pekko promise does.
  assert!(future.complete(end_of("Other")).is_empty());
  assert_eq!(future.result(), Some(Ok(end)));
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
    | Poll::Ready(outcome) => assert_eq!(outcome, Ok(end)),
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

/// What a log handler raised with `text`.
fn raised(text: &str) -> TerminationFailure {
  TerminationFailure::new(ActorError::message(text))
}

// The failure of an `andThen` replaces the one that it was handed (`ActorSystem.scala:1351`).
#[test]
fn the_last_failure_decides_and_shows_once_the_system_has_ended() {
  let future = TerminationFuture::new();
  let last = raised("last");
  future.fail(raised("first"));
  future.fail(last.clone());
  assert_eq!(future.result(), None);
  assert!(!future.is_completed());

  assert!(future.complete(end_of("Home")).is_empty());
  assert_eq!(future.result(), Some(Err(last.clone())));

  future.fail(raised("late"));
  assert!(future.complete(end_of("Other")).is_empty());
  assert_eq!(future.result(), Some(Err(last)));
}

#[test]
fn a_poll_and_the_waker_of_a_driver_read_the_failure() {
  let mut future = TerminationFuture::new();
  let counter = Arc::new(CountingWaker { wakes: AtomicUsize::new(0) });
  let waker = Waker::from(Arc::clone(&counter));
  let mut context = Context::from_waker(&waker);
  assert!(Pin::new(&mut future).poll(&mut context).is_pending());
  assert_eq!(future.register_driver_waker(&waker), None);

  let failure = raised("handler");
  future.fail(failure.clone());
  future.complete(end_of("Home")).into_iter().for_each(Waker::wake);
  assert_eq!(counter.wakes.load(Ordering::SeqCst), 2);
  assert_eq!(Pin::new(&mut future).poll(&mut context), Poll::Ready(Err(failure.clone())));
  assert_eq!(future.register_driver_waker(&waker), Some(Err(failure)));
}

/// Reads the future as it drops, which needs the lock of its slot.
struct ReadsTheFuture(TerminationFuture, Arc<AtomicUsize>);

impl Drop for ReadsTheFuture {
  fn drop(&mut self) {
    drop(self.0.result());
    self.1.fetch_add(1, Ordering::SeqCst);
    panic!("the payload fails to drop");
  }
}

#[test]
fn a_failure_that_another_replaces_or_that_comes_late_drops_outside_the_lock() {
  let future = TerminationFuture::new();
  let drops = Arc::new(AtomicUsize::new(0));
  let frail = || {
    let payload = ReadsTheFuture(future.clone(), Arc::clone(&drops));
    TerminationFailure::new(ActorError::from_panic_payload(Box::new(payload)))
  };
  future.fail(frail());
  future.fail(raised("last"));
  assert_eq!(drops.load(Ordering::SeqCst), 1);
  assert!(future.complete(end_of("Home")).is_empty());
  future.fail(frail());
  assert_eq!(drops.load(Ordering::SeqCst), 2);
}

#[cfg(feature = "blocking-api")]
#[test]
fn a_blocking_wait_returns_the_failure() {
  let future = TerminationFuture::new();
  let failure = raised("handler");
  future.fail(failure.clone());
  assert!(future.complete(end_of("Home")).is_empty());
  assert_eq!(future.try_await_result(Duration::ZERO), Err(TerminationWaitError::Failed(failure)));
}

#[cfg(feature = "blocking-api")]
#[test]
#[should_panic(expected = "the actor system terminated with a failure: handler")]
fn a_wait_that_panics_names_the_failure() {
  let future = TerminationFuture::new();
  future.fail(raised("handler"));
  assert!(future.complete(end_of("Home")).is_empty());
  drop(future.await_result(Duration::ZERO));
}

/// A boundary that fails to close.
#[cfg(feature = "blocking-api")]
struct StuckBoundary(ChannelBoundary);

#[cfg(feature = "blocking-api")]
impl ShardBoundary for StuckBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn close(&self) {
    panic!("the boundary fails to close");
  }
}

/// A log handler that panics at each event.
#[cfg(feature = "blocking-api")]
struct LoudSink;

#[cfg(feature = "blocking-api")]
impl EventSink for LoudSink {
  fn publish(&self, event: &dyn LogEvent) {
    panic!("handler at {:?}", event.message());
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A release by force completes the end from the last live work, not behind the callbacks.
#[cfg(feature = "blocking-api")]
#[test]
fn a_release_by_force_fails_with_what_the_log_handler_raised() {
  let boundary = Arc::new(StuckBoundary(ChannelBoundary::new()));
  let system = ActorSystem::with_setup("Forced", boundary, ActorSystemSetup::empty());
  system.set_event_sink(Arc::new(LoudSink) as Arc<dyn EventSink>);
  let future = system.when_terminated();
  system.executor_for_test().force_release();
  let failure = future.result().expect("the system has ended").expect_err("the report of the close failed");
  let text = "handler at Some(\"the shard boundary failed to close: the boundary fails to close\")";
  assert_eq!(alloc::format!("{failure}"), text);
}
