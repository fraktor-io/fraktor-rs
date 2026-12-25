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

//! Regression test for #2749: a detached future left running by `UnfoldResourceSourceAsync`
//! after `postStop` must not poll synchronously on the wake stack while the wake source holds
//! a lock needed by `poll`.

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod actor_stream_probe;
  mod test_system;
  mod test_time;

  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  cell::Cell,
  future::{pending, poll_fn, ready, Future},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{lazy_future_unfold::UnfoldResourceSourceAsync, SourceStage},
  shape::InletId,
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
};
use support::{TestSystem, TestTime};

thread_local! {
  static HOLDING_WAKE_LOCK: Cell<bool> = const { Cell::new(false) };
}

struct LockedGateState<T> {
  value: Option<T>,
  waker: Option<Waker>,
}

#[derive(Clone)]
struct LockedGate<T>(Arc<Mutex<LockedGateState<T>>>);

impl<T> LockedGate<T> {
  fn new() -> Self {
    Self(Arc::new(Mutex::new(LockedGateState { value: None, waker: None })))
  }

  /// Completes the gate and invokes `waker.wake()` while still holding the mutex.
  fn complete_while_locked(&self, value: T) {
    let mut guard = self.0.lock().expect("lock gate");
    guard.value = Some(value);
    if let Some(waker) = guard.waker.take() {
      HOLDING_WAKE_LOCK.set(true);
      waker.wake();
      HOLDING_WAKE_LOCK.set(false);
    }
  }
}

struct LockedGateFuture<T>(Arc<Mutex<LockedGateState<T>>>);

impl<T> Future for LockedGateFuture<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    assert!(
      !HOLDING_WAKE_LOCK.get(),
      "detached future polled synchronously on the wake stack while the wake source held its lock"
    );
    let mut guard = self.0.lock().expect("lock gate");
    if let Some(value) = guard.value.take() {
      Poll::Ready(value)
    } else {
      guard.waker = Some(cx.waker().clone());
      Poll::Pending
    }
  }
}

struct CancellingSink;

impl InHandler for CancellingSink {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn unfold_resource_source_async_post_stop_does_not_poll_synchronously_inside_wake() {
  let (system, supervisor) = TestSystem::start("unfold-detached-2749");
  let env = MaterializationEnv::empty().with_supervisor(supervisor);
  let attrs = Attributes::defaults();
  let cx = CreateContext::new(&attrs, &env);

  let read_gate = LockedGate::<Result<Option<i32>, StreamError>>::new();
  let read_gate_for_stage = read_gate.clone();
  let closed = Arc::new(AtomicBool::new(false));
  let closed_for_stage = Arc::clone(&closed);

  let source = UnfoldResourceSourceAsync::new(
    || Box::pin(ready(Ok(1_u8))),
    move |_: &u8| {
      let inner = Arc::clone(&read_gate_for_stage.0);
      Box::pin(LockedGateFuture(inner))
    },
    move |_| {
      closed_for_stage.store(true, Ordering::Release);
      Box::pin(ready(Ok(())))
    },
  );

  let (source_logic, _) = source.create_logic_and_materialized_value(0, &cx).expect("create source logic");
  let mut sink_logic = StageLogic::new(vec![0], Vec::new());
  sink_logic.set_label("CancellingSink");
  sink_logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  sink_logic.set_in_handler(0, Box::new(CancellingSink));

  let mut graph =
    GraphInterpreter::new(vec![source_logic, sink_logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  graph.init();
  graph.execute(16);

  // Abort the graph so `UnfoldResourceSourceAsync::post_stop` hands the in-flight read + close
  // to the detached runner.
  graph.try_abort(StreamError::from_message("stop while read in flight"));
  assert!(!closed.load(Ordering::Acquire), "resource must stay open until in-flight read completes");

  // Wake the in-flight read while holding the gate's mutex.
  read_gate.complete_while_locked(Ok(Some(42)));

  let deadline = TestTime::dilated(Duration::from_secs(2));
  let start = Instant::now();
  while !closed.load(Ordering::Acquire) && start.elapsed() < deadline {
    thread::sleep(TestTime::dilated(Duration::from_millis(5)));
  }
  drop(system);
  assert!(closed.load(Ordering::Acquire), "resource close future must complete after wake");
}

/// Adds `read ended` to the log when it is dropped.
struct EndsLog(Arc<Mutex<Vec<&'static str>>>);

impl Drop for EndsLog {
  fn drop(&mut self) {
    self.0.lock().expect("log").push("read ended");
  }
}

/// Stops a stage whose read has not ended, and returns what happened until `close` was called.
fn stop_while_reading(name: &str, read: fn() -> Read, close_panics: bool) -> Vec<&'static str> {
  let (system, supervisor) = TestSystem::start(name);
  let env = MaterializationEnv::empty().with_supervisor(supervisor);
  let attrs = Attributes::defaults();
  let log: Arc<Mutex<Vec<&'static str>>> = Arc::default();
  let (of_read, of_close) = (log.clone(), log.clone());
  let source = UnfoldResourceSourceAsync::new(
    || Box::pin(ready(Ok(1_u8))),
    move |_: &u8| {
      let (ends, read) = (EndsLog(of_read.clone()), read());
      Box::pin(async move {
        let _ends = ends;
        read.await
      })
    },
    move |_| {
      of_close.lock().expect("log").push("closed");
      assert!(!close_panics, "close panics");
      Box::pin(ready(Ok(())))
    },
  );
  let (source_logic, _) =
    source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).expect("create source logic");
  let mut sink_logic = StageLogic::new(vec![0], Vec::new());
  sink_logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  sink_logic.set_in_handler(0, Box::new(CancellingSink));
  let mut graph =
    GraphInterpreter::new(vec![source_logic, sink_logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  graph.init();
  graph.execute(16);
  graph.try_abort(StreamError::from_message("stop while read in flight"));

  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(2));
  while !log.lock().expect("log").contains(&"closed") && Instant::now() < deadline {
    thread::sleep(TestTime::dilated(Duration::from_millis(5)));
  }
  drop(system);
  let log = log.lock().expect("log").clone();
  log
}

type Read = Pin<Box<dyn Future<Output = Result<Option<i32>, StreamError>> + Send>>;

/// Rust drops a read that nothing can wake any more. The resource closes only after that, as in Pekko
/// it closes after the read (`UnfoldResourceSourceAsync.scala:123-130`).
#[test]
fn a_read_that_nothing_can_wake_ends_before_the_resource_closes() {
  assert_eq!(stop_while_reading("unfold-lost-read", || Box::pin(pending()), false), ["read ended", "closed"]);
}

/// The second poll of the read, which the cleanup makes, panics, and so does `close`. Neither panic may
/// meet the unwinding of the other one, which would abort the process.
#[test]
fn a_panic_of_close_after_a_panic_of_the_read_is_contained() {
  let read: fn() -> Read = || {
    let mut polled = false;
    Box::pin(poll_fn(move |_| {
      assert!(!polled, "read panics");
      polled = true;
      Poll::Pending
    }))
  };
  assert_eq!(stop_while_reading("unfold-two-panics", read, true), ["read ended", "closed"]);
}
