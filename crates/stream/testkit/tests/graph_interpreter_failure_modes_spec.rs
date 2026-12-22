// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../impl/fusing/GraphInterpreterFailureModesSpec.scala` (#1886).

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::Connection,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

struct FailingIn {
  fail_next: Arc<AtomicBool>,
}

impl InHandler for FailingIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.fail_next.swap(false, Ordering::SeqCst) {
      return Err(StreamError::from_message("testException"));
    }
    let elem = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), elem).map_err(|_| StreamError::from_message("push failed"))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.fail_next.swap(false, Ordering::SeqCst) {
      return Err(StreamError::from_message("testException"));
    }
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    if self.fail_next.swap(false, Ordering::SeqCst) {
      return Err(StreamError::from_message("testException"));
    }
    cx.fail_stage(error);
    Ok(())
  }
}

struct FailingOut {
  fail_next: Arc<AtomicBool>,
}

impl OutHandler for FailingOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.fail_next.swap(false, Ordering::SeqCst) {
      return Err(StreamError::from_message("testException"));
    }
    cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    if self.fail_next.swap(false, Ordering::SeqCst) {
      return Err(StreamError::from_message("testException"));
    }
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

fn failing_setup(fail_in_pre_start: bool, fail_in_post_stop: bool) -> (GraphInterpreterSpecKit, Arc<AtomicBool>) {
  let events = Arc::new(Mutex::new(Vec::new()));
  let fail_next = Arc::new(AtomicBool::new(false));
  let upstream = GraphInterpreterSpecKit::upstream_probe("upstream", 0, events.clone());
  let downstream = GraphInterpreterSpecKit::downstream_probe::<i32>("downstream", 1, events.clone());

  let mut stage = StageLogic::new(vec![0], vec![1]);
  stage.set_label("stage");
  stage.set_in_handler(0, Box::new(FailingIn { fail_next: fail_next.clone() }));
  stage.set_out_handler(0, Box::new(FailingOut { fail_next: fail_next.clone() }));
  let ev_pre = events.clone();
  stage.set_pre_start(move |_| {
    if fail_in_pre_start {
      return Err(StreamError::from_message("testException"));
    }
    ev_pre.lock().unwrap().push(InterpreterTestEvent::PreStart(String::from("stage")));
    Ok(())
  });
  let ev_post = events.clone();
  stage.set_post_stop_fallible(move || {
    if fail_in_post_stop {
      return Err(StreamError::from_message("postStopException"));
    }
    ev_post.lock().unwrap().push(InterpreterTestEvent::PostStop(String::from("stage")));
    Ok(())
  });

  let kit = GraphInterpreterSpecKit::new(
    vec![upstream, stage, downstream],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    events,
  );
  (kit, fail_next)
}

#[test]
fn handle_failure_on_on_pull() {
  let (mut kit, fail_next) = failing_setup(false, false);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::PreStart(String::from("stage"))]);

  fail_next.store(true, Ordering::SeqCst);
  kit.request_downstream(2, 16);
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), Some(String::from("testException")))));
  assert!(evs.contains(&InterpreterTestEvent::OnError(String::from("downstream"), String::from("testException"))));
  assert!(evs.contains(&InterpreterTestEvent::PostStop(String::from("stage"))));
}

#[test]
fn handle_failure_on_on_push() {
  let (mut kit, fail_next) = failing_setup(false, false);
  kit.clear_events();
  kit.request_downstream(2, 16);
  kit.clear_events();

  fail_next.store(true, Ordering::SeqCst);
  kit.push_upstream(0, 0_i32, 16);
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), Some(String::from("testException")))));
  assert!(evs.contains(&InterpreterTestEvent::OnError(String::from("downstream"), String::from("testException"))));
  assert!(evs.contains(&InterpreterTestEvent::PostStop(String::from("stage"))));
}

#[test]
fn handle_failure_on_on_pull_while_cancel_is_pending() {
  let (mut kit, fail_next) = failing_setup(false, false);
  kit.clear_events();
  kit.interpreter_mut().with_stage_context(2, |cx| {
    cx.pull(InletId::new(0)).unwrap();
    cx.cancel(InletId::new(0), None);
  });
  fail_next.store(true, Ordering::SeqCst);
  kit.step_all();
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), Some(String::from("testException")))));
  assert!(evs.contains(&InterpreterTestEvent::PostStop(String::from("stage"))));
  assert!(!evs.iter().any(|e| matches!(e, InterpreterTestEvent::OnError(_, _))));
}

#[test]
fn handle_failure_on_on_push_while_complete_is_pending() {
  let (mut kit, fail_next) = failing_setup(false, false);
  kit.clear_events();
  kit.request_downstream(2, 16);
  kit.clear_events();

  kit.interpreter_mut().with_stage_context(0, |cx| {
    cx.push(OutletId::new(0), 0_i32).unwrap();
    cx.complete(OutletId::new(0));
  });
  fail_next.store(true, Ordering::SeqCst);
  kit.step_all();
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::OnError(String::from("downstream"), String::from("testException"))));
  assert!(evs.contains(&InterpreterTestEvent::PostStop(String::from("stage"))));
}

#[test]
fn handle_failure_on_on_upstream_finish() {
  let (mut kit, fail_next) = failing_setup(false, false);
  kit.clear_events();
  fail_next.store(true, Ordering::SeqCst);
  kit.complete_upstream(0, 16);
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::OnError(String::from("downstream"), String::from("testException"))));
  assert!(evs.contains(&InterpreterTestEvent::PostStop(String::from("stage"))));
}

#[test]
fn handle_failure_on_on_upstream_failure() {
  let (mut kit, fail_next) = failing_setup(false, false);
  kit.clear_events();
  fail_next.store(true, Ordering::SeqCst);
  kit.fail_upstream(0, StreamError::from_message("another exception"), 16);
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::OnError(String::from("downstream"), String::from("testException"))));
  assert!(evs.contains(&InterpreterTestEvent::PostStop(String::from("stage"))));
}

#[test]
fn handle_failure_on_on_downstream_finish() {
  let (mut kit, fail_next) = failing_setup(false, false);
  kit.clear_events();
  fail_next.store(true, Ordering::SeqCst);
  kit.cancel_downstream(2, None, 16);
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), Some(String::from("testException")))));
  assert!(evs.contains(&InterpreterTestEvent::PostStop(String::from("stage"))));
}

#[test]
fn handle_failure_in_pre_start() {
  let (mut kit, _) = failing_setup(true, false);
  kit.step_all();
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), Some(String::from("testException")))));
  assert!(evs.contains(&InterpreterTestEvent::OnError(String::from("downstream"), String::from("testException"))));
  assert!(evs.contains(&InterpreterTestEvent::PostStop(String::from("stage"))));
}

#[test]
fn handle_failure_in_post_stop() {
  let (mut kit, _) = failing_setup(false, true);
  kit.clear_events();
  kit.complete_upstream(0, 16);
  kit.cancel_downstream(2, None, 16);
  assert!(kit.interpreter().stage(1).post_stop_error_seen());
  assert!(kit.interpreter().is_completed());
}
