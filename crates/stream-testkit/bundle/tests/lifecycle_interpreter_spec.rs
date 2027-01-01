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

//! Port of `stream-tests/.../impl/fusing/LifecycleInterpreterSpec.scala` (#1886).
//!
//! The interpreter runs on the thread of the test, so everything that a step does is in the log when the step returns.
//! `expectMsg` and `expectNoMessage` are therefore one comparison with the whole log, without a wait.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt, mem,
  sync::{Arc, LazyLock, Mutex},
};

use fraktor_stream_kernel::kernel::{
  dsl::Flow,
  error::StreamError,
  interpreter::GraphInterpreter,
  shape::{InletId, OutletId},
  stage::{InOutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

use super::interpreter_spec::{
  cancel, fold, linear, on_complete, on_error, on_next, push_finish, request_one, OneBounded,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// `testActor`: what the stages sent, in order.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
  fn tell(&self, message: impl Into<String>) {
    self.0.lock().unwrap().push(message.into());
  }

  /// `expectMsg` for each of `expected`, then `expectNoMessage`.
  #[track_caller]
  fn expect(&self, expected: &[&str]) {
    assert_eq!(mem::take(&mut *self.0.lock().unwrap()), expected);
  }
}

/// `PreStartAndPostStopIdentity`: sends the messages that are set.
#[derive(Clone, Default)]
struct Reporting {
  log: Log,
  on_start: Option<&'static str>,
  on_stop: Option<&'static str>,
  on_upstream_completed: Option<&'static str>,
  /// Whether the message of a failure of upstream is sent.
  on_upstream_failed: bool,
}

impl Reporting {
  fn tell(&self, message: Option<&str>) {
    if let Some(message) = message {
      self.log.tell(message);
    }
  }

  fn flow(self) -> Flow<String, String, NotUsed> {
    linear(move || self.clone())
  }
}

fn pass(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  let element: String = cx.grab(IN)?;
  cx.push(OUT, element).map_err(StreamError::from_protocol)
}

fn pull(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  cx.pull(IN).map_err(StreamError::from_protocol)
}

impl InOutHandler for Reporting {
  fn pre_start(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.tell(self.on_start);
    Ok(())
  }

  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    pass(cx)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    pull(cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.tell(self.on_upstream_completed);
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    if self.on_upstream_failed {
      self.log.tell(error.to_string());
    }
    cx.fail_stage(error);
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), StreamError> {
    self.tell(self.on_stop);
    Ok(())
  }
}

type Hook = fn() -> Result<(), StreamError>;

/// `PreStartFailer` and `PostStopFailer`: an identity stage with these hooks.
struct Failing {
  pre_start: Hook,
  post_stop: Hook,
}

/// `TE` (`Utils.scala:31`).
#[derive(Debug)]
struct Te(&'static str);

impl fmt::Display for Te {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Te {}

/// `boom`: the one instance that the hook throws and the events hold.
static BOOM: LazyLock<StreamError> = LazyLock::new(|| StreamError::from_error(Te("Boom!")));

fn boom() -> Result<(), StreamError> {
  Err(BOOM.clone())
}

fn pre_start_failer() -> Flow<String, String, NotUsed> {
  linear(|| Failing { pre_start: boom, post_stop: || Ok(()) })
}

fn post_stop_failer(post_stop: Hook) -> Flow<String, String, NotUsed> {
  linear(move || Failing { pre_start: || Ok(()), post_stop })
}

impl InOutHandler for Failing {
  fn pre_start(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.pre_start)()
  }

  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    pass(cx)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    pull(cx)
  }

  fn post_stop(&mut self) -> Result<(), StreamError> {
    (self.post_stop)()
  }
}

fn identity() -> Flow<String, String, NotUsed> {
  Flow::from_function(|x| x)
}

/// `new PushFinishStage(onPostStop = () => testActor ! "stop")`.
fn push_finish_reporting(log: &Log) -> Flow<String, String, NotUsed> {
  let log = log.clone();
  push_finish(move || log.tell("stop"))
}

/// Requests one element, answers with `"foo"` and the completion, and expects both downstream and the stop.
#[track_caller]
fn expect_stop_after_push_and_finish(operators: Flow<String, String, NotUsed>, log: &Log) {
  let mut s = OneBounded::new(operators);
  s.expect_events(&[]);
  s.request_one();
  s.expect_events(&[request_one()]);
  log.expect(&[]);
  s.on_next_and_complete(String::from("foo"));
  s.expect_events(&[on_next("foo"), on_complete()]);
  log.expect(&["stop"]);
}

/// Interpreter must: call preStart in order on stages (`LifecycleInterpreterSpec.scala:31`).
#[test]
fn call_pre_start_in_order_on_stages() {
  let log = Log::default();
  let a = Reporting { log: log.clone(), on_start: Some("start-a"), ..Reporting::default() };
  let b = Reporting { log: log.clone(), on_start: Some("start-b"), ..Reporting::default() };
  let c = Reporting { log: log.clone(), on_start: Some("start-c"), ..Reporting::default() };
  let mut s = OneBounded::new(a.flow().via(b.flow()).via(c.flow()));
  log.expect(&["start-a", "start-b", "start-c"]);
  s.on_complete();
}

/// Interpreter must: call postStop in order on stages - when upstream completes (`LifecycleInterpreterSpec.scala:42`).
#[test]
fn call_post_stop_in_order_on_stages_when_upstream_completes() {
  let log = Log::default();
  let a = Reporting {
    log: log.clone(),
    on_upstream_completed: Some("complete-a"),
    on_stop: Some("stop-a"),
    ..Reporting::default()
  };
  let b = Reporting {
    log: log.clone(),
    on_upstream_completed: Some("complete-b"),
    on_stop: Some("stop-b"),
    ..Reporting::default()
  };
  let c = Reporting {
    log: log.clone(),
    on_upstream_completed: Some("complete-c"),
    on_stop: Some("stop-c"),
    ..Reporting::default()
  };
  let mut s = OneBounded::new(a.flow().via(b.flow()).via(c.flow()));
  s.on_complete();
  log.expect(&["complete-a", "stop-a", "complete-b", "stop-b", "complete-c", "stop-c"]);
}

/// Interpreter must: call postStop in order on stages - when upstream onErrors (`LifecycleInterpreterSpec.scala:62`).
#[test]
fn call_post_stop_in_order_on_stages_when_upstream_on_errors() {
  let log = Log::default();
  let stage = Reporting { log: log.clone(), on_upstream_failed: true, on_stop: Some("stop-c"), ..Reporting::default() };
  let mut s = OneBounded::new(stage.flow());
  s.on_error(StreamError::from_message("Boom! Boom! Boom!"));
  log.expect(&["Boom! Boom! Boom!", "stop-c"]);
}

/// Interpreter must: call postStop in order on stages - when downstream cancels (`LifecycleInterpreterSpec.scala:73`).
#[test]
fn call_post_stop_in_order_on_stages_when_downstream_cancels() {
  let log = Log::default();
  let a = Reporting { log: log.clone(), on_stop: Some("stop-a"), ..Reporting::default() };
  let b = Reporting { log: log.clone(), on_stop: Some("stop-b"), ..Reporting::default() };
  let c = Reporting { log: log.clone(), on_stop: Some("stop-c"), ..Reporting::default() };
  let mut s = OneBounded::new(a.flow().via(b.flow()).via(c.flow()));
  s.cancel();
  log.expect(&["stop-c", "stop-b", "stop-a"]);
}

/// Interpreter must: call preStart before postStop (`LifecycleInterpreterSpec.scala:84`).
#[test]
fn call_pre_start_before_post_stop() {
  let log = Log::default();
  let stage =
    Reporting { log: log.clone(), on_start: Some("start-a"), on_stop: Some("stop-a"), ..Reporting::default() };
  let mut s = OneBounded::new(stage.flow());
  log.expect(&["start-a"]);
  s.on_complete();
  log.expect(&["stop-a"]);
}

/// Interpreter must: call preStart before postStop for zero-port stages (`LifecycleInterpreterSpec.scala:93`).
#[test]
fn call_pre_start_before_post_stop_for_zero_port_stages() {
  let log = Log::default();
  let zero_port_stage = |on_start: &'static str, on_stop: &'static str| {
    let mut stage = StageLogic::new(vec![], vec![]);
    let (started, stopped) = (log.clone(), log.clone());
    stage.set_pre_start(move |_cx| {
      started.tell(on_start);
      Ok(())
    });
    stage.set_post_stop(move || stopped.tell(on_stop));
    stage
  };
  let stages = vec![zero_port_stage("start-a", "stop-a"), zero_port_stage("start-b", "stop-b")];
  let mut interpreter = GraphInterpreter::new(stages, vec![]);
  interpreter.init();
  log.expect(&["start-a", "stop-a", "start-b", "stop-b"]);
  assert!(interpreter.is_completed());
}

/// Interpreter must: onError when preStart fails (`LifecycleInterpreterSpec.scala:106`).
#[test]
fn on_error_when_pre_start_fails() {
  let mut s = OneBounded::new(pre_start_failer());
  s.expect_events(&[cancel(&BOOM), on_error(&BOOM)]);
}

/// Interpreter must: not blow up when postStop fails (`LifecycleInterpreterSpec.scala:110`).
#[test]
fn not_blow_up_when_post_stop_fails() {
  let mut s = OneBounded::new(post_stop_failer(boom));
  s.on_complete();
  s.expect_events(&[on_complete()]);
  assert_eq!(s.post_stop_failures(), 1);
}

/// Interpreter must: onError when preStart fails with stages after (`LifecycleInterpreterSpec.scala:115`).
#[test]
fn on_error_when_pre_start_fails_with_stages_after() {
  let mut s = OneBounded::new(identity().via(pre_start_failer()).via(identity()));
  s.expect_events(&[cancel(&BOOM), on_error(&BOOM)]);
}

/// Interpreter must: continue with stream shutdown when postStop fails (`LifecycleInterpreterSpec.scala:122`).
#[test]
fn continue_with_stream_shutdown_when_post_stop_fails() {
  // The hook panics here and returns an error in the case above: both stand for the exception.
  let mut s = OneBounded::new(post_stop_failer(|| panic!("Boom!")));
  s.expect_events(&[]);
  s.on_complete();
  s.expect_events(&[on_complete()]);
  assert_eq!(s.post_stop_failures(), 1);
}

/// Interpreter must: postStop when pushAndFinish called if upstream completes with pushAndFinish (`LifecycleInterpreterSpec.scala:130`).
#[test]
fn post_stop_when_push_and_finish_called_if_upstream_completes_with_push_and_finish() {
  let log = Log::default();
  expect_stop_after_push_and_finish(push_finish_reporting(&log), &log);
}

/// Interpreter must: postStop when pushAndFinish called with pushAndFinish if indirect upstream completes with pushAndFinish (`LifecycleInterpreterSpec.scala:143`).
#[test]
fn post_stop_when_push_and_finish_called_if_indirect_upstream_completes_with_push_and_finish() {
  let log = Log::default();
  expect_stop_after_push_and_finish(identity().via(push_finish_reporting(&log)).via(identity()), &log);
}

/// Interpreter must: postStop when pushAndFinish called with pushAndFinish if upstream completes with pushAndFinish and downstream immediately pulls (`LifecycleInterpreterSpec.scala:157`).
#[test]
fn post_stop_when_push_and_finish_called_and_downstream_immediately_pulls() {
  let log = Log::default();
  let concat = fold(String::new(), |all: &mut String, x: String| all.push_str(&x));
  expect_stop_after_push_and_finish(push_finish_reporting(&log).via(concat), &log);
}
