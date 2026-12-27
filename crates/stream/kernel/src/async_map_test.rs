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

//! Ports of the logging cases of `stream-tests/.../scaladsl/FlowMapAsyncSpec.scala` and
//! `FlowMapAsyncUnorderedSpec.scala` (`log error when ...`, `not log when log level is Off ...`,
//! #1893).
//!
//! `EventFilter.error(start, occurrences).intercept` becomes an actor subscribed to the `Error`
//! events of an actor system's event stream, whose `LogPublisher` the stage logs to (the
//! stage's `log`). The stream runs `Source(1 to 5) ~> stage ~> Sink.seq` on one
//! `GraphInterpreter`, delivering the stage's async callbacks until the sink completes.

extern crate std;

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use std::{
  collections::VecDeque,
  future::{ready, Future},
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll},
};

use super::{map_async::MapAsyncStage, map_async_unordered::MapAsyncUnorderedStage, StageFuture};
use crate::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{Error, LogClass, LogEvent, LogLevel, LogPublisher},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
};

const EVENT_LIMIT: usize = 10_000;
const MAP_ASYNC_PREFIX: &str = "Supervision strategy resumed after exception in MapAsync";
const MAP_ASYNC_UNORDERED_PREFIX: &str = "Supervision strategy resumed after exception in MapAsyncUnordered";

type Errors = Arc<Mutex<Vec<String>>>;

/// The `TestEventListener` side of `EventFilter.error`: records every `Error` event.
struct ErrorListener(Errors);

impl Actor for ErrorListener {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(error) = message.downcast_ref::<Error>() {
      self.0.lock().expect("errors").push(error.message().expect("the event carries a message").to_string());
    }
    Ok(())
  }
}

/// `Future(n)` on the dispatcher: completes through the stage's callback after one wake.
struct Dispatched(Option<Result<i32, StreamError>>, bool);

impl Future for Dispatched {
  type Output = Result<i32, StreamError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if !self.1 {
      self.1 = true;
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    self.0.take().map_or(Poll::Pending, Poll::Ready)
  }
}

struct SourceOut(VecDeque<i32>);

impl OutHandler for SourceOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.0.pop_front() {
      | Some(n) => cx.push(OutletId::new(0), n).map_err(|e| StreamError::from_message(format!("{e:?}"))),
      | None => {
        cx.complete(OutletId::new(0));
        Ok(())
      },
    }
  }
}

#[derive(Default)]
struct Received {
  elements: Vec<i32>,
  completed: bool,
}

struct SinkIn(Arc<Mutex<Received>>);

impl InHandler for SinkIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let n: i32 = cx.grab(InletId::new(0))?;
    self.0.lock().expect("received").elements.push(n);
    cx.pull(InletId::new(0)).map_err(|e| StreamError::from_message(format!("{e:?}")))
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("received").completed = true;
    Ok(())
  }
}

/// Runs `Source(1 to 5) ~> stage ~> Sink.seq` inside `EventFilter.error(start).intercept` and
/// returns the elements and the `Error` events whose message starts with `prefix`.
fn run_logged(prefix: &str, build: impl FnOnce(LogPublisher) -> StageLogic) -> (Vec<i32>, usize) {
  let mut system = ActorSystem::new("MapAsyncLogging", Arc::new(ChannelBoundary::new()));
  let errors: Errors = Arc::default();
  let keep = errors.clone();
  let listener = system.actor_of(Props::new(move || ErrorListener(keep.clone())));
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
  let log = LogPublisher::new(&system.event_stream(), "MapAsync", LogClass::new(0));

  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(SourceOut((1..=5).collect())));
  let received: Arc<Mutex<Received>> = Arc::default();
  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_in_handler(0, Box::new(SinkIn(received.clone())));
  let mut interpreter = GraphInterpreter::new(
    vec![source, build(log), sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  interpreter.init();
  interpreter.with_stage_context(2, |cx| cx.pull(InletId::new(0))).expect("sink").expect("pull");
  for _ in 0..EVENT_LIMIT {
    interpreter.execute(EVENT_LIMIT);
    let queued = interpreter.async_inputs().len();
    if queued == 0 {
      break;
    }
    interpreter.run_async_inputs(queued, EVENT_LIMIT);
  }
  system.run_until_idle();
  let received = received.lock().expect("received");
  assert!(received.completed, "the stream completes");
  let matched = errors.lock().expect("errors").iter().filter(|message| message.starts_with(prefix)).count();
  (received.elements.clone(), matched)
}

fn failing_future(n: i32) -> StageFuture<i32> {
  if n == 3 {
    Box::pin(ready(Err(StreamError::from_message("err3"))))
  } else {
    Box::pin(ready(Ok(n)))
  }
}

fn throwing_function(n: i32) -> Result<StageFuture<i32>, StreamError> {
  if n == 3 {
    Err(StreamError::from_message("err-sync"))
  } else {
    Ok(Box::pin(Dispatched(Some(Ok(n)), false)))
  }
}

fn map_async(
  f: fn(i32) -> Result<StageFuture<i32>, StreamError>,
  level: Option<LogLevel>,
) -> impl FnOnce(LogPublisher) -> StageLogic {
  move |log| {
    let stage =
      MapAsyncStage::new(4, f).unwrap().with_supervision_decider(SupervisionDecider::resuming()).with_logger(log);
    let stage = match level {
      | Some(level) => stage.with_failure_log_level(level),
      | None => stage,
    };
    stage.build_stage_logic(0, 1).0
  }
}

fn map_async_unordered(
  f: fn(i32) -> Result<StageFuture<i32>, StreamError>,
  level: Option<LogLevel>,
) -> impl FnOnce(LogPublisher) -> StageLogic {
  move |log| {
    let stage = MapAsyncUnorderedStage::new(4, f)
      .unwrap()
      .with_supervision_decider(SupervisionDecider::resuming())
      .with_logger(log);
    let stage = match level {
      | Some(level) => stage.with_failure_log_level(level),
      | None => stage,
    };
    stage.build_stage_logic(0, 1).0
  }
}

fn sorted(mut elements: Vec<i32>) -> Vec<i32> {
  elements.sort_unstable();
  elements
}

// A Flow with mapAsync must: log error when future fails with resume supervision
#[test]
fn a_flow_with_map_async_must_log_error_when_future_fails_with_resume_supervision() {
  let (elements, logged) = run_logged(MAP_ASYNC_PREFIX, map_async(|n| Ok(failing_future(n)), None));
  assert_eq!(elements, vec![1, 2, 4, 5]);
  assert_eq!(logged, 1);
}

// A Flow with mapAsync must: log error when mapAsync function throws with resume supervision
#[test]
fn a_flow_with_map_async_must_log_error_when_map_async_function_throws_with_resume_supervision() {
  let (elements, logged) = run_logged(MAP_ASYNC_PREFIX, map_async(throwing_function, None));
  assert_eq!(elements, vec![1, 2, 4, 5]);
  assert_eq!(logged, 1);
}

// A Flow with mapAsync must: not log when log level is Off and resume supervision is used
#[test]
fn a_flow_with_map_async_must_not_log_when_log_level_is_off_and_resume_supervision_is_used() {
  let (elements, logged) = run_logged(MAP_ASYNC_PREFIX, map_async(|n| Ok(failing_future(n)), Some(LogLevel::Off)));
  assert_eq!(elements, vec![1, 2, 4, 5]);
  assert_eq!(logged, 0);
}

// A Flow with mapAsyncUnordered must: log error when future fails with resume supervision
#[test]
fn a_flow_with_map_async_unordered_must_log_error_when_future_fails_with_resume_supervision() {
  let (elements, logged) = run_logged(MAP_ASYNC_UNORDERED_PREFIX, map_async_unordered(|n| Ok(failing_future(n)), None));
  assert_eq!(sorted(elements), vec![1, 2, 4, 5]);
  assert_eq!(logged, 1);
}

// A Flow with mapAsyncUnordered must: log error when mapAsyncUnordered function throws with resume supervision
#[test]
fn a_flow_with_map_async_unordered_must_log_error_when_map_async_unordered_function_throws_with_resume_supervision() {
  let (elements, logged) = run_logged(MAP_ASYNC_UNORDERED_PREFIX, map_async_unordered(throwing_function, None));
  assert_eq!(sorted(elements), vec![1, 2, 4, 5]);
  assert_eq!(logged, 1);
}

// A Flow with mapAsyncUnordered must: not log when log level is Off and resume supervision is used
#[test]
fn a_flow_with_map_async_unordered_must_not_log_when_log_level_is_off_and_resume_supervision_is_used() {
  let (elements, logged) =
    run_logged(MAP_ASYNC_UNORDERED_PREFIX, map_async_unordered(|n| Ok(failing_future(n)), Some(LogLevel::Off)));
  assert_eq!(sorted(elements), vec![1, 2, 4, 5]);
  assert_eq!(logged, 0);
}
