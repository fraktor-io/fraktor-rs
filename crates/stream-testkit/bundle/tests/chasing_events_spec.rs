// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../impl/fusing/ChasingEventsSpec.scala` (#1886).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

struct CancelAfterSecondPull {
  first: bool,
}

impl OutHandler for CancelAfterSecondPull {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))?;
    if !self.first {
      cx.cancel(InletId::new(0), None);
    }
    self.first = false;
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

struct ForwardIn;
impl InHandler for ForwardIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), elem).map_err(|_| StreamError::from_message("push failed"))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

struct PushThenCompleteIn;
impl InHandler for PushThenCompleteIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), elem).map_err(|_| StreamError::from_message("push failed"))?;
    cx.complete(OutletId::new(0));
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

struct PushThenFailIn;
impl InHandler for PushThenFailIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), elem).map_err(|_| StreamError::from_message("push failed"))?;
    cx.fail(OutletId::new(0), StreamError::from_message("test failure"));
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

struct ForwardOut;
impl OutHandler for ForwardOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

#[test]
fn propagate_cancel_if_enqueued_immediately_after_pull() {
  let mut stage = StageLogic::new(vec![0], vec![1]);
  stage.set_in_handler(0, Box::new(ForwardIn));
  stage.set_out_handler(0, Box::new(CancelAfterSecondPull { first: true }));

  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![stage]);
  kit.request_downstream(2, 16);
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  kit.push_upstream(0, 0_i32, 16);
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("0"))]);

  kit.request_downstream(2, 16);
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::Cancel(String::from("upstream"), None)]);
}

#[test]
fn propagate_complete_if_enqueued_immediately_after_push() {
  let mut stage = StageLogic::new(vec![0], vec![1]);
  stage.set_in_handler(0, Box::new(PushThenCompleteIn));
  stage.set_out_handler(0, Box::new(ForwardOut));

  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![stage]);
  kit.request_downstream(2, 16);
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  kit.push_upstream(0, 1_i32, 16);
  assert_eq!(
    *kit.last_events(),
    vec![
      InterpreterTestEvent::OnNext(String::from("downstream"), String::from("1")),
      InterpreterTestEvent::OnComplete(String::from("downstream")),
    ]
  );
}

#[test]
fn propagate_failure_if_enqueued_immediately_after_push() {
  let mut stage = StageLogic::new(vec![0], vec![1]);
  stage.set_in_handler(0, Box::new(PushThenFailIn));
  stage.set_out_handler(0, Box::new(ForwardOut));

  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![stage]);
  kit.request_downstream(2, 16);
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  kit.push_upstream(0, 1_i32, 16);
  let events = kit.last_events();
  let [next, InterpreterTestEvent::OnError(label, error)] = &events[..] else {
    panic!("expected an element and a failure, got {events:?}");
  };
  assert_eq!(*next, InterpreterTestEvent::OnNext(String::from("downstream"), String::from("1")));
  assert_eq!((label.as_str(), error.to_string().as_str()), ("downstream", "test failure"));
}
