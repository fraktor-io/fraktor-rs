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

//! Port of `stream-tests/.../impl/GraphStageLogicSpec.scala` (#1886).

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

struct EmitAllAndCompleteOut;
impl OutHandler for EmitAllAndCompleteOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.emit_multiple(OutletId::new(0), vec![1_i32, 2, 3, 4]).map_err(|_| StreamError::from_message("emit failed"))?;
    cx.complete_stage();
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

struct EagerTerminateIn;
impl InHandler for EagerTerminateIn {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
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

struct PullCompletesStageOut(Arc<Mutex<Vec<&'static str>>>);
impl OutHandler for PullCompletesStageOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete_stage();
    self.0.lock().unwrap().push("pulled");
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    cx.complete_stage();
    Ok(())
  }
}

#[test]
fn emit_all_things_before_completing() {
  let mut stage = StageLogic::new(vec![0], vec![1]);
  stage.set_in_handler(0, Box::new(EagerTerminateIn));
  stage.set_out_handler(0, Box::new(EmitAllAndCompleteOut));

  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![stage]);
  let mut received = Vec::new();
  for _ in 0..4 {
    kit.request_downstream(2, 16);
    received.extend(kit.last_events());
  }
  assert_eq!(
    received,
    vec![
      InterpreterTestEvent::OnNext(String::from("downstream"), String::from("1")),
      InterpreterTestEvent::Cancel(String::from("upstream"), None),
      InterpreterTestEvent::OnNext(String::from("downstream"), String::from("2")),
      InterpreterTestEvent::OnNext(String::from("downstream"), String::from("3")),
      InterpreterTestEvent::OnNext(String::from("downstream"), String::from("4")),
      InterpreterTestEvent::OnComplete(String::from("downstream")),
    ]
  );
  assert!(kit.interpreter().is_completed());
}

#[test]
fn emit_properly_after_empty_iterable() {
  struct EmptyThen42Out;
  impl OutHandler for EmptyThen42Out {
    fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      cx.emit_multiple(OutletId::new(0), Vec::<i32>::new()).map_err(|_| StreamError::from_message("emit failed"))?;
      cx.emit(OutletId::new(0), 42_i32).map_err(|_| StreamError::from_message("emit failed"))?;
      cx.complete_stage();
      Ok(())
    }

    fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
      cx.complete_stage();
      Ok(())
    }
  }

  let mut stage = StageLogic::new(vec![0], vec![1]);
  stage.set_in_handler(0, Box::new(EagerTerminateIn));
  stage.set_out_handler(0, Box::new(EmptyThen42Out));
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![stage]);
  kit.request_downstream(2, 16);
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::OnNext(String::from("downstream"), String::from("42"))));
  assert!(evs.contains(&InterpreterTestEvent::OnComplete(String::from("downstream"))));
}

#[test]
fn invoke_lifecycle_hooks_in_the_right_order() {
  let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let mut stage = StageLogic::new(vec![0], vec![1]);
  stage.set_in_handler(0, Box::new(EagerTerminateIn));
  stage.set_out_handler(0, Box::new(PullCompletesStageOut(log.clone())));
  let l1 = log.clone();
  stage.set_pre_start(move |_| {
    l1.lock().unwrap().push("preStart");
    Ok(())
  });
  let l2 = log.clone();
  stage.set_post_stop(move || l2.lock().unwrap().push("postStop"));

  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![stage]);
  kit.request_downstream(2, 16);
  assert_eq!(*log.lock().unwrap(), vec!["preStart", "pulled", "postStop"]);
  assert_eq!(kit.interpreter().stage(1).post_stop_count(), 1);
}

#[test]
fn detect_missing_in_and_out_handlers() {
  let s = StageLogic::new(vec![0], vec![1]);
  assert!(!s.has_in_handler(0));
  assert!(!s.has_out_handler(0));
}
