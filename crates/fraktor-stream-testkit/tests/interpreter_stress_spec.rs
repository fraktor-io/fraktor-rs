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

//! Port of `stream-tests/.../impl/fusing/InterpreterStressSpec.scala` (#1886).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

struct AddOneIn;
impl InHandler for AddOneIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), v + 1).map_err(|_| StreamError::from_message("push failed"))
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

struct TakeOneIn;
impl InHandler for TakeOneIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("push failed"))?;
    cx.complete_stage();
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
fn work_with_long_chain_of_maps_without_stack_overflow() {
  let chain_len = 512_usize;
  let middle: Vec<StageLogic> = (0..chain_len)
    .map(|i| {
      let mut s = StageLogic::new(vec![i], vec![i + 1]);
      s.set_in_handler(0, Box::new(AddOneIn));
      s.set_out_handler(0, Box::new(ForwardOut));
      s
    })
    .collect();
  let sink_id = chain_len + 1;
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(middle);

  for i in 0..10_i32 {
    kit.request_downstream(sink_id, 100_000);
    assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);
    kit.push_upstream(0, i, 100_000);
    let expected = format!("{}", i + chain_len as i32);
    assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), expected)]);
  }
  kit.complete_upstream(0, 100_000);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnComplete(String::from("downstream"))]);
  assert!(kit.interpreter().is_completed());
}

#[test]
fn work_with_long_chain_of_takes_and_cascading_completion() {
  let chain_len = 256_usize;
  let middle: Vec<StageLogic> = (0..chain_len)
    .map(|i| {
      let mut s = StageLogic::new(vec![i], vec![i + 1]);
      s.set_in_handler(0, Box::new(TakeOneIn));
      s.set_out_handler(0, Box::new(ForwardOut));
      s
    })
    .collect();
  let sink_id = chain_len + 1;
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(middle);

  kit.request_downstream(sink_id, 100_000);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);
  kit.push_upstream(0, 0_i32, 100_000);
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::OnNext(String::from("downstream"), String::from("0"))));
  assert!(evs.contains(&InterpreterTestEvent::OnComplete(String::from("downstream"))));
  assert!(evs.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), None)));
  assert!(kit.interpreter().is_completed());
}
