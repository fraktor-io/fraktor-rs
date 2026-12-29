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

//! Port of `stream-tests/.../impl/fusing/InterpreterSpec.scala` (#1886).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

use std::sync::Arc;
use std::sync::Mutex;
struct MapIn(Box<dyn Fn(i32) -> i32 + Send>);
impl InHandler for MapIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), (self.0)(v)).map_err(|_| StreamError::from_message("push failed"))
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

struct FilterIn(Box<dyn Fn(i32) -> bool + Send>);
impl InHandler for FilterIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    if (self.0)(v) {
      cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("push failed"))
    } else {
      cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
    }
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

struct TakeIn(usize);
impl InHandler for TakeIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    if self.0 > 0 {
      self.0 -= 1;
      cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("push failed"))?;
      if self.0 == 0 {
        cx.complete_stage();
      }
    }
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

struct DropIn(usize);
impl InHandler for DropIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    if self.0 > 0 {
      self.0 -= 1;
      cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
    } else {
      cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("push failed"))
    }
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

struct PullForwardOut;
impl OutHandler for PullForwardOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

fn map_op(in_c: usize, out_c: usize, f: impl Fn(i32) -> i32 + Send + 'static) -> StageLogic {
  let mut s = StageLogic::new(vec![in_c], vec![out_c]);
  s.set_in_handler(0, Box::new(MapIn(Box::new(f))));
  s.set_out_handler(0, Box::new(PullForwardOut));
  s
}

#[test]
fn implement_map_and_chain_of_maps_correctly() {
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![
    map_op(0, 1, |x| x + 1),
    map_op(1, 2, |x| x * 2),
    map_op(2, 3, |x| x + 1),
  ]);
  assert!(kit.last_events().is_empty());

  kit.request_downstream(4, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);
  kit.push_upstream(0, 0_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("3"))]);

  kit.request_downstream(4, 16);
  kit.clear_events();
  kit.push_upstream(0, 1_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("5"))]);

  kit.cancel_downstream(4, None, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::Cancel(String::from("upstream"), None)]);
}

#[test]
fn work_with_only_boundary_ops() {
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![]);
  kit.request_downstream(1, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);
  kit.push_upstream(0, 0_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("0"))]);
  kit.complete_upstream(0, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnComplete(String::from("downstream"))]);
}

#[test]
fn implement_filter_take_and_drop_correctly() {
  let mut flt = StageLogic::new(vec![0], vec![1]);
  flt.set_in_handler(0, Box::new(FilterIn(Box::new(|x| x != 0))));
  flt.set_out_handler(0, Box::new(PullForwardOut));
  let mut drp = StageLogic::new(vec![1], vec![2]);
  drp.set_in_handler(0, Box::new(DropIn(1)));
  drp.set_out_handler(0, Box::new(PullForwardOut));
  let mut tk = StageLogic::new(vec![2], vec![3]);
  tk.set_in_handler(0, Box::new(TakeIn(1)));
  tk.set_out_handler(0, Box::new(PullForwardOut));

  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![flt, drp, tk]);
  kit.request_downstream(4, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  kit.push_upstream(0, 0_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  kit.push_upstream(0, 1_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  kit.push_upstream(0, 2_i32, 16);
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::OnNext(String::from("downstream"), String::from("2"))));
  assert!(evs.contains(&InterpreterTestEvent::OnComplete(String::from("downstream"))));
  assert!(evs.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), None)));
}

#[test]
fn fuzzing_mode_with_deterministic_seed_delivers_all_elements() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let src = GraphInterpreterSpecKit::upstream_probe("upstream", 0, events.clone());
  let m0 = map_op(0, 1, |x| x + 1);
  let m1 = map_op(1, 2, |x| x * 3);
  let sink = GraphInterpreterSpecKit::downstream_probe::<i32>("downstream", 2, events.clone());
  let mut kit = GraphInterpreterSpecKit::uninitialized(
    vec![src, m0, m1, sink],
    vec![
      fraktor_stream_kernel::kernel::interpreter::Connection::new(Some((0, 0)), Some((1, 0))),
      fraktor_stream_kernel::kernel::interpreter::Connection::new(Some((1, 0)), Some((2, 0))),
      fraktor_stream_kernel::kernel::interpreter::Connection::new(Some((2, 0)), Some((3, 0))),
    ],
    events,
  )
  .with_fuzzing_seed(0xCAFE_BABE);
  kit.init();
  kit.request_downstream(3, 32);
  kit.clear_events();
  kit.push_upstream(0, 4_i32, 32);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("15"))]);
}
