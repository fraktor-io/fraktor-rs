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

//! Port of `stream-tests/.../impl/fusing/InterpreterSupervisionSpec.scala` (#1886).

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

use std::iter;
use std::mem;
struct SupervisedMapIn {
  func: Box<dyn Fn(i32) -> Result<i32, StreamError> + Send>,
  decider: SupervisionDecider,
}

impl InHandler for SupervisedMapIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let x = cx.grab::<i32>(InletId::new(0))?;
    match (self.func)(x) {
      | Ok(v) => cx.push(OutletId::new(0), v).map_err(|_| StreamError::from_message("push failed")),
      | Err(err) => {
        if self.decider.keeps_stage_open(&err) {
          cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
        } else {
          Err(err)
        }
      },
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

fn map_stage(
  in_conn: usize,
  out_conn: usize,
  decider: SupervisionDecider,
  func: impl Fn(i32) -> Result<i32, StreamError> + Send + 'static,
) -> StageLogic {
  let mut s = StageLogic::new(vec![in_conn], vec![out_conn]);
  s.set_supervision_decider(decider.clone());
  s.set_in_handler(0, Box::new(SupervisedMapIn { func: Box::new(func), decider }));
  s.set_out_handler(0, Box::new(PullForwardOut));
  s
}

struct GroupedIn {
  n: usize,
  buf: Vec<i32>,
}

impl InHandler for GroupedIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let v = cx.grab::<i32>(InletId::new(0))?;
    self.buf.push(v);
    if self.buf.len() == self.n {
      let batch = mem::take(&mut self.buf);
      cx.push(OutletId::new(0), batch).map_err(|_| StreamError::from_message("push failed"))
    } else {
      cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
    }
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !self.buf.is_empty() {
      let batch = mem::take(&mut self.buf);
      cx.emit(OutletId::new(0), batch).map_err(|_| StreamError::from_message("emit failed"))?;
    }
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

#[test]
fn handle_external_failure() {
  let s = map_stage(0, 1, SupervisionDecider::stopping(), |x| Ok(x + 1));
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![s]);
  assert!(kit.last_events().is_empty());

  kit.fail_upstream(0, StreamError::from_message("TE"), 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnError(String::from("downstream"), String::from("TE"))]);
}

#[test]
fn emit_failure_when_op_throws() {
  let s =
    map_stage(
      0,
      1,
      SupervisionDecider::stopping(),
      |x| {
        if x == 0 {
          Err(StreamError::from_message("TE"))
        } else {
          Ok(x)
        }
      },
    );
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![s]);
  kit.request_downstream(2, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);
  kit.push_upstream(0, 2_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("2"))]);

  kit.request_downstream(2, 16);
  kit.clear_events();
  kit.push_upstream(0, 0_i32, 16);
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), Some(String::from("TE")))));
  assert!(evs.contains(&InterpreterTestEvent::OnError(String::from("downstream"), String::from("TE"))));
}

#[test]
fn emit_failure_when_op_throws_in_middle_of_chain() {
  let s0 = map_stage(0, 1, SupervisionDecider::stopping(), |x| Ok(x + 1));
  let s1 = map_stage(1, 2, SupervisionDecider::stopping(), |x| {
    if x == 0 {
      Err(StreamError::from_message("TE"))
    } else {
      Ok(x + 10)
    }
  });
  let s2 = map_stage(2, 3, SupervisionDecider::stopping(), |x| Ok(x + 100));
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![s0, s1, s2]);

  kit.request_downstream(4, 16);
  kit.clear_events();
  kit.push_upstream(0, 2_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("113"))]);

  kit.request_downstream(4, 16);
  kit.clear_events();
  kit.push_upstream(0, -1_i32, 16);
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), Some(String::from("TE")))));
  assert!(evs.contains(&InterpreterTestEvent::OnError(String::from("downstream"), String::from("TE"))));
}

#[test]
fn resume_when_map_throws() {
  let s =
    map_stage(
      0,
      1,
      SupervisionDecider::resuming(),
      |x| {
        if x == 0 {
          Err(StreamError::from_message("TE"))
        } else {
          Ok(x)
        }
      },
    );
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![s]);
  kit.request_downstream(2, 16);
  kit.clear_events();
  kit.push_upstream(0, 2_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("2"))]);

  kit.request_downstream(2, 16);
  kit.clear_events();
  kit.push_upstream(0, 0_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  kit.push_upstream(0, 3_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("3"))]);
}

#[test]
fn resume_when_map_throws_in_middle_of_chain() {
  let dec = SupervisionDecider::resuming();
  let s0 = map_stage(0, 1, dec.clone(), |x| Ok(x + 1));
  let s1 = map_stage(1, 2, dec.clone(), |x| if x == 0 { Err(StreamError::from_message("TE")) } else { Ok(x + 10) });
  let s2 = map_stage(2, 3, dec, |x| Ok(x + 100));
  let mut kit = GraphInterpreterSpecKit::one_bounded::<i32>(vec![s0, s1, s2]);

  kit.request_downstream(4, 16);
  kit.clear_events();
  kit.push_upstream(0, 2_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("113"))]);

  kit.request_downstream(4, 16);
  kit.clear_events();
  kit.push_upstream(0, -1_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  kit.push_upstream(0, 3_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("114"))]);
}

#[test]
fn resume_when_map_throws_before_grouped() {
  let dec = SupervisionDecider::resuming();
  let s0 = map_stage(0, 1, dec.clone(), |x| Ok(x + 1));
  let s1 = map_stage(1, 2, dec, |x| if x <= 0 { Err(StreamError::from_message("TE")) } else { Ok(x + 10) });
  let mut grp = StageLogic::new(vec![2], vec![3]);
  grp.set_in_handler(0, Box::new(GroupedIn { n: 3, buf: Vec::new() }));
  grp.set_out_handler(0, Box::new(PullForwardOut));
  let mut kit = GraphInterpreterSpecKit::one_bounded::<Vec<i32>>(vec![s0, s1, grp]);

  kit.request_downstream(4, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);
  kit.push_upstream(0, 2_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);
  kit.push_upstream(0, -1_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);
  kit.push_upstream(0, 3_i32, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);
  kit.push_upstream(0, 4_i32, 16);
  assert_eq!(
    kit.last_events(),
    vec![InterpreterTestEvent::OnNext(String::from("downstream"), String::from("[13, 14, 15]"))]
  );
}

#[test]
fn complete_after_resume_when_map_throws_before_grouped() {
  let dec = SupervisionDecider::resuming();
  let s0 = map_stage(0, 1, dec.clone(), |x| Ok(x + 1));
  let s1 = map_stage(1, 2, dec, |x| if x <= 0 { Err(StreamError::from_message("TE")) } else { Ok(x + 10) });
  let mut grp = StageLogic::new(vec![2], vec![3]);
  grp.set_in_handler(0, Box::new(GroupedIn { n: 1000, buf: Vec::new() }));
  grp.set_out_handler(0, Box::new(PullForwardOut));
  let mut kit = GraphInterpreterSpecKit::one_bounded::<Vec<i32>>(vec![s0, s1, grp]);

  kit.request_downstream(4, 16);
  kit.clear_events();
  kit.push_upstream(0, 2_i32, 16);
  kit.clear_events();
  kit.push_upstream(0, -1_i32, 16);
  kit.clear_events();
  kit.push_upstream(0, 3_i32, 16);
  kit.clear_events();
  kit.complete_upstream(0, 16);
  assert_eq!(
    kit.last_events(),
    vec![
      InterpreterTestEvent::OnNext(String::from("downstream"), String::from("[13, 14]")),
      InterpreterTestEvent::OnComplete(String::from("downstream")),
    ]
  );
}

type ExpandIter = Box<dyn Iterator<Item = Result<i32, StreamError>> + Send>;
type ExpandSeedFn = Box<dyn FnMut(i32) -> Result<ExpandIter, StreamError> + Send>;

struct ExpandState {
  current_iter: Option<ExpandIter>,
  seed_fn: ExpandSeedFn,
}

struct ExpandIn(Arc<Mutex<ExpandState>>);
impl InHandler for ExpandIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<i32>(InletId::new(0))?;
    let mut st = self.0.lock().unwrap();
    let iter = (st.seed_fn)(elem)?;
    st.current_iter = Some(iter);
    if cx.is_available_out(OutletId::new(0)) {
      if let Some(ref mut it) = st.current_iter {
        if let Some(res) = it.next() {
          let out = res?;
          drop(st);
          cx.push(OutletId::new(0), out).map_err(|_| StreamError::from_message("push failed"))?;
        }
      }
    }
    if !cx.has_been_pulled(InletId::new(0)) {
      cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))?;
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

struct ExpandOut(Arc<Mutex<ExpandState>>);
impl OutHandler for ExpandOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let next_val = {
      let mut st = self.0.lock().unwrap();
      st.current_iter.as_mut().and_then(Iterator::next)
    };
    if let Some(res) = next_val {
      let out = res?;
      cx.push(OutletId::new(0), out).map_err(|_| StreamError::from_message("push failed"))?;
    } else if !cx.has_been_pulled(InletId::new(0)) {
      cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))?;
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

fn expand_stage(
  in_c: usize,
  out_c: usize,
  seed_fn: impl FnMut(i32) -> Result<ExpandIter, StreamError> + Send + 'static,
) -> StageLogic {
  let state = Arc::new(Mutex::new(ExpandState { current_iter: None, seed_fn: Box::new(seed_fn) }));
  let mut stage = StageLogic::new(vec![in_c], vec![out_c]);
  stage.set_in_handler(0, Box::new(ExpandIn(state.clone())));
  stage.set_out_handler(0, Box::new(ExpandOut(state)));
  stage
}

#[test]
fn fail_when_expand_seed_or_expander_throws() {
  // 1. Seed function fails on input 2 while input 1's iterator still has remaining elements.
  let seed_fail = expand_stage(0, 1, |x| {
    if x == 2 {
      Err(StreamError::from_message("TE-seed"))
    } else {
      Ok(Box::new(vec![Ok(x), Ok(x), Ok(x)].into_iter()))
    }
  });
  let mut kit1 = GraphInterpreterSpecKit::one_bounded::<i32>(vec![seed_fail]);
  kit1.request_downstream(2, 16);
  kit1.clear_events();
  kit1.push_upstream(0, 1_i32, 16);
  let evs1_first = kit1.last_events();
  assert!(evs1_first.contains(&InterpreterTestEvent::OnNext(String::from("downstream"), String::from("1"))));
  assert!(evs1_first.contains(&InterpreterTestEvent::RequestOne(String::from("upstream"))));
  kit1.clear_events();
  // Push 2 while input 1's iterator still has elements -> seed fails immediately on push 2.
  kit1.push_upstream(0, 2_i32, 16);
  let evs1 = kit1.last_events();
  assert!(evs1.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), Some(String::from("TE-seed")))));
  assert!(evs1.contains(&InterpreterTestEvent::OnError(String::from("downstream"), String::from("TE-seed"))));

  // 2. Expander iterator fails on subsequent downstream pull after input 2 replaces input 1's
  //    still-active iterator (no failure on push 2 itself).
  let expander_fail = expand_stage(0, 1, |x| {
    if x == 2 {
      Ok(Box::new(iter::once(Err(StreamError::from_message("TE-expand")))))
    } else {
      Ok(Box::new(vec![Ok(x), Ok(x), Ok(x)].into_iter()))
    }
  });
  let mut kit2 = GraphInterpreterSpecKit::one_bounded::<i32>(vec![expander_fail]);
  kit2.request_downstream(2, 16);
  kit2.clear_events();
  kit2.push_upstream(0, 1_i32, 16);
  let evs2_first = kit2.last_events();
  assert!(evs2_first.contains(&InterpreterTestEvent::OnNext(String::from("downstream"), String::from("1"))));
  assert!(evs2_first.contains(&InterpreterTestEvent::RequestOne(String::from("upstream"))));
  kit2.clear_events();
  // Push 2 while downstream has NOT pulled again -> replaces iterator without failing yet.
  kit2.push_upstream(0, 2_i32, 16);
  let evs2_push2 = kit2.last_events();
  assert!(!evs2_push2.iter().any(|e| matches!(e, InterpreterTestEvent::OnError(_, _))));
  kit2.clear_events();
  // Next downstream pull advances input 2's expander iterator and propagates Cancel + OnError.
  kit2.request_downstream(2, 16);
  let evs2 = kit2.last_events();
  assert!(evs2.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), Some(String::from("TE-expand")))));
  assert!(evs2.contains(&InterpreterTestEvent::OnError(String::from("downstream"), String::from("TE-expand"))));
}
