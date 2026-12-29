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

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::GraphInterpreter,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

struct LifecycleIdentityIn {
  log: Arc<Mutex<Vec<String>>>,
  on_complete_msg: Option<String>,
  record_error: bool,
}

impl InHandler for LifecycleIdentityIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<String>(InletId::new(0))?;
    cx.push(OutletId::new(0), elem).map_err(|_| StreamError::from_message("push failed"))
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(ref msg) = self.on_complete_msg {
      self.log.lock().unwrap().push(msg.clone());
    }
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    if self.record_error {
      self.log.lock().unwrap().push(error.to_string());
    }
    cx.fail_stage(error);
    Ok(())
  }
}

struct LifecycleIdentityOut;
impl OutHandler for LifecycleIdentityOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(InletId::new(0), cause);
    Ok(())
  }
}

struct PushFinishIn;
impl InHandler for PushFinishIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<String>(InletId::new(0))?;
    cx.push(OutletId::new(0), elem).map_err(|_| StreamError::from_message("push failed"))?;
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Err(StreamError::from_message("Cannot happen"))
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail_stage(error);
    Ok(())
  }
}

fn identity_stage(
  in_conn: usize,
  out_conn: usize,
  log: Arc<Mutex<Vec<String>>>,
  start_msg: Option<&str>,
  complete_msg: Option<&str>,
  stop_msg: Option<&str>,
  record_error: bool,
) -> StageLogic {
  let mut s = StageLogic::new(vec![in_conn], vec![out_conn]);
  if let Some(m) = start_msg {
    let m = String::from(m);
    let l = log.clone();
    s.set_pre_start(move |_| {
      l.lock().unwrap().push(m);
      Ok(())
    });
  }
  if let Some(m) = stop_msg {
    let m = String::from(m);
    let l = log.clone();
    s.set_post_stop(move || l.lock().unwrap().push(m));
  }
  s.set_in_handler(
    0,
    Box::new(LifecycleIdentityIn { log, on_complete_msg: complete_msg.map(String::from), record_error }),
  );
  s.set_out_handler(0, Box::new(LifecycleIdentityOut));
  s
}

#[test]
fn call_pre_start_in_order_on_stages() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let s0 = identity_stage(0, 1, log.clone(), Some("start-a"), None, None, false);
  let s1 = identity_stage(1, 2, log.clone(), Some("start-b"), None, None, false);
  let s2 = identity_stage(2, 3, log.clone(), Some("start-c"), None, None, false);
  let mut kit = GraphInterpreterSpecKit::one_bounded::<String>(vec![s0, s1, s2]);
  assert_eq!(*log.lock().unwrap(), vec!["start-a", "start-b", "start-c"]);
  kit.complete_upstream(0, 16);
}

#[test]
fn call_post_stop_in_order_when_upstream_completes() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let s0 = identity_stage(0, 1, log.clone(), None, Some("complete-a"), Some("stop-a"), false);
  let s1 = identity_stage(1, 2, log.clone(), None, Some("complete-b"), Some("stop-b"), false);
  let s2 = identity_stage(2, 3, log.clone(), None, Some("complete-c"), Some("stop-c"), false);
  let mut kit = GraphInterpreterSpecKit::one_bounded::<String>(vec![s0, s1, s2]);
  kit.complete_upstream(0, 16);
  assert_eq!(*log.lock().unwrap(), vec!["complete-a", "stop-a", "complete-b", "stop-b", "complete-c", "stop-c"]);
}

#[test]
fn call_post_stop_in_order_when_upstream_on_errors() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let s0 = identity_stage(0, 1, log.clone(), None, None, Some("stop-c"), true);
  let mut kit = GraphInterpreterSpecKit::one_bounded::<String>(vec![s0]);
  kit.fail_upstream(0, StreamError::from_message("Boom! Boom! Boom!"), 16);
  assert_eq!(*log.lock().unwrap(), vec!["Boom! Boom! Boom!", "stop-c"]);
}

#[test]
fn call_post_stop_in_order_when_downstream_cancels() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let s0 = identity_stage(0, 1, log.clone(), None, None, Some("stop-a"), false);
  let s1 = identity_stage(1, 2, log.clone(), None, None, Some("stop-b"), false);
  let s2 = identity_stage(2, 3, log.clone(), None, None, Some("stop-c"), false);
  let mut kit = GraphInterpreterSpecKit::one_bounded::<String>(vec![s0, s1, s2]);
  kit.cancel_downstream(4, None, 16);
  assert_eq!(*log.lock().unwrap(), vec!["stop-c", "stop-b", "stop-a"]);
}

#[test]
fn call_pre_start_before_post_stop_for_zero_port_stages() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let mut z0 = StageLogic::new(vec![], vec![]);
  let l1 = log.clone();
  z0.set_pre_start(move |_| {
    l1.lock().unwrap().push("start-a");
    Ok(())
  });
  let l2 = log.clone();
  z0.set_post_stop(move || l2.lock().unwrap().push("stop-a"));

  let mut z1 = StageLogic::new(vec![], vec![]);
  let l3 = log.clone();
  z1.set_pre_start(move |_| {
    l3.lock().unwrap().push("start-b");
    Ok(())
  });
  let l4 = log.clone();
  z1.set_post_stop(move || l4.lock().unwrap().push("stop-b"));

  let mut interp = GraphInterpreter::new(vec![z0, z1], vec![]);
  interp.init();
  assert_eq!(*log.lock().unwrap(), vec!["start-a", "stop-a", "start-b", "stop-b"]);
  assert!(interp.is_completed());
}

#[test]
fn on_error_when_pre_start_fails_and_with_stages_after() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let s0 = identity_stage(0, 1, log.clone(), None, None, None, false);
  let mut failer = StageLogic::new(vec![1], vec![2]);
  failer.set_pre_start(|_| Err(StreamError::from_message("Boom!")));
  failer
    .set_in_handler(0, Box::new(LifecycleIdentityIn { log: log.clone(), on_complete_msg: None, record_error: false }));
  failer.set_out_handler(0, Box::new(LifecycleIdentityOut));
  let s2 = identity_stage(2, 3, log, None, None, None, false);

  let mut kit = GraphInterpreterSpecKit::one_bounded::<String>(vec![s0, failer, s2]);
  kit.step_all();
  let evs = kit.last_events();
  assert!(evs.contains(&InterpreterTestEvent::Cancel(String::from("upstream"), Some(String::from("Boom!")))));
  assert!(evs.contains(&InterpreterTestEvent::OnError(String::from("downstream"), String::from("Boom!"))));
}

#[test]
fn not_blow_up_when_post_stop_fails() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let mut s = identity_stage(0, 1, log, None, None, None, false);
  s.set_post_stop(|| panic!("Boom!"));
  let mut kit = GraphInterpreterSpecKit::one_bounded::<String>(vec![s]);
  kit.complete_upstream(0, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnComplete(String::from("downstream"))]);
  assert!(kit.interpreter().stage(1).post_stop_error_seen());
}

#[test]
fn post_stop_when_push_and_finish_called() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let mut pf = StageLogic::new(vec![0], vec![1]);
  pf.set_in_handler(0, Box::new(PushFinishIn));
  pf.set_out_handler(0, Box::new(LifecycleIdentityOut));
  let l = log.clone();
  pf.set_post_stop(move || l.lock().unwrap().push(String::from("stop")));

  let mut kit = GraphInterpreterSpecKit::one_bounded::<String>(vec![pf]);
  kit.request_downstream(2, 16);
  assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("upstream"))]);

  kit.interpreter_mut().with_stage_context(0, |cx| {
    cx.push(OutletId::new(0), String::from("foo")).unwrap();
    cx.complete(OutletId::new(0));
  });
  kit.step_all();
  assert_eq!(
    kit.last_events(),
    vec![
      InterpreterTestEvent::OnNext(String::from("downstream"), String::from("\"foo\"")),
      InterpreterTestEvent::OnComplete(String::from("downstream")),
    ]
  );
  assert_eq!(*log.lock().unwrap(), vec!["stop"]);
}
