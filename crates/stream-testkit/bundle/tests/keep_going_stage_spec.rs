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

//! Port of `stream-tests/.../impl/fusing/KeepGoingStageSpec.scala` (#1886).

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, StageContext, StageLogic},
};

struct KeepGoingSinkIn(Arc<Mutex<Vec<&'static str>>>);

impl InHandler for KeepGoingSinkIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(|_| StreamError::from_message("pull failed"))
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().push("UpstreamCompleted");
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }
}

fn make_keep_going_sink(keep_alive: bool) -> (GraphInterpreter, Arc<Mutex<Vec<&'static str>>>) {
  let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let src = StageLogic::new(vec![], vec![0]);
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_pre_start(move |cx| {
    cx.set_keep_going(keep_alive);
    Ok(())
  });
  sink.set_in_handler(0, Box::new(KeepGoingSinkIn(log.clone())));
  let post_log = log.clone();
  sink.set_post_stop(move || post_log.lock().unwrap().push("PostStop"));

  let mut interp = GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interp.init();
  (interp, log)
}

#[test]
fn still_be_alive_after_all_ports_have_been_closed_until_explicitly_closed() {
  let (mut interp, log) = make_keep_going_sink(true);
  interp.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
  interp.execute(8);
  assert_eq!(*log.lock().unwrap(), vec!["UpstreamCompleted"]);
  assert!(!interp.stage(1).is_finalized());

  interp.with_stage_context(1, |cx| {
    cx.complete_stage();
    log.lock().unwrap().push("EndOfEventHandler");
  });
  assert_eq!(*log.lock().unwrap(), vec!["UpstreamCompleted", "EndOfEventHandler", "PostStop"]);
  assert!(interp.stage(1).is_finalized());
}

#[test]
fn still_be_alive_after_all_ports_have_been_closed_until_explicitly_failed() {
  let (mut interp, log) = make_keep_going_sink(true);
  interp.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
  interp.execute(8);
  assert!(!interp.stage(1).is_finalized());

  interp.with_stage_context(1, |cx| {
    cx.fail_stage(StreamError::from_message("test"));
    log.lock().unwrap().push("EndOfEventHandler");
  });
  assert_eq!(*log.lock().unwrap(), vec!["UpstreamCompleted", "EndOfEventHandler", "PostStop"]);
  assert!(interp.stage(1).is_finalized());
}

#[test]
fn still_be_alive_after_all_ports_have_been_closed_until_implicitly_failed_via_exception() {
  let (mut interp, log) = make_keep_going_sink(true);
  interp.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
  interp.execute(8);
  assert_eq!(*log.lock().unwrap(), vec!["UpstreamCompleted"]);
  assert!(!interp.stage(1).is_finalized());

  // Separate callback after all ports closed triggers implicit failure through handler panic/error boundary.
  interp.invoke_stage_callback(1, |_cx| Err(StreamError::from_message("implicit-callback-failure")));
  assert_eq!(*log.lock().unwrap(), vec!["UpstreamCompleted", "PostStop"]);
  assert!(interp.stage(1).is_finalized());
}

#[test]
fn close_down_early_if_keep_alive_is_not_requested() {
  let (mut interp, log) = make_keep_going_sink(false);
  interp.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
  interp.execute(8);
  assert_eq!(*log.lock().unwrap(), vec!["UpstreamCompleted", "PostStop"]);
  assert!(interp.stage(1).is_finalized());
}
