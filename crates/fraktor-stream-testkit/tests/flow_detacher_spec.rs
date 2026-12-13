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

//! Port of `stream-tests/.../scaladsl/FlowDetacherSpec.scala` (#1888).

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  fusing::DetacherLogic,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};

struct PullableSourceOut {
  pulls: Arc<AtomicUsize>,
}

impl OutHandler for PullableSourceOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.pulls.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

struct CollectingSinkIn {
  items: Arc<Mutex<Vec<i32>>>,
  errors: Arc<AtomicUsize>,
  completed: Arc<AtomicUsize>,
}

impl InHandler for CollectingSinkIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem: i32 = cx.grab(InletId::new(0))?;
    self.items.lock().unwrap().push(elem);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.completed.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _err: StreamError) -> Result<(), StreamError> {
    self.errors.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn detacher_passes_elements_through_in_order() {
  let pulls = Arc::new(AtomicUsize::new(0));
  let items = Arc::new(Mutex::new(Vec::new()));
  let errors = Arc::new(AtomicUsize::new(0));
  let completed = Arc::new(AtomicUsize::new(0));

  let mut src = StageLogic::new(vec![], vec![0]);
  src.set_out_handler(0, Box::new(PullableSourceOut { pulls: pulls.clone() }));

  let detacher = DetacherLogic::<i32>::new(InletId::new(0), OutletId::new(0));
  let det_stage = detacher.build_stage_logic(0, 1);

  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_in_handler(0, Box::new(CollectingSinkIn { items: items.clone(), errors, completed }));

  let mut interp = GraphInterpreter::new(
    vec![src, det_stage, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  interp.init();
  let _ = interp.execute(16);
  assert_eq!(pulls.load(Ordering::SeqCst), 1);

  interp.with_stage_context(0, |cx| cx.push(OutletId::new(0), 10i32)).unwrap().unwrap();
  let _ = interp.execute(16);
  assert!(detacher.is_holding());

  interp.with_stage_context(2, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
  let _ = interp.execute(16);
  assert_eq!(*items.lock().unwrap(), vec![10]);
}

#[test]
fn detacher_passes_upstream_failure_through() {
  let pulls = Arc::new(AtomicUsize::new(0));
  let items = Arc::new(Mutex::new(Vec::new()));
  let errors = Arc::new(AtomicUsize::new(0));
  let completed = Arc::new(AtomicUsize::new(0));

  let mut src = StageLogic::new(vec![], vec![0]);
  src.set_out_handler(0, Box::new(PullableSourceOut { pulls }));

  let detacher = DetacherLogic::<i32>::new(InletId::new(0), OutletId::new(0));
  let det_stage = detacher.build_stage_logic(0, 1);

  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_in_handler(0, Box::new(CollectingSinkIn { items, errors: errors.clone(), completed }));

  let mut interp = GraphInterpreter::new(
    vec![src, det_stage, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  interp.init();
  interp.with_stage_context(0, |cx| cx.fail(OutletId::new(0), StreamError::from_message("detacher-boom"))).unwrap();
  let _ = interp.execute(16);
  assert_eq!(errors.load(Ordering::SeqCst), 1);
}

#[test]
fn detacher_holds_last_element_across_upstream_completion_until_pulled() {
  let detacher = DetacherLogic::<i32>::new(InletId::new(0), OutletId::new(0));
  detacher.receive_elem(99);
  detacher.on_upstream_complete_standalone();
  assert!(detacher.is_holding());
  assert!(!detacher.is_completed());
  assert_eq!(detacher.on_downstream_pull_standalone(), Some(99));
  assert!(detacher.is_completed());
}
