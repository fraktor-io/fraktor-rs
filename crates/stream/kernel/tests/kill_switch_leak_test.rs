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

//! `Arc` leak and re-entry checks of the kill switches and the stage async callbacks (#1896):
//! a registry that outlives a stage keeps it only weakly, nothing runs under a lock, and a
//! value dropped while its stage stops may call back into it.

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  flow_control::{KillSwitch, KillSwitches, SharedKillSwitch},
  interpreter::{Connection, GraphInterpreter},
  operators::FlowStage,
  shape::InletId,
  stage::{
    callback::AsyncCallback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
  },
};
use fraktor_stream_kernel_domain::{
  async_slots::AsyncCallbackPhase,
  termination_signal::{SignalKind, TerminationState},
};

const LIMIT: usize = 1_000;

struct SilentOut;

impl OutHandler for SilentOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// A sink whose completion handler calls back into the switch that completed it.
struct ReentrantSink {
  switch: SharedKillSwitch,
  finished: Arc<Mutex<Option<bool>>>,
}

impl InHandler for ReentrantSink {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.switch.abort(StreamError::from_message("re-entered"));
    self.switch.shutdown();
    *self.finished.lock().unwrap() = Some(true);
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    *self.finished.lock().unwrap() = Some(false);
    cx.fail_stage(error);
    Ok(())
  }
}

fn source() -> StageLogic {
  let mut logic = StageLogic::new(vec![], vec![0]);
  logic.set_out_handler(0, Box::new(SilentOut));
  logic
}

#[test]
fn a_dropped_stage_is_not_kept_alive_by_its_switch() {
  let switch = KillSwitches::shared("switch");
  let flow: Box<dyn FlowStage<Mat = SharedKillSwitch>> = Box::new(switch.flow::<i32>());
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let cx = CreateContext::new(&attrs, &env);
  let (mut logic, _) = flow.create_logic_and_materialized_value(0, 1, &cx).expect("kill switch logic");
  let captured = Arc::new(());
  let held = Arc::downgrade(&captured);
  let probe = logic.async_callback(move |_cx, _value: i32| {
    let _keep = &captured;
    Ok(())
  });
  assert_eq!(switch.termination_signal().listener_count(), 0, "unstarted stage must not register before pre_start");

  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  let mut interpreter = GraphInterpreter::new(
    vec![source(), logic, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  interpreter.init();
  assert_eq!(switch.termination_signal().listener_count(), 1);

  drop(interpreter);
  assert!(held.upgrade().is_none(), "the handler must be released with its stage (Weak::upgrade is None)");
  assert_eq!(probe.phase(), AsyncCallbackPhase::Stopped);
  assert_eq!(switch.termination_signal().listener_count(), 0, "a dropped stage must not stay registered");
  probe.invoke(1);

  switch.shutdown();
  assert_eq!(switch.termination_signal().listener_count(), 0);
}

#[test]
fn a_listener_calling_the_switch_from_its_callback_is_ignored() {
  let switch = KillSwitches::shared("switch");
  let finished = Arc::new(Mutex::new(None));
  let flow: Box<dyn FlowStage<Mat = SharedKillSwitch>> = Box::new(switch.flow::<i32>());
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let cx = CreateContext::new(&attrs, &env);
  let (logic, _) = flow.create_logic_and_materialized_value(0, 1, &cx).expect("kill switch logic");
  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_in_handler(0, Box::new(ReentrantSink { switch: switch.clone(), finished: finished.clone() }));
  sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  let mut interpreter = GraphInterpreter::new(
    vec![source(), logic, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  interpreter.init();
  interpreter.execute(LIMIT);

  switch.shutdown();
  assert_eq!(interpreter.async_inputs().len(), 1);
  assert_eq!(interpreter.run_async_inputs(usize::MAX, LIMIT), 1);
  assert_eq!(*finished.lock().unwrap(), Some(true));
  assert_eq!(switch.termination_signal().state(), TerminationState::Signaled(SignalKind::Shutdown));
  assert!(interpreter.is_completed());
}

/// A value whose drop invokes the callback it was queued through.
struct Reentrant {
  callback: Arc<Mutex<Option<AsyncCallback<Reentrant>>>>,
  drops: Arc<AtomicUsize>,
  armed: bool,
}

impl Drop for Reentrant {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    if self.armed {
      let callback = self.callback.lock().unwrap().clone();
      if let Some(callback) = callback {
        callback.invoke(Reentrant { callback: self.callback.clone(), drops: self.drops.clone(), armed: false });
      }
    }
  }
}

#[test]
fn events_dropped_when_the_stage_stops_may_reenter_the_callback() {
  let runs = Arc::new(AtomicUsize::new(0));
  let drops = Arc::new(AtomicUsize::new(0));
  let slot = Arc::new(Mutex::new(None));
  let mut logic = source();
  let counted = runs.clone();
  let callback = logic.async_callback(move |_cx, _value: Reentrant| {
    counted.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  *slot.lock().unwrap() = Some(callback.clone());
  logic.set_pre_start(|cx| {
    cx.complete_stage();
    Ok(())
  });
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(ReentrantSink { switch: KillSwitches::shared("unused"), finished: Arc::default() }));
  let mut interpreter = GraphInterpreter::new(vec![logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);

  callback.invoke(Reentrant { callback: slot.clone(), drops: drops.clone(), armed: true });
  assert_eq!(callback.queued_before_start(), 1);
  interpreter.init();
  interpreter.execute(LIMIT);

  assert_eq!(callback.phase(), AsyncCallbackPhase::Stopped);
  assert_eq!(drops.load(Ordering::SeqCst), 2, "the queued event and the refused one are both dropped");
  assert_eq!(interpreter.async_inputs().len(), 0);
  assert_eq!(interpreter.run_async_inputs(usize::MAX, LIMIT), 0);
  assert_eq!(runs.load(Ordering::SeqCst), 0);
  slot.lock().unwrap().take();
}
