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

//! The ownership of a stage's async callbacks (`getAsyncCallback`, `beforePreStart`,
//! `afterPostStop`, `GraphStage.scala:1433-1530`, `:1647-1667`).
//!
//! A stopped or dropped stage releases its callbacks and what their handlers captured, and
//! everything a callback holds is dropped outside its locks, so a value whose `Drop` invokes the
//! callback again cannot deadlock.

extern crate fraktor_actor;

use std::{
  env,
  error::Error,
  fmt,
  future::Future,
  panic::panic_any,
  pin::Pin,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Wake, Waker},
};

use fraktor_stream_domain::async_slots::AsyncCallbackPhase;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{StreamDetachedError, StreamError},
  flow_control::monitor::WatchTerminationFlow,
  interpreter::{Connection, GraphInterpreter},
  io::OutputStreamSinkStage,
  operators::{basic_sources_sinks::HeadSink, sink::ForeachSink, FlowStage, SinkStage},
  shape::OutletId,
  stage::{
    callback::AsyncCallback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
  },
  substream::source::{SubSourceOutlet, SubSourceOutletHandler},
};
use fraktor_stream_port::{BlockingByteSinkPort, PortIoError};

const EVENT_LIMIT: usize = 1_000;

type Slot<T> = Arc<Mutex<Option<AsyncCallback<T>>>>;

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InHandler for Silent {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// `source(callback) -> sink`; the source's handler is `handler`.
fn interpreter_with<T: Send + 'static>(
  handler: impl FnMut(&mut StageContext<'_>, T) -> Result<(), StreamError> + Send + 'static,
) -> (GraphInterpreter, AsyncCallback<T>) {
  let mut source = StageLogic::new(vec![], vec![0]);
  let callback = source.async_callback(handler);
  source.set_out_handler(0, Box::new(Silent));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(Silent));
  (GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]), callback)
}

fn stop_source(interpreter: &mut GraphInterpreter) {
  interpreter.invoke_stage_callback(0, |cx| {
    cx.complete_stage();
    Ok(())
  });
  interpreter.execute(EVENT_LIMIT);
}

fn assert_detached(callback: &AsyncCallback<u8>) {
  match callback.invoke_with_feedback(1).value() {
    | Some(Err(error)) => assert!(error.downcast_ref::<StreamDetachedError>().is_some(), "{error}"),
    | other => panic!("expected StreamDetachedException, got {other:?}"),
  }
}

#[test]
fn a_stopped_stage_releases_its_callbacks_and_what_their_handlers_captured() {
  let captured = Arc::new(());
  let weak = Arc::downgrade(&captured);
  let ran = Arc::new(AtomicUsize::new(0));
  let counted = ran.clone();
  let (mut interpreter, callback) = interpreter_with(move |_cx, _event: u8| {
    let _keep = &captured;
    counted.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  interpreter.init();
  callback.invoke(1);
  assert_eq!(interpreter.run_async_inputs(usize::MAX, EVENT_LIMIT), 1);

  callback.invoke(2);
  stop_source(&mut interpreter);
  assert!(weak.upgrade().is_none(), "the stopped stage drops its handler and what it captured");
  assert_eq!(callback.phase(), AsyncCallbackPhase::Stopped);
  assert_eq!(interpreter.async_inputs().len(), 0, "the inputs of the stopped stage are discarded");
  callback.invoke(3);
  assert_eq!(interpreter.async_inputs().len(), 0, "an invoke after the stop queues nothing");
  assert_eq!(interpreter.run_async_inputs(usize::MAX, EVENT_LIMIT), 0);
  assert_eq!(ran.load(Ordering::SeqCst), 1);
  assert_detached(&callback);
}

#[test]
fn a_dropped_interpreter_releases_the_callbacks_of_a_stage_that_never_started() {
  let captured = Arc::new(());
  let weak = Arc::downgrade(&captured);
  let (interpreter, callback) = interpreter_with(move |_cx, _event: u8| {
    let _keep = &captured;
    Ok(())
  });
  callback.invoke(1);
  assert_eq!(callback.queued_before_start(), 1);
  drop(interpreter);
  assert!(weak.upgrade().is_none(), "dropping the stage drops its handler");
  assert_eq!(callback.phase(), AsyncCallbackPhase::Stopped);
  assert_eq!(callback.queued_before_start(), 0);
  assert_detached(&callback);
}

#[test]
fn a_handle_captured_by_its_own_handler_does_not_keep_the_stage_alive() {
  let slot: Slot<u8> = Arc::default();
  let marker = Arc::new(());
  let weak = Arc::downgrade(&marker);
  let own = slot.clone();
  let (mut interpreter, callback) = interpreter_with(move |_cx, _event: u8| {
    let _keep = (&own, &marker);
    Ok(())
  });
  *slot.lock().expect("slot") = Some(callback);
  interpreter.init();
  drop(interpreter);
  assert!(weak.upgrade().is_none(), "no reference cycle through the handle");
}

/// Invokes its callback once from `Drop`, as a value whose destructor reaches back into the stream.
struct Reentrant {
  callback: Slot<Reentrant>,
  dropped: Arc<AtomicUsize>,
}

impl Drop for Reentrant {
  fn drop(&mut self) {
    if self.dropped.fetch_add(1, Ordering::SeqCst) == 0 {
      let callback = self.callback.lock().expect("callback").clone();
      if let Some(callback) = callback {
        let inert = Reentrant { callback: Arc::default(), dropped: self.dropped.clone() };
        callback.invoke(inert);
        let feedback =
          callback.invoke_with_feedback(Reentrant { callback: Arc::default(), dropped: self.dropped.clone() });
        assert!(matches!(feedback.value(), Some(Err(_))), "the stopped callback refuses the re-entrant event");
      }
    }
  }
}

fn reentrant_stage() -> (GraphInterpreter, Slot<Reentrant>, Arc<AtomicUsize>) {
  let (interpreter, callback) = interpreter_with(|_cx, _event: Reentrant| Ok(()));
  let slot = Arc::new(Mutex::new(Some(callback)));
  (interpreter, slot, Arc::new(AtomicUsize::new(0)))
}

#[test]
fn an_early_event_dropped_by_the_stop_may_invoke_the_callback_again() {
  let (interpreter, slot, dropped) = reentrant_stage();
  let callback = slot.lock().expect("slot").clone().expect("callback");
  callback.invoke(Reentrant { callback: slot, dropped: dropped.clone() });
  drop(interpreter);
  assert!(dropped.load(Ordering::SeqCst) >= 1, "the early event was dropped and re-entered the callback");
}

#[test]
fn a_queued_event_discarded_by_the_stop_may_invoke_the_callback_again() {
  let (mut interpreter, slot, dropped) = reentrant_stage();
  let callback = slot.lock().expect("slot").clone().expect("callback");
  interpreter.init();
  callback.invoke(Reentrant { callback: slot, dropped: dropped.clone() });
  assert_eq!(interpreter.async_inputs().len(), 1);
  stop_source(&mut interpreter);
  assert!(dropped.load(Ordering::SeqCst) >= 1, "the queued event was discarded and re-entered the callback");
  assert_eq!(interpreter.async_inputs().len(), 0);
}

/// Invokes its callback from `Drop` when the stage drops its handler.
struct HandlerGuard {
  callback: Slot<u8>,
  reentered: Arc<AtomicUsize>,
}

impl Drop for HandlerGuard {
  fn drop(&mut self) {
    let callback = self.callback.lock().expect("callback").clone();
    if let Some(callback) = callback {
      callback.invoke(9);
      assert!(matches!(callback.invoke_with_feedback(9).value(), Some(Err(_))));
      self.reentered.fetch_add(1, Ordering::SeqCst);
    }
  }
}

#[test]
fn a_handler_dropped_by_the_stop_may_invoke_the_callback_again() {
  let slot: Slot<u8> = Arc::default();
  let reentered = Arc::new(AtomicUsize::new(0));
  let guard = HandlerGuard { callback: slot.clone(), reentered: reentered.clone() };
  let (mut interpreter, callback) = interpreter_with(move |_cx, _event: u8| {
    let _keep = &guard;
    Ok(())
  });
  *slot.lock().expect("slot") = Some(callback);
  interpreter.init();
  stop_source(&mut interpreter);
  assert_eq!(reentered.load(Ordering::SeqCst), 1, "the handler's guard re-entered the stopped callback once");
  assert_eq!(interpreter.async_inputs().len(), 0);
}

#[test]
fn a_panicking_handler_fails_its_feedback_and_the_stage_and_keeps_its_handler() {
  // Review of #2533: a panic of the handler fails the feedback with the panic and fails the
  // stage, as an exception of the handler does in Pekko (`GraphInterpreter.scala:597-603`).
  let ran = Arc::new(AtomicUsize::new(0));
  let counted = ran.clone();
  let (mut interpreter, callback) = interpreter_with(move |_cx, event: u8| {
    counted.fetch_add(1, Ordering::SeqCst);
    assert!(event != 0, "handler panicked on zero");
    Ok(())
  });
  interpreter.init();
  let feedback = callback.invoke_with_feedback(0);
  assert_eq!(interpreter.run_async_inputs(usize::MAX, EVENT_LIMIT), 1);
  match feedback.value() {
    | Some(Err(error)) => assert!(error.to_string().contains("handler panicked on zero"), "{error}"),
    | other => panic!("expected the handler's panic, got {other:?}"),
  }
  assert_eq!(ran.load(Ordering::SeqCst), 1);
  assert_eq!(callback.phase(), AsyncCallbackPhase::Stopped, "the failed stage stopped its callback");
}

/// Panics when dropped, as a captured value with a failing destructor.
struct PanicOnDrop;

impl Drop for PanicOnDrop {
  fn drop(&mut self) {
    panic!("captured value panicked on drop");
  }
}

struct CountingWake(AtomicUsize);

impl Wake for CountingWake {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn a_waiter_is_woken_even_when_dropping_a_captured_value_panics() {
  // Review of #2533: the waiters of the failed feedbacks are woken also when a drop panics.
  let guard = PanicOnDrop;
  let (mut interpreter, callback) = interpreter_with(move |_cx, _event: u8| {
    let _keep = &guard;
    Ok(())
  });
  interpreter.init();
  let mut feedback = callback.invoke_with_feedback(1);
  let woken = Arc::new(CountingWake(AtomicUsize::new(0)));
  let waker = Waker::from(woken.clone());
  assert!(Pin::new(&mut feedback).poll(&mut Context::from_waker(&waker)).is_pending());
  // Like a failure of `postStop`, the panic ends nothing but the stage (`GraphInterpreter.scala:859-868`, #3885).
  interpreter.finish();
  assert!(interpreter.stage(0).post_stop_error_seen(), "the captured value's drop panicked");
  assert_eq!(woken.0.load(Ordering::SeqCst), 1, "the waiter was woken");
  assert!(matches!(feedback.value(), Some(Err(_))), "the feedback failed");
}

struct IgnorePull;

impl SubSourceOutletHandler<i32> for IgnorePull {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>, _outlet: &SubSourceOutlet<i32>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// `afterPostStop` closes the substream ports after the callbacks (`GraphStage.scala:1654-1667`).
#[test]
fn a_substream_closes_even_when_dropping_a_captured_value_panics() {
  let guard = PanicOnDrop;
  let (mut interpreter, _callback) = interpreter_with(move |_cx, _event: u8| {
    let _keep = &guard;
    Ok(())
  });
  interpreter.init();
  let mut outlet = None;
  interpreter.invoke_stage_callback(0, |cx| {
    outlet = Some(SubSourceOutlet::new(cx, "subOut", IgnorePull));
    Ok(())
  });
  let outlet = outlet.expect("the source ran");
  assert!(!outlet.is_closed());
  // `complete_stage` would close the substreams itself (`GraphStage.scala:962-979`).
  interpreter.finish();
  assert!(interpreter.stage(0).post_stop_error_seen(), "the captured value's drop panicked");
  assert!(outlet.is_closed(), "the substream outlived its stage");
  assert_eq!(interpreter.connection(0).out_owner(), None);
}

/// Counts itself and panics when it is dropped, also while another panic unwinds.
struct Bomb(Arc<AtomicUsize>);

impl Drop for Bomb {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic!("the event does not want to go");
  }
}

/// Work queued for a stage that stops never runs. Two panics at once would abort the process (#3885).
#[test]
fn every_queued_event_goes_when_the_stage_completes_and_every_destructor_panics() {
  let (mut interpreter, callback) = interpreter_with(|_cx, _event: Bomb| Ok(()));
  interpreter.init();
  let drops = Arc::new(AtomicUsize::new(0));
  for _ in 0..3 {
    callback.invoke(Bomb(drops.clone()));
  }
  assert_eq!(interpreter.async_inputs().len(), 3);
  stop_source(&mut interpreter);
  assert_eq!(drops.load(Ordering::SeqCst), 3);
  assert_eq!(interpreter.async_inputs().len(), 0);
  assert!(interpreter.stage(0).is_finalized());
  assert_eq!(interpreter.connection(0).out_owner(), None);
  assert!(interpreter.is_completed(), "the sink stopped behind the source");
}

/// `afterPostStop` fails every early event and releases every callback (`GraphStage.scala:1654-1667`, #3885).
#[test]
fn every_early_event_and_handler_goes_when_every_destructor_panics() {
  for finish in [true, false] {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Silent));
    let mut feedbacks = Vec::new();
    for _ in 0..2 {
      let captured = Bomb(drops.clone());
      let callback = source.async_callback(move |_cx, _event: Bomb| {
        let _keep = &captured;
        Ok(())
      });
      feedbacks.extend([0, 1].map(|_| callback.invoke_with_feedback(Bomb(drops.clone()))));
    }
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(0, Box::new(Silent));
    let connection = Connection::new(Some((0, 0)), Some((1, 0)));
    let mut interpreter = GraphInterpreter::new(vec![source, sink], vec![connection]);
    if finish {
      interpreter.finish();
    }
    // The interpreter of a graph that never ran is dropped without `finish`.
    drop(interpreter);
    assert_eq!(drops.load(Ordering::SeqCst), 6, "four events and two handlers");
    assert!(feedbacks.iter().all(|feedback| matches!(feedback.value(), Some(Err(_)))));
  }
}

/// An error of the user whose `Drop` panics.
#[derive(Debug)]
struct BrittleError;

impl fmt::Display for BrittleError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("the waker fails (expected)")
  }
}

impl Error for BrittleError {}

impl Drop for BrittleError {
  fn drop(&mut self) {
    panic!("the drop of the waker's error panics (expected)");
  }
}

/// Panics when it is woken, and also when it goes without that.
struct BrittleWake(Arc<AtomicUsize>);

impl Wake for BrittleWake {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic_any(StreamError::from_error(BrittleError));
  }
}

impl Drop for BrittleWake {
  fn drop(&mut self) {
    assert!(self.0.load(Ordering::SeqCst) == 1, "the waker goes without a wake (expected)");
  }
}

const IN_CHILD: &str = "FRAKTOR_ASYNC_CALLBACK_IN_CHILD";

/// Two panics that meet end the process, so `body`, which is the test `name`, runs in a child process.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}");
}

/// `afterPostStop` fails every waiting promise (`GraphStage.scala:1662-1665`).
#[test]
fn every_waiter_is_woken_when_the_error_of_a_waker_panics_in_its_drop() {
  in_a_child_process("every_waiter_is_woken_when_the_error_of_a_waker_panics_in_its_drop", || {
    let (mut interpreter, callback) = interpreter_with(|_cx, _event: u8| Ok(()));
    interpreter.init();
    let mut feedbacks = [1, 2].map(|event| callback.invoke_with_feedback(event));
    let wakes = [(); 2].map(|()| Arc::new(AtomicUsize::new(0)));
    for (feedback, wakes) in feedbacks.iter_mut().zip(&wakes) {
      let waker = Waker::from(Arc::new(BrittleWake(wakes.clone())));
      assert!(Pin::new(feedback).poll(&mut Context::from_waker(&waker)).is_pending());
    }
    interpreter.finish();
    assert_eq!(wakes.map(|wakes| wakes.load(Ordering::SeqCst)), [1, 1], "a waiter was not woken");
    assert!(feedbacks.iter().all(|feedback| matches!(feedback.value(), Some(Err(_)))));
  });
}

struct Writer;

impl BlockingByteSinkPort for Writer {
  fn write_all(&mut self, _: &[u8]) -> Result<(), PortIoError> {
    Ok(())
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

/// Lets two tasks with a brittle waker wait for clones of `handle`, and ends `source ~> stages`.
fn assert_every_clone_is_woken<H: Future + Clone + Unpin>(mut stages: Vec<StageLogic>, handle: &H) {
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(Silent));
  let connections = (0..stages.len()).map(|at| Connection::new(Some((at, 0)), Some((at + 1, 0)))).collect();
  stages.insert(0, source);
  let mut interpreter = GraphInterpreter::new(stages, connections);
  interpreter.init();
  interpreter.execute(EVENT_LIMIT);
  let wakes = [(); 2].map(|()| Arc::new(AtomicUsize::new(0)));
  for wakes in &wakes {
    let waker = Waker::from(Arc::new(BrittleWake(wakes.clone())));
    assert!(Pin::new(&mut handle.clone()).poll(&mut Context::from_waker(&waker)).is_pending());
  }
  interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
  interpreter.execute(EVENT_LIMIT);
  interpreter.finish();
  assert_eq!(wakes.map(|wakes| wakes.load(Ordering::SeqCst)), [1, 1], "a task was not woken");
}

/// The futures that a stream materializes wake a list of tasks of their own.
#[test]
fn every_task_of_a_materialized_future_is_woken_behind_a_brittle_waker() {
  in_a_child_process("every_task_of_a_materialized_future_is_woken_behind_a_brittle_waker", || {
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let cx = CreateContext::new(&attributes, &env);
    let (logic, value) = HeadSink::<u32>::new().create_logic_and_materialized_value(0, &cx).expect("head");
    assert_every_clone_is_woken(vec![logic], &value);
    let (logic, done) = ForeachSink::<u32>::new(|_| {}).create_logic_and_materialized_value(0, &cx).expect("foreach");
    assert_every_clone_is_woken(vec![logic], &done);
    let stream = OutputStreamSinkStage::new(|| Ok(Box::new(Writer)), false);
    let (logic, written) = stream.create_logic_and_materialized_value(0, &cx).expect("output stream");
    assert_every_clone_is_woken(vec![logic], &written);
    let (flow, ended) =
      WatchTerminationFlow::<u32>::new().create_logic_and_materialized_value(0, 1, &cx).expect("flow");
    let (sink, _) = HeadSink::<u32>::new().create_logic_and_materialized_value(1, &cx).expect("head");
    assert_every_clone_is_woken(vec![flow, sink], &ended);
  });
}
