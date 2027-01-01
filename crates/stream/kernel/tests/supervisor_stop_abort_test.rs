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

//! The stop of the stream supervisor aborts the running stages that live on it (#1898).
//!
//! Pekko's interpreter actor is a child of the supervisor, so the supervisor's stop stops it, and
//! its `postStop` aborts every running graph with `AbruptTerminationException`
//! (`ActorGraphInterpreter.scala:1074-1079`). Here the host drives the interpreter, and the stage
//! that registered its reference on the supervisor learns of the stop through its async input.

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod actor_stream_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_stream_probe::ActorStreamProbe;
  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  array, mem,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Barrier, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSource, ActorRefSource, CompletionMatcher, CompletionStrategy, FailureMatcher},
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::{AbruptTerminationError, StreamError},
  fusing::GraphInterpreterShell,
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  operators::{recover::RecoverStage, FlowStage, OverflowStrategy},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
};
use support::{ActorStreamProbe, TestSystem, TestTime};

fn ok_completes() -> CompletionMatcher {
  CompletionMatcher::new(|message: &Message| (message == "ok").then_some(CompletionStrategy::Immediately))
}

fn boom_fails() -> FailureMatcher {
  FailureMatcher::new(|message: &Message| (message == "boom").then(|| StreamError::from_message("boom")))
}

fn source(supervisor: &StreamSupervisor, backpressure: bool) -> (ActorRef, ActorStreamProbe<(), i32>) {
  let mut reference = None;
  let probe = ActorStreamProbe::source(supervisor, |out| {
    let (logic, actor) = if backpressure {
      ActorRefBackpressureSource::<i32>::new(None, Message::new("ack"), ok_completes(), boom_fails()).create_logic(
        out,
        &Attributes::none(),
        supervisor,
      )
    } else {
      ActorRefSource::<i32>::new(ok_completes(), boom_fails(), 4, OverflowStrategy::Fail).try_create_logic(
        out,
        &Attributes::none(),
        supervisor,
      )
    }
    .expect("register the stage");
    reference = Some(actor);
    logic
  });
  (reference.expect("stage reference"), probe)
}

#[test]
fn stopping_the_supervisor_fails_a_waiting_downstream_once() {
  for backpressure in [false, true] {
    let (mut system, supervisor) = TestSystem::start("SupervisorStopAborts");
    let (_actor, mut s) = source(&supervisor, backpressure);
    s.request(1);
    system.stop(supervisor.actor_ref());
    system.run_until_idle();
    let error = s.expect_error();
    assert!(error.downcast_ref::<AbruptTerminationError>().is_some(), "backpressure {backpressure}: got {error:?}");
    s.expect_no_message(TestTime::dilated(Duration::from_millis(100)));
  }
}

#[test]
fn a_completed_stage_is_not_failed_by_a_later_supervisor_stop() {
  for backpressure in [false, true] {
    let (mut system, supervisor) = TestSystem::start("SupervisorStopAfterCompletion");
    let (actor, mut s) = source(&supervisor, backpressure);
    s.request(1);
    actor.tell("ok", actor.no_sender());
    s.expect_complete();
    system.stop(supervisor.actor_ref());
    system.run_until_idle();
    s.expect_no_message(TestTime::dilated(Duration::from_millis(100)));
  }
}

#[test]
fn a_failed_stage_is_not_failed_again_by_a_later_supervisor_stop() {
  for backpressure in [false, true] {
    let (mut system, supervisor) = TestSystem::start("SupervisorStopAfterFailure");
    let (actor, mut s) = source(&supervisor, backpressure);
    s.request(1);
    actor.tell("boom", actor.no_sender());
    let error = s.expect_error();
    assert!(error.downcast_ref::<AbruptTerminationError>().is_none(), "backpressure {backpressure}: got {error:?}");
    system.stop(supervisor.actor_ref());
    system.run_until_idle();
    s.expect_no_message(TestTime::dilated(Duration::from_millis(100)));
  }
}

#[test]
fn a_cancelled_stage_is_not_failed_by_a_later_supervisor_stop() {
  for backpressure in [false, true] {
    let (mut system, supervisor) = TestSystem::start("SupervisorStopAfterCancel");
    let (_actor, mut s) = source(&supervisor, backpressure);
    s.request(1);
    s.cancel();
    system.stop(supervisor.actor_ref());
    system.run_until_idle();
    s.expect_no_message(TestTime::dilated(Duration::from_millis(100)));
  }
}

struct PlainOut;

impl OutHandler for PlainOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct RecordingIn {
  boundary: Arc<ActorOutputBoundary<i32>>,
  saw_upstream_failure: Arc<AtomicBool>,
}

impl InHandler for RecordingIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value = cx.grab::<i32>(InletId::new(0))?;
    self.boundary.offer_upstream(value);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.boundary.complete_upstream();
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.saw_upstream_failure.store(true, Ordering::SeqCst);
    self.boundary.fail_upstream(error);
    Ok(())
  }
}

struct CaptureSubscriber {
  elements: Arc<Mutex<Vec<i32>>>,
  errors: Arc<Mutex<Vec<StreamError>>>,
  completes: Arc<AtomicUsize>,
}

impl Subscriber<i32> for CaptureSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(4)
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.elements.lock().unwrap_or_else(|p| p.into_inner()).push(element);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.errors.lock().unwrap_or_else(|p| p.into_inner()).push(error);
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.completes.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn internal_stages_only_receive_post_stop_and_recover_cannot_swallow_abort() {
  let (mut system, supervisor) = TestSystem::start("SupervisorStopRecoverBypass");
  let source_post_stop = Arc::new(AtomicUsize::new(0));
  let recover_post_stop = Arc::new(AtomicUsize::new(0));
  let recover_called = Arc::new(AtomicBool::new(false));
  let sink_saw_upstream_failure = Arc::new(AtomicBool::new(false));

  let (mut src, _actor) = ActorRefSource::<i32>::new(ok_completes(), boom_fails(), 4, OverflowStrategy::Fail)
    .try_create_logic(0, &Attributes::none(), &supervisor)
    .expect("register source");
  let sps = source_post_stop.clone();
  src.set_post_stop(move || {
    sps.fetch_add(1, Ordering::SeqCst);
  });

  let rc = recover_called.clone();
  let env = MaterializationEnv::empty();
  let mut recover = RecoverStage::new(move |_| {
    rc.store(true, Ordering::SeqCst);
    Some(42_i32)
  })
  .create_logic_and_materialized_value(0, 1, &CreateContext::new(&Attributes::none(), &env))
  .unwrap()
  .0;
  let rps = recover_post_stop.clone();
  recover.set_post_stop(move || {
    rps.fetch_add(1, Ordering::SeqCst);
  });

  let boundary = ActorOutputBoundary::<i32>::new();
  let elements = Arc::new(Mutex::new(Vec::new()));
  let errors = Arc::new(Mutex::new(Vec::new()));
  let completes = Arc::new(AtomicUsize::new(0));
  boundary
    .subscribe(Arc::new(CaptureSubscriber {
      elements: elements.clone(),
      errors: errors.clone(),
      completes: completes.clone(),
    }))
    .expect("subscribe");

  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_in_handler(
    0,
    Box::new(RecordingIn { boundary: boundary.clone(), saw_upstream_failure: sink_saw_upstream_failure.clone() }),
  );

  let mut interpreter = GraphInterpreter::new(
    vec![src, recover, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  )
  .with_supervisor(supervisor.clone());
  interpreter.attach_output_boundary(&boundary);
  interpreter.init();
  interpreter.with_stage_context(2, |cx| cx.pull(InletId::new(0)).expect("pull"));
  interpreter.execute(10_000);

  system.stop(supervisor.actor_ref());
  system.run_until_idle();
  assert_eq!(interpreter.run_async_inputs(usize::MAX, 10_000), 1);

  assert!(interpreter.is_finished());
  assert_eq!(source_post_stop.load(Ordering::SeqCst), 1);
  assert_eq!(recover_post_stop.load(Ordering::SeqCst), 1);
  assert!(!recover_called.load(Ordering::SeqCst), "RecoverStage must not see AbruptTerminationError");
  assert!(
    !sink_saw_upstream_failure.load(Ordering::SeqCst),
    "internal connection must not carry AbruptTerminationError"
  );
  assert!(elements.lock().unwrap_or_else(|p| p.into_inner()).is_empty());
  assert_eq!(completes.load(Ordering::SeqCst), 0);
  let errs = errors.lock().unwrap_or_else(|p| p.into_inner());
  assert_eq!(errs.len(), 1);
  assert!(errs[0].downcast_ref::<AbruptTerminationError>().is_some());
}

#[test]
fn graph_without_function_ref_or_stage_actor_aborts_on_supervisor_stop() {
  let (mut system, supervisor) = TestSystem::start("SupervisorStopPlainGraph");
  let post_stop = Arc::new(AtomicUsize::new(0));
  let mut src = StageLogic::new(vec![], vec![0]);
  src.set_out_handler(0, Box::new(PlainOut));
  let ps = post_stop.clone();
  src.set_post_stop(move || {
    ps.fetch_add(1, Ordering::SeqCst);
  });

  let boundary = ActorOutputBoundary::<i32>::new();
  let errors = Arc::new(Mutex::new(Vec::new()));
  boundary
    .subscribe(Arc::new(CaptureSubscriber {
      elements: Arc::new(Mutex::new(Vec::new())),
      errors: errors.clone(),
      completes: Arc::new(AtomicUsize::new(0)),
    }))
    .expect("subscribe");

  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(
    0,
    Box::new(RecordingIn { boundary: boundary.clone(), saw_upstream_failure: Arc::new(AtomicBool::new(false)) }),
  );

  let mut interpreter = GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
    .with_supervisor(supervisor.clone());
  interpreter.attach_output_boundary(&boundary);
  interpreter.init();
  interpreter.with_stage_context(1, |cx| cx.pull(InletId::new(0)).expect("pull"));
  interpreter.execute(10_000);

  system.stop(supervisor.actor_ref());
  system.run_until_idle();
  assert_eq!(interpreter.run_async_inputs(usize::MAX, 10_000), 1);

  assert!(interpreter.is_finished());
  assert_eq!(post_stop.load(Ordering::SeqCst), 1);
  let errs = errors.lock().unwrap_or_else(|p| p.into_inner());
  assert_eq!(errs.len(), 1);
  assert!(errs[0].downcast_ref::<AbruptTerminationError>().is_some());
}

#[test]
fn concurrent_supervisor_stop_races_cleanly_with_normal_completion() {
  for _ in 0..16 {
    let (mut system, supervisor) = TestSystem::start("SupervisorStopRace");
    let boundary = ActorOutputBoundary::<i32>::new();
    let errors = Arc::new(Mutex::new(Vec::new()));
    let completes = Arc::new(AtomicUsize::new(0));
    boundary
      .subscribe(Arc::new(CaptureSubscriber {
        elements: Arc::new(Mutex::new(Vec::new())),
        errors: errors.clone(),
        completes: completes.clone(),
      }))
      .expect("subscribe");

    let mut src = StageLogic::new(vec![], vec![0]);
    src.set_out_handler(0, Box::new(PlainOut));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(
      0,
      Box::new(RecordingIn { boundary: boundary.clone(), saw_upstream_failure: Arc::new(AtomicBool::new(false)) }),
    );

    let mut interpreter = GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
      .with_supervisor(supervisor.clone());
    interpreter.attach_output_boundary(&boundary);
    interpreter.init();
    interpreter.with_stage_context(1, |cx| cx.pull(InletId::new(0)).expect("pull"));
    interpreter.execute(10_000);

    let barrier = Arc::new(Barrier::new(2));
    let stop_barrier = barrier.clone();
    let sup_ref = supervisor.actor_ref().clone();
    let stopper = thread::spawn(move || {
      stop_barrier.wait();
      system.stop(&sup_ref);
      system.run_until_idle();
    });

    barrier.wait();
    interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    interpreter.execute(10_000);
    let _ = interpreter.run_async_inputs(usize::MAX, 10_000);
    stopper.join().expect("stopper thread");
    let _ = interpreter.run_async_inputs(usize::MAX, 10_000);

    let err_count = errors.lock().unwrap_or_else(|p| p.into_inner()).len();
    let complete_count = completes.load(Ordering::SeqCst);
    assert_eq!(
      err_count + complete_count,
      1,
      "exactly one terminal signal: errors={err_count}, completes={complete_count}"
    );
  }
}

#[test]
fn no_arc_cycle_or_hook_leak_after_completion_abort_and_drop() {
  // 1. Normal completion releases boundary and hook payloads without keeping them alive.
  {
    let (_system, supervisor) = TestSystem::start("SupervisorLeakComplete");
    let boundary = ActorOutputBoundary::<i32>::new();
    let weak_boundary = Arc::downgrade(&boundary);
    let payload = Arc::new(123_u32);
    let weak_payload = Arc::downgrade(&payload);

    let mut src = StageLogic::new(vec![], vec![0]);
    src.set_out_handler(0, Box::new(PlainOut));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(
      0,
      Box::new(RecordingIn { boundary: boundary.clone(), saw_upstream_failure: Arc::new(AtomicBool::new(false)) }),
    );
    sink.set_boundary_abort(move |_err| {
      let _keep = &payload;
      Ok(())
    });

    let mut interpreter = GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
      .with_supervisor(supervisor);
    interpreter.attach_output_boundary(&boundary);
    drop(boundary);
    interpreter.init();
    interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    interpreter.execute(10_000);

    assert!(interpreter.is_completed());
    assert!(weak_payload.upgrade().is_none(), "boundary abort payload must be dropped on normal completion");
    assert!(weak_boundary.upgrade().is_none(), "ActorOutputBoundary must not leak after normal completion");
  }

  // 2. Dropping an interpreter before supervisor stop releases its supervisor hook without leaking.
  {
    let (mut system, supervisor) = TestSystem::start("SupervisorLeakDrop");
    let boundary = ActorOutputBoundary::<i32>::new();
    let weak_boundary = Arc::downgrade(&boundary);
    {
      let mut src = StageLogic::new(vec![], vec![0]);
      src.set_out_handler(0, Box::new(PlainOut));
      let mut sink = StageLogic::new(vec![0], vec![]);
      sink.set_in_handler(
        0,
        Box::new(RecordingIn { boundary: boundary.clone(), saw_upstream_failure: Arc::new(AtomicBool::new(false)) }),
      );
      let mut interpreter = GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
        .with_supervisor(supervisor.clone());
      interpreter.attach_output_boundary(&boundary);
      drop(boundary);
      interpreter.init();
    }
    assert!(weak_boundary.upgrade().is_none(), "ActorOutputBoundary must drop with interpreter");
    system.stop(supervisor.actor_ref());
    system.run_until_idle();
  }
}

#[test]
fn reentrant_drop_and_panicking_boundary_hook_do_not_deadlock_or_skip_siblings() {
  struct ReentrantDrop(Option<StreamSupervisor>);
  impl Drop for ReentrantDrop {
    fn drop(&mut self) {
      if let Some(sup) = self.0.take() {
        let _ = sup.actor_ref().is_terminated();
      }
    }
  }

  let (mut system, supervisor) = TestSystem::start("SupervisorReentrantDrop");
  let guard = ReentrantDrop(Some(supervisor.clone()));
  let mut src = StageLogic::new(vec![], vec![0]);
  src.set_out_handler(0, Box::new(PlainOut));
  src.set_post_stop(move || {
    drop(guard);
  });

  let boundary = ActorOutputBoundary::<i32>::new();
  let errors = Arc::new(Mutex::new(Vec::new()));
  boundary
    .subscribe(Arc::new(CaptureSubscriber {
      elements: Arc::new(Mutex::new(Vec::new())),
      errors: errors.clone(),
      completes: Arc::new(AtomicUsize::new(0)),
    }))
    .expect("subscribe");

  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(
    0,
    Box::new(RecordingIn { boundary: boundary.clone(), saw_upstream_failure: Arc::new(AtomicBool::new(false)) }),
  );
  sink.set_boundary_abort(|_| {
    panic!("simulated panic in first boundary abort hook");
  });

  let mut interpreter = GraphInterpreter::new(vec![src, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
    .with_supervisor(supervisor.clone());
  interpreter.attach_output_boundary(&boundary);
  interpreter.init();
  interpreter.with_stage_context(1, |cx| cx.pull(InletId::new(0)).expect("pull"));
  interpreter.execute(10_000);

  system.stop(supervisor.actor_ref());
  system.run_until_idle();
  assert_eq!(interpreter.run_async_inputs(usize::MAX, 10_000), 1);

  assert!(interpreter.is_finished());
  let errs = errors.lock().unwrap_or_else(|p| p.into_inner());
  assert_eq!(errs.len(), 1, "sibling ActorOutputBoundary must still receive AbruptTerminationError");
  assert!(errs[0].downcast_ref::<AbruptTerminationError>().is_some());
}

struct Endless(Arc<AtomicUsize>);

impl OutHandler for Endless {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    cx.push(OutletId::new(0), 1_i32).map_err(StreamError::from_protocol)
  }
}

struct Hungry;

impl InHandler for Hungry {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _: i32 = cx.grab(InletId::new(0))?;
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }
}

/// `abortLimit` (`ActorGraphInterpreter.scala:725-728,904`): a stream that never waits ends too.
#[test]
fn an_abort_runs_the_waiting_events_up_to_a_limit() {
  let pushed = Arc::new(AtomicUsize::new(0));
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(Endless(pushed.clone())));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(Hungry));
  sink.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
  let mut interpreter =
    GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]).with_chase_limit(0);
  interpreter.init();
  interpreter.execute(10);
  assert_eq!(pushed.load(Ordering::SeqCst), 5);

  interpreter.try_abort(StreamError::from_message("the actor stopped"));

  assert_eq!(pushed.load(Ordering::SeqCst), 5 + 256, "512 events: a pull and a push for each element");
  assert!(interpreter.is_finished());
}

#[test]
fn returned_abort_error_does_not_skip_later_boundaries() {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let stages = (0..3)
    .map(|index| {
      let mut stage = StageLogic::new(vec![], vec![]);
      let calls = calls.clone();
      stage.set_boundary_abort(move |error| {
        calls.lock().unwrap().push((index, error.to_string()));
        if index == 0 {
          return Err(StreamError::from_message("rejected abort"));
        }
        Ok(())
      });
      stage
    })
    .collect();
  let interpreter = GraphInterpreter::new(stages, vec![]);
  let mut shell = GraphInterpreterShell::with_interpreter(0, "rejected abort", interpreter);
  shell.try_abort(StreamError::from_message("shutdown"));
  shell.try_abort(StreamError::from_message("repeat"));
  assert!(shell.is_completed());
  assert_eq!(shell.aborted_with().unwrap().to_string(), "shutdown");
  assert_eq!(*calls.lock().unwrap(), [(0, "shutdown".into()), (1, "shutdown".into()), (2, "shutdown".into())]);
}

struct RejectFailure {
  panic: bool,
  calls: Arc<AtomicUsize>,
}

impl Subscriber<i32> for RejectFailure {
  fn on_subscribe(&self, _subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _element: i32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
    self.calls.fetch_add(1, Ordering::SeqCst);
    assert!(!self.panic, "subscriber rejected termination");
    Err(StreamError::from_message("subscriber rejected termination"))
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    panic!("abrupt shutdown must not complete normally")
  }
}

/// A publisher gives up on its other subscribers when one of them refuses the failure, because `abort` tells them in
/// one loop (`SubscriberManagement.scala:226-230`). Every other stream is an actor of its own and hears the stop.
#[test]
fn shutdown_notifies_later_publishers_after_callback_failure() {
  for panic in [false, true] {
    let (mut system, supervisor) = TestSystem::start("SupervisorStopRefusedFailure");
    let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);
    system.run_until_idle();
    let publishers: [Arc<dyn Publisher<i32>>; 3] =
      array::from_fn(|_| Source::<i32, _>::never().run_with(&Sink::as_publisher(true), &mat).expect("the stream runs"));
    let calls = Arc::new(AtomicUsize::new(0));
    let errors: [Arc<Mutex<Vec<StreamError>>>; 3] = Default::default();
    for (publisher, errors) in publishers.iter().zip(&errors) {
      let subscriber =
        CaptureSubscriber { elements: Arc::default(), errors: errors.clone(), completes: Arc::default() };
      publisher.subscribe(Arc::new(subscriber)).unwrap();
    }
    // The newest subscriber is told first.
    publishers[1].subscribe(Arc::new(RejectFailure { panic, calls: calls.clone() })).unwrap();
    system.run_until_idle();
    mat.shutdown();
    mat.shutdown();
    system.run_until_idle();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(mat.retained_count(), 0);
    let told = errors.map(|errors| mem::take(&mut *errors.lock().unwrap()));
    assert_eq!(told.each_ref().map(Vec::len), [1, 0, 1]);
    assert!(told.iter().flatten().all(|error| error.downcast_ref::<AbruptTerminationError>().is_some()));
  }
}
