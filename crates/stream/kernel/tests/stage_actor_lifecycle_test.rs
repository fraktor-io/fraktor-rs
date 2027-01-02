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

//! The stage actor's lifetime: stopping the stage releases the behaviour and the queued messages
//! (`afterPostStop`), and a queued message whose `Drop` tells the stage actor again does not
//! re-enter the queue's lock (#1898).

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod test_system;

  pub(super) use test_system::TestSystem;
}

use std::{
  future::Future,
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, Weak,
  },
  task::{Context, Wake, Waker},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props, Terminated},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  error::{StreamDetachedError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{callback::AsyncFeedback, InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::{StageActorReceive, StreamSupervisor},
};
use support::TestSystem;

const LIMIT: usize = 1_000;

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Ignore;

impl InHandler for Ignore {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// A queued message that holds a token and, when dropped, tells the stage actor again.
struct TellOnDrop {
  _token: Arc<()>,
  target: ActorRef,
  told: Arc<AtomicUsize>,
}

impl Drop for TellOnDrop {
  fn drop(&mut self) {
    self.told.fetch_add(1, Ordering::SeqCst);
    self.target.tell("re-entrant", self.target.no_sender());
  }
}

fn interpreter(supervisor: &StreamSupervisor, behaviour_token: Arc<()>) -> (GraphInterpreter, ActorRef) {
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Upstream));
  let mut stage = StageLogic::new(vec![0], vec![]);
  stage.set_label("stopping");
  stage.set_in_handler(0, Box::new(Ignore));
  stage.set_pre_start(move |cx| {
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    cx.get_stage_actor(StageActorReceive::new(move |_cx, _sender, _message| {
      let _held = &behaviour_token;
      Ok(())
    }))?;
    Ok(())
  });
  let mut interpreter = GraphInterpreter::new(vec![upstream, stage], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
    .with_supervisor(supervisor.clone());
  interpreter.init();
  interpreter.execute(LIMIT);
  let reference =
    interpreter.with_stage_context(1, |cx| cx.stage_actor().expect("stage actor").actor_ref()).expect("active stage");
  (interpreter, reference)
}

#[test]
fn stopping_the_stage_releases_the_behaviour_and_the_queued_messages() {
  let (_system, supervisor) = TestSystem::start("StageActorLifecycle-release");
  let behaviour_token = Arc::new(());
  let behaviour_weak: Weak<()> = Arc::downgrade(&behaviour_token);
  let (mut interpreter, stage_ref) = interpreter(&supervisor, behaviour_token);
  let message_token = Arc::new(());
  let message_weak: Weak<()> = Arc::downgrade(&message_token);
  let told = Arc::new(AtomicUsize::new(0));
  stage_ref
    .tell(TellOnDrop { _token: message_token, target: stage_ref.clone(), told: told.clone() }, stage_ref.no_sender());
  assert_eq!(interpreter.async_inputs().len(), 1, "the message waits for the drain");

  interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
  interpreter.execute(LIMIT);

  assert!(interpreter.stage(1).is_finalized(), "the stage completed");
  assert!(message_weak.upgrade().is_none(), "the queued message was dropped unhandled");
  assert!(behaviour_weak.upgrade().is_none(), "the behaviour was released at the stop");
  assert_eq!(told.load(Ordering::SeqCst), 1, "the queued message's Drop ran once");
  assert!(interpreter.async_inputs().is_empty(), "no drain is left for the stopped stage");
}

#[test]
fn dropping_the_interpreter_releases_the_stage_actor_without_a_stop() {
  let (system, supervisor) = TestSystem::start("StageActorLifecycle-drop");
  let behaviour_token = Arc::new(());
  let behaviour_weak: Weak<()> = Arc::downgrade(&behaviour_token);
  let (interpreter, stage_ref) = interpreter(&supervisor, behaviour_token);
  drop(interpreter);
  assert!(behaviour_weak.upgrade().is_none(), "dropping the interpreter releases the behaviour");
  assert!(
    system.is_actor_terminated(&stage_ref),
    "dropping the interpreter removes the stage actor's function reference"
  );
}

#[test]
fn eager_callbacks_and_lazy_drains_share_the_interpreter_fifo() {
  let (_system, supervisor) = TestSystem::start("StageActorLifecycle-fifo");
  let log = Arc::new(Mutex::new(Vec::new()));
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Upstream));
  let callback_log = log.clone();
  let callback = upstream.async_callback(move |_, value: i32| {
    callback_log.lock().expect("callback log").push(value);
    Ok(())
  });
  let eager_log = log.clone();
  let eager = upstream
    .eager_stage_actor(
      &supervisor,
      StageActorReceive::new(move |_, _, message| {
        eager_log.lock().expect("eager log").push(*message.downcast_ref::<i32>().expect("eager message"));
        Ok(())
      }),
    )
    .expect("eager actor");
  eager.tell(1_i32, eager.no_sender());

  let mut downstream = StageLogic::new(vec![0], vec![]);
  downstream.set_in_handler(0, Box::new(Ignore));
  let mut interpreter =
    GraphInterpreter::new(vec![upstream, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
      .with_supervisor(supervisor.with_drain_batch(1));
  assert!(log.lock().expect("log").is_empty());
  interpreter.init();
  let lazy_log = log.clone();
  let lazy = interpreter
    .with_stage_context(1, |cx| {
      cx.get_stage_actor(StageActorReceive::new(move |_, _, message| {
        lazy_log.lock().expect("lazy log").push(*message.downcast_ref::<i32>().expect("lazy message"));
        Ok(())
      }))
    })
    .expect("active stage")
    .expect("lazy actor");

  lazy.tell(2_i32, lazy.no_sender());
  callback.invoke(3);
  lazy.tell(5_i32, lazy.no_sender());
  eager.tell(4_i32, eager.no_sender());

  assert_eq!(interpreter.run_async_inputs(usize::MAX, LIMIT), 5);
  assert_eq!(*log.lock().expect("log"), [1, 2, 3, 4, 5]);
}

struct RecordPush {
  inlet: InletId,
  repull: bool,
  log: Arc<Mutex<Vec<i32>>>,
}

impl InHandler for RecordPush {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.log.lock().expect("received pushes").push(cx.grab(self.inlet)?);
    if self.repull {
      cx.pull(self.inlet).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

fn lazy_source(supervisor: StreamSupervisor, repull: bool) -> (GraphInterpreter, ActorRef, Arc<Mutex<Vec<i32>>>) {
  let mut source = StageLogic::new(vec![], vec![0, 1]);
  for outlet in [0, 1] {
    source.set_out_handler(outlet, Box::new(Upstream));
  }
  let mut sink = StageLogic::new(vec![0, 1], vec![]);
  let log = Arc::new(Mutex::new(Vec::new()));
  for index in [0, 1] {
    let inlet = InletId::new(index);
    sink.set_in_handler(index, Box::new(RecordPush { inlet, repull, log: log.clone() }));
  }
  sink.set_pre_start(|cx| {
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    cx.pull(InletId::new(1)).map_err(StreamError::from_protocol)
  });
  let mut interpreter = GraphInterpreter::new(
    vec![source, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((0, 1)), Some((1, 1)))],
  )
  .with_supervisor(supervisor.with_drain_batch(2))
  .with_chase_limit(0);
  interpreter.init();
  interpreter.execute(LIMIT);
  let reference = interpreter
    .with_stage_context(0, |cx| {
      cx.get_stage_actor(StageActorReceive::new(|cx, _, message| {
        let &(out, value) = message.downcast_ref::<(usize, i32)>().expect("stage message");
        cx.push(OutletId::new(out), value).map_err(StreamError::from_protocol)
      }))
    })
    .expect("active source")
    .expect("lazy actor");
  (interpreter, reference, log)
}

#[test]
fn a_lazy_drain_shares_one_event_budget_across_messages() {
  let (_system, supervisor) = TestSystem::start("StageActorLifecycle-event-budget");
  let (mut interpreter, reference, log) = lazy_source(supervisor, false);
  reference.tell((0_usize, 1_i32), reference.no_sender());
  reference.tell((1_usize, 2_i32), reference.no_sender());
  assert_eq!(interpreter.run_async_inputs(1, 1), 1);
  assert_eq!(*log.lock().expect("log"), [1]);
  assert_eq!(interpreter.run_async_inputs(1, 1), 1);
  assert_eq!(*log.lock().expect("log"), [1, 2]);
}

#[test]
fn a_lazy_drain_waits_for_the_previous_push_and_pull_before_the_next_tell() {
  let (_system, supervisor) = TestSystem::start("StageActorLifecycle-suspended");
  let (mut interpreter, reference, log) = lazy_source(supervisor, true);
  reference.tell((0_usize, 1_i32), reference.no_sender());
  reference.tell((0_usize, 2_i32), reference.no_sender());
  interpreter.run_async_inputs(1, 1);
  assert_eq!(*log.lock().expect("log"), [1]);
  assert!(interpreter.is_suspended());
  assert!(!interpreter.stage(0).is_finalized(), "the second tell ran before the pending pull");
  interpreter.execute(1);
  interpreter.run_async_inputs(1, 1);
  interpreter.execute(LIMIT);
  assert_eq!(*log.lock().expect("log"), [1, 2]);
}

struct Watchee;

impl Actor for Watchee {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn a_stage_actor_watching_a_stopped_target_gets_one_terminated() {
  let (mut system, supervisor) = TestSystem::start("StageActorLifecycle-watch-stopped");
  let target = system.actor_of(Props::new(|| Watchee));
  system.stop(&target);
  supervisor.system().run_until_idle();
  assert!(system.is_actor_terminated(&target));
  let (mut interpreter, _) = interpreter(&supervisor, Arc::new(()));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let received = seen.clone();
  interpreter.with_stage_context(1, |cx| {
    cx.get_stage_actor(StageActorReceive::new(move |_, _, message| {
      if let Some(notice) = message.downcast_ref::<Terminated>() {
        received.lock().expect("terminated notices").push(notice.target().clone());
      }
      Ok(())
    }))
    .expect("stage actor");
    let actor = cx.stage_actor().expect("stage actor");
    actor.watch(&target);
    actor.watch(&target);
  });
  interpreter.run_async_inputs(LIMIT, LIMIT);
  assert_eq!(*seen.lock().expect("terminated notices"), [target]);
}

struct PanicOnDrop;

impl Drop for PanicOnDrop {
  fn drop(&mut self) {
    panic!("test payload dropped");
  }
}

struct FeedbackWake {
  handler: Weak<()>,
  wakes_after_release: AtomicUsize,
}

impl Wake for FeedbackWake {
  fn wake(self: Arc<Self>) {
    if self.handler.upgrade().is_none() {
      self.wakes_after_release.fetch_add(1, Ordering::SeqCst);
    }
  }
}

#[test]
fn a_panicking_lazy_message_drop_cannot_leave_the_function_ref_registered() {
  let (system, supervisor) = TestSystem::start("StageActorLifecycle-drop-panic");
  let (mut interpreter, reference) = interpreter(&supervisor, Arc::new(()));
  reference.tell(PanicOnDrop, reference.no_sender());
  // `finalizeStage` catches and logs what `afterPostStop` throws (`GraphInterpreter.scala:859-868`, #3885).
  interpreter.finish();
  assert!(interpreter.stage(1).post_stop_error_seen(), "the payload was dropped with a panic");
  assert!(system.is_actor_terminated(&reference), "function ref survived its stage");
}

/// The messages and the behaviour go one by one, so that two panics never meet (#3885).
#[test]
fn every_lazy_message_and_the_behaviour_go_when_every_destructor_panics() {
  let (system, supervisor) = TestSystem::start("StageActorLifecycle-drop-panics");
  let (mut interpreter, _) = interpreter(&supervisor, Arc::new(()));
  let released = Arc::new(());
  let held = Arc::downgrade(&released);
  let reference = interpreter
    .with_stage_context(1, move |cx| {
      let capture = (PanicOnDrop, released);
      cx.get_stage_actor(StageActorReceive::new(move |_, _, _| {
        let _capture = &capture;
        Ok(())
      }))
      .expect("stage actor")
    })
    .expect("active stage");
  reference.tell(PanicOnDrop, reference.no_sender());
  reference.tell(PanicOnDrop, reference.no_sender());
  interpreter.finish();
  assert!(interpreter.stage(1).post_stop_error_seen(), "the payloads were dropped with a panic");
  assert!(held.upgrade().is_none(), "the behaviour survived its stage");
  assert!(system.is_actor_terminated(&reference), "function ref survived its stage");
}

#[test]
fn a_panicking_stage_actor_behaviour_drop_cannot_leave_feedback_pending() {
  let (_system, supervisor) = TestSystem::start("StageActorLifecycle-feedback-drop-panic");
  let (mut interpreter, _) = interpreter(&supervisor, Arc::new(()));
  let handler = Arc::new(());
  let wake = Arc::new(FeedbackWake { handler: Arc::downgrade(&handler), wakes_after_release: AtomicUsize::new(0) });
  let mut feedback = interpreter
    .with_stage_context(1, move |cx| {
      let capture = PanicOnDrop;
      cx.get_stage_actor(StageActorReceive::new(move |_, _, _| {
        let _capture = &capture;
        Ok(())
      }))
      .expect("stage actor");
      cx.async_callback(move |_, ()| {
        let _held = &handler;
        Ok(())
      })
      .invoke_with_feedback(())
    })
    .expect("active stage");
  let waker = Waker::from(wake.clone());
  assert!(Pin::new(&mut feedback).poll(&mut Context::from_waker(&waker)).is_pending());
  // `finalizeStage` catches and logs what `afterPostStop` throws (`GraphInterpreter.scala:859-868`, #3885).
  interpreter.finish();
  assert!(interpreter.stage(1).post_stop_error_seen(), "the payload was dropped with a panic");
  let error = feedback.value().expect("feedback was settled").expect_err("stage stopped");
  assert!(error.downcast_ref::<StreamDetachedError>().is_some());
  assert_eq!(wake.wakes_after_release.load(Ordering::SeqCst), 1);
}

/// Notes in its `Drop` how many of the feedbacks have an outcome.
struct NotesOutcomes {
  feedbacks: Arc<Mutex<Vec<AsyncFeedback>>>,
  settled: Arc<Mutex<Option<usize>>>,
}

impl Drop for NotesOutcomes {
  fn drop(&mut self) {
    let settled =
      self.feedbacks.lock().expect("feedbacks").iter().filter(|feedback| feedback.value().is_some()).count();
    *self.settled.lock().expect("settled") = Some(settled);
  }
}

/// `afterPostStop` stops the stage actor first, and then fails every waiting feedback with one exception that names
/// the stage (`GraphStage.scala:1654-1667,1677-1678`).
#[test]
fn the_stage_actor_stops_before_the_feedbacks_fail_with_one_error() {
  let (system, supervisor) = TestSystem::start("StageActorLifecycle-detached");
  let (mut interpreter, reference) = interpreter(&supervisor, Arc::new(()));
  let feedbacks = Arc::new(Mutex::new(Vec::new()));
  let settled = Arc::new(Mutex::new(None));
  let notes = NotesOutcomes { feedbacks: feedbacks.clone(), settled: settled.clone() };
  let waiting = interpreter
    .with_stage_context(1, move |cx| {
      cx.get_stage_actor(StageActorReceive::new(move |_, _, _| {
        let _notes = &notes;
        Ok(())
      }))
      .expect("stage actor");
      [0, 1].map(|_| cx.async_callback(|_, ()| Ok(())).invoke_with_feedback(()))
    })
    .expect("active stage");
  feedbacks.lock().expect("feedbacks").extend(waiting);
  interpreter.finish();

  assert!(system.is_actor_terminated(&reference));
  assert_eq!(*settled.lock().expect("settled"), Some(0), "a feedback failed before the stage actor stopped");
  let feedbacks = feedbacks.lock().expect("feedbacks");
  let [first, second] = [0, 1].map(|index| feedbacks[index].value().expect("settled").expect_err("stage stopped"));
  assert!(first.same_instance(&second), "each feedback failed with an error of its own");
  assert!(first.downcast_ref::<StreamDetachedError>().is_some());
  assert_eq!(first.to_string(), "Stage with GraphStageLogic stopping stopped before async invocation was processed");
}
