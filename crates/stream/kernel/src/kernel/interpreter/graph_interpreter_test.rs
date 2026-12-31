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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/actor_ref_backpressure_source_contract.qnt`
//! against `ActorRefBackpressureSource` on `GraphInterpreter` (#1898).
//!
//! The eager stage actor delivers each message through its own async input; `popMailbox` marks
//! the next one in flight and `handleCurrent` runs it. The pending slot is private to the stage;
//! the replay checks its decisions: the emitted elements, the acks the producer receives, how the
//! stage ends, and the stage actor's lifetime.

extern crate fraktor_actor;

use std::{
  boxed::Box,
  collections::BTreeMap,
  panic,
  prelude::v1::*,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread, vec,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::{ActorRef, WeakActorRef},
    actor_system::ActorSystem,
  },
  message::Message,
};
use serde::Deserialize;

use super::{Connection, GraphInterpreter};
use crate::kernel::{
  actor_interop::{ActorRefBackpressureSource, CompletionMatcher, CompletionStrategy, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{AsyncInput, InHandler, StageContext, StageLogic},
  stage_actor::{StageActorReceive, StreamSupervisor},
  tests::{EventRecorder, QueueBoundary},
};

const LIMIT: usize = 10_000;
const NO_MSG: i64 = -9;
const ISSUE_PUSH: i64 = 1;
const SEND_ACK: i64 = 2;
const REENTRANT_RUN: &str = "reentrantTellAfterAckIsAcceptedTest";

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct State {
  mailbox: Vec<i64>,
  current: i64,
  emitted: Vec<i64>,
  phase: i64,
  done_by: i64,
  acks: i64,
  ref_registered: bool,
  dead_letters: i64,
  dispatch_order: Vec<i64>,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  s: State,
}

#[derive(Clone, Debug, PartialEq)]
struct AckMsg;
#[derive(Clone, Debug)]
struct Drain;
#[derive(Clone, Debug)]
struct Immediately;
#[derive(Clone, Debug)]
struct Fail;

#[derive(Default)]
struct Observed {
  emitted: Vec<i64>,
  completed: bool,
  failure: Option<StreamError>,
  demand: u64,
  acks: i64,
  resend: Option<Resend>,
  dispatch_order: Vec<i64>,
}

struct Resend {
  target: WeakActorRef,
  producer: WeakActorRef,
  element: i64,
}

impl Resend {
  fn send(self) {
    let source = self.target.upgrade().expect("live source");
    let sender = self.producer.upgrade().expect("live producer");
    source.tell(self.element, sender);
  }
}

// A push replaces this marker before the interpreter calls downstream on_push.
struct PendingPush(Arc<Mutex<Observed>>);

impl Drop for PendingPush {
  fn drop(&mut self) {
    self.0.lock().expect("observed").dispatch_order.push(ISSUE_PUSH);
  }
}

struct OwnedSourceElement(i64);

struct Downstream(Arc<Mutex<Observed>>);

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx
      .grab_with(InletId::new(0), |value| {
        value
          .downcast_ref::<OwnedSourceElement>()
          .map(|element| element.0)
          .or_else(|| value.downcast_ref::<i64>().copied())
      })
      .flatten()
      .ok_or_else(|| StreamError::from_message("unexpected actor-ref source element"))?;
    let more = {
      let mut observed = self.0.lock().expect("observed");
      observed.emitted.push(element);
      observed.demand = observed.demand.saturating_sub(1);
      observed.demand > 0
    };
    if more {
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("observed").completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("observed").failure = Some(error);
    Ok(())
  }
}

struct Harness {
  system: ActorSystem,
  interpreter: GraphInterpreter,
  observed: Arc<Mutex<Observed>>,
  source_ref: ActorRef,
  producer: ActorRef,
  events: EventRecorder,
  reentrant_pending: bool,
  next_element: i64,
  shared_messages: Vec<Message>,
  cancelled: bool,
  in_flight: bool,
}

impl Harness {
  fn new() -> Self {
    let mut system = ActorSystem::new("ActorRefBackpressureSourceMbt", Arc::new(QueueBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let events = EventRecorder::subscribe(&mut system);
    let observed = Arc::new(Mutex::new(Observed::default()));
    let producer_log = observed.clone();
    let producer = system.function_ref("backpressureSourceProducer", move |_, message| {
      assert!(message.is::<AckMsg>(), "the producer only receives acks");
      let reply = {
        let mut log = producer_log.lock().expect("observed");
        log.acks += 1;
        log.dispatch_order.push(SEND_ACK);
        log.resend.take()
      };
      if let Some(reply) = reply {
        reply.send();
      }
    });
    events.count_dead_letters_from(&producer);
    let completion = CompletionMatcher::new(|message: &Message| {
      if message.is::<Drain>() {
        Some(CompletionStrategy::Draining)
      } else if message.is::<Immediately>() {
        Some(CompletionStrategy::Immediately)
      } else {
        None
      }
    });
    let failure = FailureMatcher::new(|message: &Message| {
      message.is::<Fail>().then(|| StreamError::from_message("failure message"))
    });
    let (source, source_ref) = ActorRefBackpressureSource::<i64>::new(None, Message::new(AckMsg), completion, failure)
      .create_logic(0, &Attributes::none(), &supervisor)
      .expect("stage actor");
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream.set_in_handler(0, Box::new(Downstream(observed.clone())));
    let connection = Connection::new(Some((0, 0)), Some((1, 0)));
    let mut interpreter = GraphInterpreter::new(vec![source, downstream], vec![connection]).with_supervisor(supervisor);
    interpreter.init();
    interpreter.execute(LIMIT);
    Self {
      system,
      interpreter,
      observed,
      source_ref,
      producer,
      events,
      reentrant_pending: false,
      next_element: 1,
      shared_messages: Vec::new(),
      cancelled: false,
      in_flight: false,
    }
  }

  fn observe_push_issuance(&mut self) {
    let connection = &mut self.interpreter.connections[0];
    assert!(!connection.has_any_payload(), "the preceding output was consumed");
    connection.set_slot(Some(Box::new(PendingPush(self.observed.clone()))));
  }

  fn tell(&mut self, message: Message) {
    self.source_ref.tell(message, self.producer.clone());
  }

  fn tell_element(&mut self) {
    let element = self.next_element;
    self.next_element += 1;
    self.tell(Message::new(element));
  }

  fn handle_current(&mut self) {
    self.in_flight = false;
    self.interpreter.run_async_inputs(1, LIMIT);
  }

  fn request_demand(&mut self) {
    self.observed.lock().expect("observed").demand += 1;
    self.interpreter.with_stage_context(1, |cx| {
      let inlet = InletId::new(0);
      if !cx.has_been_pulled(inlet) && !cx.is_closed_in(inlet) {
        cx.pull(inlet).expect("downstream pull");
      }
    });
    self.interpreter.execute(LIMIT);
  }

  fn cancel(&mut self) {
    self.cancelled = true;
    self.in_flight = false;
    self.interpreter.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
    self.interpreter.execute(LIMIT);
  }

  fn arm_resend(&mut self) {
    self.reentrant_pending = true;
    self.observed.lock().expect("observed").resend = Some(Resend {
      target: self.source_ref.downgrade(),
      producer: self.producer.downgrade(),
      element: self.next_element,
    });
  }

  fn handle_resend(&mut self) {
    assert!(self.observed.lock().expect("observed").resend.is_none(), "the producer sent from the real ACK");
    self.reentrant_pending = false;
    self.next_element += 1;
    self.handle_current();
  }

  fn phase_and_cause(&self) -> (i64, Option<i64>) {
    let observed = self.observed.lock().expect("observed");
    if observed.completed {
      (1, None)
    } else if let Some(error) = &observed.failure {
      let cause = if error.to_string().contains("Received new element before ack was signaled back") { 5 } else { 4 };
      (2, Some(cause))
    } else if self.cancelled {
      (3, Some(3))
    } else {
      (0, Some(0))
    }
  }

  fn check(&mut self, at: &str, s: &State) {
    self.events.settle(&self.system, usize::try_from(s.dead_letters).unwrap_or(0), 0);
    let (emitted, acks, dispatch_order) = {
      let observed = self.observed.lock().expect("observed");
      (observed.emitted.clone(), observed.acks, observed.dispatch_order.clone())
    };
    assert!(emitted == s.emitted, "{at} emitted: got {emitted:?}, expected {:?}", s.emitted);
    let (phase, cause) = self.phase_and_cause();
    assert_eq!(phase, s.phase, "{at} phase");
    if let Some(cause) = cause {
      assert_eq!(cause, s.done_by, "{at} doneBy");
    } else {
      assert!(s.done_by == 1 || s.done_by == 2, "{at} completion is BY_DRAIN or BY_IMMEDIATE");
    }
    assert!(acks == s.acks, "{at} acks: got {acks}, expected {}", s.acks);
    assert!(
      dispatch_order == s.dispatch_order,
      "{at} dispatchOrder: got {dispatch_order:?}, expected {:?}",
      s.dispatch_order
    );
    let queued = i64::try_from(self.interpreter.async_inputs().len()).expect("small");
    let model_queued = i64::try_from(s.mailbox.len()).expect("small") + i64::from(s.current != NO_MSG);
    // The producer sends immediately from its ACK callback. Quint handles
    // that already queued element in the following reentrantTell step.
    assert_eq!(queued, model_queued + i64::from(self.reentrant_pending), "{at} mailbox+current");
    assert_eq!(self.in_flight, s.current != NO_MSG, "{at} current");
    assert_eq!(!self.system.is_actor_terminated(&self.source_ref), s.ref_registered, "{at} refRegistered");
    assert_eq!(i64::try_from(self.events.dead_letters()).expect("small"), s.dead_letters, "{at} deadLetters");
  }
}

fn replay_steps(run: &str, rows: &[Row]) {
  let mut h = Harness::new();
  let mut previous_dispatch_count = 0;
  for (index, row) in rows.iter().enumerate() {
    let dispatch_count = row.s.dispatch_order.len();
    if dispatch_count > previous_dispatch_count {
      h.observe_push_issuance();
    }
    previous_dispatch_count = dispatch_count;
    let action = row.action.as_str();
    if rows.get(index + 1).is_some_and(|next| next.action == "reentrantTell") {
      h.arm_resend();
    }
    match action {
      | "init" => {},
      | "tellElement" => h.tell_element(),
      | "tellOwnedOutOfType" => {
        let id = h.next_element;
        h.next_element += 1;
        h.tell(Message::new(OwnedSourceElement(id)));
      },
      | "tellSharedOutOfType" => {
        let message = Message::new(OwnedSourceElement(h.next_element));
        h.next_element += 1;
        h.tell(message.clone());
        h.shared_messages.push(message);
      },
      | "tellControl(MSG_DRAIN)" => h.tell(Message::new(Drain)),
      | "tellControl(MSG_IMMEDIATE)" => h.tell(Message::new(Immediately)),
      | "tellControl(MSG_FAIL)" => h.tell(Message::new(Fail)),
      | "popMailbox" => h.in_flight = true,
      | "handleCurrent" | "handleOwnedOutOfType" | "handleSharedOutOfType" => h.handle_current(),
      | "requestDemand" => h.request_demand(),
      | "reentrantTell" => h.handle_resend(),
      | "cancelDownstream" => h.cancel(),
      | other => panic!("{run} step {index}: unexpected Quint action: {other}"),
    }
    h.check(&format!("{run} step {index} ({action})"), &row.s);
  }
}

/// Replays `rows` and returns the first diverging step and field, as the failed check names it.
fn replay_run(run: &str, rows: &[Row]) -> Result<(), String> {
  panic::catch_unwind(panic::AssertUnwindSafe(|| replay_steps(run, rows))).map_err(|payload| {
    let text = payload
      .downcast_ref::<String>()
      .cloned()
      .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_string()))
      .unwrap_or_default();
    let detail = text.split_once("failed: ").map_or(text.as_str(), |(_, detail)| detail);
    detail.lines().next().unwrap_or_default().to_string()
  })
}

fn load(json: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(json).expect("decode actor_ref_backpressure_source traces")
}

#[test]
fn actor_ref_backpressure_source_runs_replay_on_interpreter() {
  let traces = load(include_str!("../../../tests/actor_ref_backpressure_source_traces.json"));
  assert_eq!(traces.len(), 10);
  for (run, rows) in &traces {
    if let Err(mismatch) = replay_run(run, rows) {
      panic!("{mismatch}");
    }
  }
}

#[test]
fn actor_ref_backpressure_source_rejects_push_without_ack_mutant() {
  // Negative control: the mutant pushes the pending element without acking its producer
  // (`bugAckWithoutPush` mirrored); the stage acks every pushed element, so the replay must
  // reject it.
  let mutant = load(include_str!("../../../tests/actor_ref_backpressure_source_push_without_ack_traces.json"));
  let run = "emitAndAckEachElementTest";
  assert_eq!(mutant.len(), 1);
  let rows = &mutant[run];
  assert_eq!(
    replay_run(run, rows).err().as_deref(),
    Some("emitAndAckEachElementTest step 5 (handleCurrent) acks: got 1, expected 0"),
  );
}

#[test]
fn actor_ref_backpressure_source_rejects_ack_before_push() {
  let mutant = load(include_str!("../../../tests/actor_ref_backpressure_source_ack_before_push_traces.json"));
  assert_eq!(mutant.len(), 1);
  let rows = &mutant[REENTRANT_RUN];
  assert_eq!(rows[4].s.dispatch_order, [ISSUE_PUSH, SEND_ACK]);
  assert_eq!(rows[6].s.dispatch_order, [ISSUE_PUSH, SEND_ACK, SEND_ACK, ISSUE_PUSH]);
  assert_eq!(
    replay_run(REENTRANT_RUN, rows).err().as_deref(),
    Some("reentrantTellAfterAckIsAcceptedTest step 6 (requestDemand) dispatchOrder: got [1, 2, 1, 2], expected [1, 2, 2, 1]"),
  );
}

#[test]
fn actor_ref_backpressure_source_rejects_drop_owned_out_of_type_mutant() {
  let mutant = load(include_str!("../../../tests/actor_ref_backpressure_source_drop_owned_out_of_type_traces.json"));
  let run = "ownedOutOfTypeElementFollowsDemandTest";
  assert_eq!(mutant[run][4].s.emitted, Vec::<i64>::new());
  assert_eq!(mutant[run][4].s.acks, 0);
  assert_eq!(
    replay_run(run, &mutant[run]).err().as_deref(),
    Some("ownedOutOfTypeElementFollowsDemandTest step 4 (requestDemand) emitted: got [1], expected []"),
  );
}

#[test]
fn actor_ref_backpressure_source_rejects_drop_shared_out_of_type_mutant() {
  let mutant = load(include_str!("../../../tests/actor_ref_backpressure_source_drop_shared_out_of_type_traces.json"));
  let run = "sharedOutOfTypeElementFollowsDemandTest";
  assert_eq!(mutant[run][4].s.emitted, Vec::<i64>::new());
  assert_eq!(mutant[run][4].s.acks, 0);
  assert_eq!(
    replay_run(run, &mutant[run]).err().as_deref(),
    Some("sharedOutOfTypeElementFollowsDemandTest step 4 (requestDemand) emitted: got [1], expected []"),
  );
}

/// A signal of another island reaches the boundary stage without `runAsyncInput` (`ActorGraphInterpreter.scala:73-79`),
/// which alone names the stage (`GraphInterpreter.scala:590,623`).
#[test]
fn an_async_input_names_its_stage_and_a_boundary_signal_does_not() {
  const UPSTREAM: usize = 0;
  const DOWNSTREAM: usize = 1;
  let stages = vec![StageLogic::new(vec![], vec![0]), StageLogic::new(vec![0], vec![])];
  let mut interpreter =
    GraphInterpreter::new(stages, vec![Connection::new(Some((UPSTREAM, 0)), Some((DOWNSTREAM, 0)))]);
  interpreter.init();
  assert_eq!(interpreter.active_stage(), None);

  interpreter.run_async_input(AsyncInput::callback(UPSTREAM, Box::new(|_| Ok(()))), 0);
  assert_eq!(interpreter.active_stage(), Some(UPSTREAM));
  interpreter.run_async_input(AsyncInput::boundary(DOWNSTREAM, Box::new(|_| Ok(()))), 0);
  assert_eq!(interpreter.active_stage(), Some(UPSTREAM));
  interpreter.run_async_input(AsyncInput::StageActorDrain { stage: DOWNSTREAM }, 0);
  assert_eq!(interpreter.active_stage(), Some(DOWNSTREAM));

  let failed = AsyncInput::boundary(DOWNSTREAM, Box::new(|_| Err(StreamError::from_message("failed"))));
  interpreter.run_async_input(failed, 0);
  assert_eq!(interpreter.active_stage(), None);
}

/// `runAsyncInput` names the stage before it calls the drain (`GraphInterpreter.scala:623-625`). With no event left to
/// run, `execute` changes nothing (`:491-502`), and the drain returns without a message (`GraphStage.scala:425-436`).
#[test]
fn a_drain_that_puts_its_message_off_names_its_stage() {
  const UPSTREAM: usize = 0;
  const DOWNSTREAM: usize = 1;
  let system = ActorSystem::new("DeferredDrain", Arc::new(QueueBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  let stages = vec![StageLogic::new(vec![], vec![0]), StageLogic::new(vec![0], vec![])];
  let mut interpreter =
    GraphInterpreter::new(stages, vec![Connection::new(Some((UPSTREAM, 0)), Some((DOWNSTREAM, 0)))])
      .with_supervisor(supervisor);
  interpreter.init();
  let received = Arc::new(AtomicUsize::new(0));
  let count = received.clone();
  let receive = StageActorReceive::new(move |_, _, _| {
    count.fetch_add(1, Ordering::SeqCst);
    Ok(())
  });
  let actor = interpreter.with_stage_context(DOWNSTREAM, |cx| cx.get_stage_actor(receive));
  let actor = actor.expect("live stage").expect("stage actor");
  interpreter.run_async_input(AsyncInput::callback(UPSTREAM, Box::new(|_| Ok(()))), 0);
  interpreter.with_stage_context(DOWNSTREAM, |cx| cx.pull(InletId::new(0))).expect("live stage").expect("pull");
  actor.tell((), actor.no_sender());
  assert_eq!((interpreter.active_stage(), interpreter.is_suspended()), (Some(UPSTREAM), true));

  assert_eq!(interpreter.run_async_inputs(1, 0), 1);
  assert_eq!((received.load(Ordering::SeqCst), interpreter.is_suspended()), (0, true), "the message waits");
  assert_eq!(interpreter.active_stage(), Some(DOWNSTREAM));

  assert_eq!(interpreter.execute(1), 1);
  assert_eq!((received.load(Ordering::SeqCst), interpreter.active_stage()), (0, Some(UPSTREAM)));
  assert_eq!(interpreter.run_async_inputs(1, 0), 1);
  assert_eq!((received.load(Ordering::SeqCst), interpreter.active_stage()), (1, Some(DOWNSTREAM)));
}

/// A handler of a user whose destructor panics.
struct PanicsWhenDropped;

impl InHandler for PanicsWhenDropped {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl Drop for PanicsWhenDropped {
  fn drop(&mut self) {
    assert!(thread::panicking(), "the handler panicked in its destructor");
  }
}

/// Stage 0 in front of stage 1, whose handler panics when it is dropped. The last callback named stage 1.
fn interpreter_with_a_handler_that_panics_when_dropped() -> GraphInterpreter {
  let mut downstream = StageLogic::new(vec![0], vec![]);
  downstream.set_in_handler(0, Box::new(PanicsWhenDropped));
  let stages = vec![StageLogic::new(vec![], vec![0]), downstream];
  let mut interpreter = GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interpreter.init();
  interpreter.run_async_input(AsyncInput::callback(1, Box::new(|_| Ok(()))), 0);
  assert_eq!(interpreter.active_stage(), Some(1));
  interpreter
}

/// Runs `call`, which releases stage 1. The panic of the destructor stays inside, as an exception of `postStop` does
/// (`finalizeStage`, `GraphInterpreter.scala:859-868`).
fn release_stage_1_in(interpreter: &mut GraphInterpreter, call: impl FnOnce(&mut GraphInterpreter)) {
  assert!(!interpreter.stage(1).post_stop_error_seen());
  let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| call(interpreter)));
  assert!(outcome.is_ok(), "no panic of the destructor reaches the caller");
  assert!(interpreter.stage(1).post_stop_error_seen(), "the destructor panicked");
  assert!(interpreter.stage(1).is_finalized());
  assert_eq!(interpreter.active_stage(), None);
}

#[test]
fn a_callback_that_ends_its_stage_leaves_no_name_when_a_handler_panics_in_its_destructor() {
  let mut interpreter = interpreter_with_a_handler_that_panics_when_dropped();
  let ends = AsyncInput::callback(
    1,
    Box::new(|cx| {
      cx.complete_stage();
      Ok(())
    }),
  );
  release_stage_1_in(&mut interpreter, |interpreter| {
    interpreter.run_async_input(ends, 0);
  });

  interpreter.execute(LIMIT);
  assert_ne!(interpreter.active_stage(), Some(1), "a later event does not name the finalized stage");
}

#[test]
fn an_event_that_ends_its_stage_leaves_no_name_when_a_handler_panics_in_its_destructor() {
  let mut interpreter = interpreter_with_a_handler_that_panics_when_dropped();
  interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0))).expect("live stage");
  assert!(interpreter.is_suspended());
  assert_eq!(interpreter.active_stage(), Some(1));

  release_stage_1_in(&mut interpreter, |interpreter| {
    interpreter.execute(1);
  });
}

#[test]
fn finish_leaves_no_name_when_a_handler_panics_in_its_destructor() {
  let mut interpreter = interpreter_with_a_handler_that_panics_when_dropped();
  release_stage_1_in(&mut interpreter, GraphInterpreter::finish);
  assert!(interpreter.is_finished());

  interpreter.finish();
  assert_eq!(interpreter.active_stage(), None);
}
