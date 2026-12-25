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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/actor_ref_source_contract.qnt` against
//! `ActorRefSource` on `GraphInterpreter` (#1898).
//!
//! `popMailbox` takes the next async callback event into the model's `current`; the
//! implementation still holds it in the interpreter's async input queue until `handleCurrent` runs
//! it, so the replay compares `mailbox + current` with that queue. The buffer, the completing flag
//! and the drop counters are private to the stage; the replay checks what they decide: the
//! elements emitted downstream, how the stage ends, and the function reference's lifetime.

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod event_recorder;
  mod owned_source_element;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use event_recorder::EventRecorder;
  pub(super) use owned_source_element::OwnedSourceElement;
  pub(super) use test_system::TestSystem;
  use test_time::TestTime;
}

use std::{
  collections::BTreeMap,
  panic,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, PoisonPill},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, CompletionStrategy, FailureMatcher},
  attributes::Attributes,
  error::{BufferOverflowError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  operators::OverflowStrategy,
  shape::InletId,
  stage::{InHandler, StageContext, StageLogic},
};
use serde::Deserialize;
use support::{ActorProbe, EventRecorder, OwnedSourceElement, TestSystem};

const LIMIT: usize = 10_000;
const NO_MSG: i64 = -9;

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct State {
  mailbox: Vec<i64>,
  current: i64,
  emitted: Vec<i64>,
  phase: i64,
  done_by: i64,
  ref_registered: bool,
  dead_letters: i64,
  warnings: i64,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  s: State,
}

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
}

struct Downstream(Arc<Mutex<Observed>>);

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = OwnedSourceElement::grab(cx, InletId::new(0))?;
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
  sender: ActorProbe,
  events: EventRecorder,
  next_element: i64,
  shared_messages: Vec<Message>,
  cancelled: bool,
  in_flight: bool,
}

fn overflow_of(code: &str) -> OverflowStrategy {
  match code {
    | "OV_DROP_HEAD" => OverflowStrategy::DropHead,
    | "OV_DROP_TAIL" => OverflowStrategy::DropTail,
    | "OV_DROP_BUFFER" => OverflowStrategy::DropBuffer,
    | "OV_FAIL" => OverflowStrategy::Fail,
    | other => panic!("unknown overflow strategy {other}"),
  }
}

impl Harness {
  // ActorRefSourceSpec-style matchers: Drain and Immediately complete, Fail fails.
  fn new(max_buffer: u32, overflow: OverflowStrategy) -> Self {
    let (mut system, supervisor) = TestSystem::start("ActorRefSourceMbt");
    let events = EventRecorder::subscribe(&mut system);
    let sender = ActorProbe::new(&mut system);
    events.count_dead_letters_from(&sender.reference());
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
    let (source, source_ref) = ActorRefSource::<i64>::new(completion, failure, max_buffer, overflow)
      .try_create_logic(0, &Attributes::none(), &supervisor)
      .expect("register source");
    let observed = Arc::new(Mutex::new(Observed::default()));
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream.set_in_handler(0, Box::new(Downstream(observed.clone())));
    let mut interpreter =
      GraphInterpreter::new(vec![source, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
        .with_supervisor(supervisor);
    interpreter.init();
    interpreter.execute(LIMIT);
    Self {
      system,
      interpreter,
      observed,
      source_ref,
      sender,
      events,
      next_element: 1,
      shared_messages: Vec::new(),
      cancelled: false,
      in_flight: false,
    }
  }

  fn tell(&mut self, message: Message) {
    self.source_ref.tell(message, self.sender.reference());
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

  fn handle_current(&mut self) {
    self.in_flight = false;
    self.interpreter.run_async_inputs(1, LIMIT);
  }

  fn cancel(&mut self) {
    self.cancelled = true;
    self.in_flight = false;
    self.interpreter.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
    self.interpreter.execute(LIMIT);
  }

  // RUNNING / COMPLETED / FAILED / CANCELLED and the BY_* cause the downstream observes.
  fn phase_and_cause(&self) -> (i64, Option<i64>) {
    let observed = self.observed.lock().expect("observed");
    if observed.completed {
      (1, None)
    } else if let Some(error) = &observed.failure {
      let cause = if error.downcast_ref::<BufferOverflowError>().is_some() { 5 } else { 4 };
      (2, Some(cause))
    } else if self.cancelled {
      (3, Some(3))
    } else {
      (0, Some(0))
    }
  }

  fn check(&mut self, at: &str, s: &State) {
    self.events.settle(
      &self.system,
      usize::try_from(s.dead_letters).unwrap_or(0),
      usize::try_from(s.warnings).unwrap_or(0),
    );
    let observed_emitted = self.observed.lock().expect("observed").emitted.clone();
    assert!(observed_emitted == s.emitted, "{at} emitted: got {observed_emitted:?}, expected {:?}", s.emitted);
    let (phase, cause) = self.phase_and_cause();
    assert_eq!(phase, s.phase, "{at} phase");
    if let Some(cause) = cause {
      assert_eq!(cause, s.done_by, "{at} doneBy");
    } else {
      assert!(s.done_by == 1 || s.done_by == 2, "{at} completion is BY_DRAIN or BY_IMMEDIATE");
    }
    let queued = i64::try_from(self.interpreter.async_inputs().len()).expect("small");
    let model_queued = i64::try_from(s.mailbox.len()).expect("small") + i64::from(s.current != NO_MSG);
    assert_eq!(queued, model_queued, "{at} mailbox+current");
    assert_eq!(self.in_flight, s.current != NO_MSG, "{at} current");
    let registered = !self.system.is_actor_terminated(&self.source_ref);
    assert_eq!(registered, s.ref_registered, "{at} refRegistered");
    assert_eq!(i64::try_from(self.events.dead_letters()).expect("small"), s.dead_letters, "{at} deadLetters");
    assert_eq!(i64::try_from(self.events.warnings()).expect("small"), s.warnings, "{at} warnings");
  }
}

fn init_args(action: &str) -> (u32, OverflowStrategy) {
  let inner = action.trim_start_matches("initWith(").trim_end_matches(')');
  let (max, overflow) = inner.split_once(',').expect("initWith(mb, ov)");
  (max.trim().parse().expect("maxBuffer"), overflow_of(overflow.trim()))
}

fn replay_steps(run: &str, rows: &[Row]) {
  let mut harness: Option<Harness> = None;
  for (index, row) in rows.iter().enumerate() {
    let action = row.action.as_str();
    if action.starts_with("initWith(") {
      let (max, overflow) = init_args(action);
      harness = Some(Harness::new(max, overflow));
    } else {
      let h = harness.as_mut().expect("initWith comes first");
      match action {
        | reject if reject.starts_with("rejectBackpressureStrategy(") => {
          let max = reject
            .trim_start_matches("rejectBackpressureStrategy(")
            .trim_end_matches(')')
            .parse()
            .expect("buffer size");
          let rejected = panic::catch_unwind(|| {
            ActorRefSource::<i64>::new(
              CompletionMatcher::new(|_| None),
              FailureMatcher::new(|_| None),
              max,
              OverflowStrategy::Backpressure,
            )
          });
          assert!(rejected.is_err(), "{run} step {index}: Backpressure was accepted for buffer size {max}");
        },
        | "tellElement" => {
          let element = h.next_element;
          h.next_element += 1;
          h.tell(Message::new(element));
        },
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
        | "tellPoisonPill" => h.tell(Message::new(PoisonPill)),
        | "popMailbox" => h.in_flight = true,
        | "handleCurrent" | "handleOwnedOutOfType" | "handleSharedOutOfType" => h.handle_current(),
        // A pull that re-enters while a push is in flight is an ordinary pull here: `push`
        // only queues the element, so the dequeue has finished before any pull is handled.
        | "requestDemand" | "reentrantPull" => h.request_demand(),
        | "cancelDownstream" => h.cancel(),
        | other => panic!("{run} step {index}: unexpected Quint action: {other}"),
      }
    }
    let h = harness.as_mut().expect("initialized");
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
  serde_json::from_str(json).expect("decode actor_ref_source traces")
}

/// The step and field where each mutant run leaves the implementation.
const EXPECTED_REJECTIONS: &[(&str, &str)] = &[(
  "sequentialPullsPushEachElementOnceTest",
  "sequentialPullsPushEachElementOnceTest step 8 (requestDemand) emitted: got [1, 2], expected [1, 1]",
)];

#[test]
fn actor_ref_source_runs_replay_on_interpreter() {
  let traces = load(include_str!("actor_ref_source_traces.json"));
  assert_eq!(traces.len(), 15);
  for (run, rows) in &traces {
    if let Err(mismatch) = replay_run(run, rows) {
      panic!("{mismatch}");
    }
  }
}

#[test]
fn actor_ref_source_rejects_keep_head_after_push_mutant() {
  // Negative control: the mutant pushes the buffer's head without dequeuing it
  // (`bugPushBeforeDequeue`), so the head is emitted twice; the stage dequeues before it pushes,
  // so the replay must reject it.
  let original = load(include_str!("actor_ref_source_traces.json"));
  let mutant = load(include_str!("actor_ref_source_keep_head_after_push_traces.json"));
  let run = "sequentialPullsPushEachElementOnceTest";
  assert!(EXPECTED_REJECTIONS.iter().any(|(name, _)| *name == run), "the diverging run is named");
  let rows = mutant.get(run).expect("the mutant fixture keeps the diverging run");
  assert_eq!(original[run][8].s.emitted, [1, 2], "the model pushes each element once");
  assert_eq!(rows[8].s.emitted, [1, 1], "the mutant pushes the head twice at step 8");
  for (run, rows) in &mutant {
    let expected =
      EXPECTED_REJECTIONS.iter().find(|(name, _)| name == run).map(|(_, mismatch)| (*mismatch).to_string());
    assert_eq!(replay_run(run, rows).err(), expected, "{run}: the mutant must fail on its own step and field");
  }
}

#[test]
fn actor_ref_source_rejects_drop_owned_out_of_type_mutant() {
  let mutant = load(include_str!("actor_ref_source_drop_owned_out_of_type_traces.json"));
  let run = "ownedOutOfTypeElementFollowsDemandTest";
  assert_eq!(mutant[run][4].s.emitted, Vec::<i64>::new());
  assert_eq!(
    replay_run(run, &mutant[run]).err().as_deref(),
    Some("ownedOutOfTypeElementFollowsDemandTest step 4 (requestDemand) emitted: got [1], expected []"),
  );
}

#[test]
fn actor_ref_source_rejects_drop_shared_out_of_type_mutant() {
  let mutant = load(include_str!("actor_ref_source_drop_shared_out_of_type_traces.json"));
  let run = "sharedOutOfTypeElementFollowsDemandTest";
  assert_eq!(mutant[run][4].s.emitted, Vec::<i64>::new());
  assert_eq!(
    replay_run(run, &mutant[run]).err().as_deref(),
    Some("sharedOutOfTypeElementFollowsDemandTest step 4 (requestDemand) emitted: got [1], expected []"),
  );
}
