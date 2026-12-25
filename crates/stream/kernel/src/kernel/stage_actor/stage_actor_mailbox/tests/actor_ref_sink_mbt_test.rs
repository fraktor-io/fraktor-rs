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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/actor_ref_sink_contract.qnt` against
//! `ActorRefSink` and `ActorRefBackpressureSink` on `GraphInterpreter` (#1898).
//!
//! The stage actor drains one message per async input (drain batch 1): `popStageQueue` marks the
//! head in flight and `handleCurrent` runs one drain. What the target receives is observed at the
//! target, or among the dead letters once the target has stopped; the input buffer is private to
//! the stage and checked through what it sends and when it pulls.

use std::{
  any::Any,
  boxed::Box,
  collections::{BTreeMap, VecDeque},
  panic,
  prelude::v1::*,
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
  vec,
};

use crate::kernel::{
  actor_interop::{ActorRefBackpressureSink, ActorRefSink},
  attributes::Attributes,
  error::{AbruptStageTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  operators::SinkStage,
  shape::OutletId,
  stage::{CreateContext, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, dead_letter::DeadLetter},
  event::EventClass,
  message::Message,
};
use serde::Deserialize;

use super::{actor_probe::ActorProbe, QueueBoundary, TestTime};

const LIMIT: usize = 10_000;
const NO_MSG: i64 = -9;
const KIND_PLAIN: i64 = 0;
const RUNNING: i64 = 0;
const COMPLETED: i64 = 1;
const FAILED: i64 = 2;
const TARGET_TERMINATED: i64 = 3;
const ABORTED: i64 = 4;
const NUMERIC_ACK_RUN: &str = "numericAcknowledgementComparesTheValueAcrossTypesTest";
const SELECTED_ACK_RUN: &str = "selectedAckTypeMatchesConfiguredValueTest";

#[derive(Clone, Copy, PartialEq)]
struct ConfiguredAck(i64);

struct ReturnedAck(i64);

impl PartialEq<ReturnedAck> for ConfiguredAck {
  fn eq(&self, reply: &ReturnedAck) -> bool {
    self.0 == reply.0
  }
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct State {
  kind: i64,
  pushed_count: i64,
  pulled: bool,
  upstream_done: bool,
  sent_data: Vec<i64>,
  init_sent: bool,
  stage_queue: Vec<i64>,
  current: i64,
  acks: i64,
  ignored_messages: i64,
  complete_sent: i64,
  failure_sent: i64,
  phase: i64,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  s: State,
}

#[derive(Clone, Copy, PartialEq)]
enum Queued {
  Ack,
  Other,
  Terminated,
}

struct Upstream {
  pulled: Arc<Mutex<bool>>,
  cancellations: Arc<Mutex<Vec<Option<StreamError>>>>,
}

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    *self.pulled.lock().expect("pulled") = true;
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.cancellations.lock().expect("cancellations").push(cause.clone());
    cx.cancel_stage(cause);
    Ok(())
  }
}

#[derive(Default)]
struct Received {
  data: Vec<i64>,
  init: usize,
  complete: usize,
  failure: usize,
}

impl Received {
  fn record(&mut self, message: &Message) {
    if let Some(element) = message.downcast_ref::<i64>() {
      self.data.push(*element);
    } else if message == "start" {
      self.init += 1;
    } else if message == "done" {
      self.complete += 1;
    } else if message == "failed" {
      self.failure += 1;
    } else {
      panic!("unexpected sink target message: {message:?}");
    }
  }
}

struct Harness {
  system: ActorSystem,
  interpreter: GraphInterpreter,
  target: ActorProbe,
  stage_ref: ActorRef,
  pulled: Arc<Mutex<bool>>,
  cancellations: Arc<Mutex<Vec<Option<StreamError>>>>,
  received: Received,
  failures: Arc<Mutex<Vec<StreamError>>>,
  dead: Arc<Mutex<VecDeque<Message>>>,
  queued: VecDeque<Queued>,
  backpressure: bool,
  next_element: i64,
  pushed: i64,
  upstream_done: bool,
  ending: Option<i64>,
  target_stopped: bool,
  matching_ack: Message,
}

impl Harness {
  fn new<A: Any + Copy + PartialEq + Send + Sync>(
    kind: i64,
    max_buffer: u32,
    ack: Option<A>,
    selected_ack: bool,
  ) -> Self {
    let mut system = ActorSystem::new("ActorRefSinkMbt", Arc::new(QueueBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor").with_drain_batch(1);
    let target = ActorProbe::new(&mut system);
    let recipient = target.reference();
    let dead: Arc<Mutex<VecDeque<Message>>> = Arc::new(Mutex::new(VecDeque::new()));
    let sink_dead = dead.clone();
    let dead_ref = system.function_ref("deadLetterSpy", move |_sender, message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>().filter(|letter| letter.recipient() == &recipient) {
        sink_dead.lock().expect("dead").push_back(letter.message().clone());
      }
    });
    system.event_stream().subscribe(Some(dead_ref), EventClass::of::<DeadLetter>());
    let backpressure = kind != KIND_PLAIN;
    let failures = Arc::new(Mutex::new(Vec::new()));
    let recording = failures.clone();
    let failure_message = move |error: StreamError| {
      recording.lock().expect("failure causes").push(error);
      Message::new("failed")
    };
    let message_adapter = |_self_ref: &ActorRef, value: i64| Message::new(value);
    let on_init = |_self_ref: &ActorRef| Message::new("start");
    let on_complete = Message::new("done");
    let sink: Box<dyn SinkStage<Mat = NotUsed>> = if selected_ack {
      Box::new(ActorRefBackpressureSink::<i64>::new_with_ack_type::<ConfiguredAck, ReturnedAck>(
        target.reference(),
        message_adapter,
        on_init,
        Some(ConfiguredAck(1)),
        on_complete,
        failure_message,
      ))
    } else if backpressure {
      Box::new(ActorRefBackpressureSink::<i64>::new(
        target.reference(),
        message_adapter,
        on_init,
        ack,
        on_complete,
        failure_message,
      ))
    } else {
      Box::new(ActorRefSink::<i64>::new(target.reference(), on_complete, failure_message))
    };
    let attributes = Attributes::input_buffer(max_buffer, max_buffer).expect("valid input buffer");
    let pulled = Arc::new(Mutex::new(false));
    let cancellations = Arc::new(Mutex::new(Vec::new()));
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream { pulled: pulled.clone(), cancellations: cancellations.clone() }));
    let env = MaterializationEnv::empty().with_supervisor(supervisor.clone());
    let (logic, _) = sink.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).unwrap();
    let mut interpreter =
      GraphInterpreter::new(vec![upstream, logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
        .with_supervisor(supervisor);
    interpreter.init();
    interpreter.execute(LIMIT);
    let stage_ref = interpreter.stage(1).stage_actor().expect("stage actor").actor_ref();
    Self {
      system,
      interpreter,
      target,
      stage_ref,
      pulled,
      cancellations,
      received: Received::default(),
      failures,
      dead,
      queued: VecDeque::new(),
      backpressure,
      next_element: 1,
      pushed: 0,
      upstream_done: false,
      ending: None,
      target_stopped: false,
      matching_ack: ack.map_or_else(|| Message::new("ack"), Message::new),
    }
  }

  fn queued_in_stage(&self) -> i64 {
    self
      .interpreter
      .stage(1)
      .stage_actor()
      .and_then(|actor| actor.mailbox())
      .map_or(0, |mailbox| mailbox.state.with(|state| i64::try_from(state.queue.len()).expect("small")))
  }

  fn upstream_push(&mut self) {
    assert!(std::mem::take(&mut *self.pulled.lock().expect("pulled")), "the sink pulled before the push");
    let element = self.next_element;
    self.next_element += 1;
    self.pushed += 1;
    self.interpreter.with_stage_context(0, |cx| cx.push(OutletId::new(0), element)).expect("upstream").expect("push");
    self.interpreter.execute(LIMIT);
    self.note_ending(None);
  }

  fn upstream_finish(&mut self) {
    *self.pulled.lock().expect("pulled") = false;
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    self.interpreter.execute(LIMIT);
    // `upstreamDone` is the deferred completion: the sink did not finish because elements wait.
    self.upstream_done = !self.interpreter.stage(1).is_finalized();
    self.note_ending(Some(COMPLETED));
  }

  fn upstream_fail(&mut self) {
    self
      .interpreter
      .with_stage_context(0, |cx| cx.fail(OutletId::new(0), StreamError::from_message("upstream failure")));
    self.interpreter.execute(LIMIT);
    self.note_ending(Some(FAILED));
  }

  fn tell_stage(&mut self, message: impl Any + Send + Sync, kind: Queued) {
    self.stage_ref.tell(message, self.target.reference());
    self.queued.push_back(kind);
  }

  fn target_terminates(&mut self) {
    let before = self.queued_in_stage();
    self.system.stop(&self.target.reference());
    self.target_stopped = true;
    let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
    while self.queued_in_stage() == before && Instant::now() < deadline {
      self.system.downgrade().run_until_idle();
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
    self.queued.push_back(Queued::Terminated);
  }

  fn handle_current(&mut self) {
    let head = self.queued.pop_front().expect("a queued stage message");
    let finalized = self.interpreter.stage(1).is_finalized();
    self.interpreter.run_async_inputs(1, LIMIT);
    if finalized {
      return;
    }
    match head {
      | Queued::Terminated => self.note_ending(Some(TARGET_TERMINATED)),
      | Queued::Ack | Queued::Other => self.note_ending(Some(COMPLETED)),
    }
  }

  fn abrupt(&mut self) {
    self.interpreter.finish();
    self.note_ending(Some(ABORTED));
  }

  fn note_ending(&mut self, cause: Option<i64>) {
    if self.ending.is_none() && self.interpreter.stage(1).is_finalized() {
      self.ending = Some(cause.unwrap_or(COMPLETED));
    }
  }

  fn collect(&mut self) {
    while let Some(message) = self.target.receive(Duration::ZERO) {
      self.received.record(&message);
    }
    self.system.downgrade().run_until_idle();
    let letters: Vec<Message> = self.dead.lock().expect("dead").drain(..).collect();
    assert!(self.target_stopped || letters.is_empty(), "a live sink target must receive its messages directly");
    for letter in &letters {
      self.received.record(letter);
    }
  }

  fn check(&mut self, at: &str, s: &State) {
    self.collect();
    assert!(s.kind == KIND_PLAIN || self.backpressure, "{at} kind");
    assert_eq!(self.pushed, s.pushed_count, "{at} pushedCount");
    let stopped = self.interpreter.stage(1).is_finalized();
    let pulled = *self.pulled.lock().expect("pulled") && !stopped;
    assert!(pulled == s.pulled, "{at} pulled: got {pulled}, expected {}", s.pulled);
    assert_eq!(self.upstream_done, s.upstream_done, "{at} upstreamDone");
    assert!(
      self.received.data == s.sent_data,
      "{at} sentData: got {:?}, expected {:?}",
      self.received.data,
      s.sent_data,
    );
    assert_eq!(self.received.init, usize::from(s.init_sent), "{at} initSent");
    let model_queued = i64::try_from(s.stage_queue.len()).expect("small") + i64::from(s.current != NO_MSG);
    let queued = if stopped { 0 } else { self.queued_in_stage() };
    assert_eq!(queued, model_queued, "{at} stageQueue+current");
    assert_eq!(i64::try_from(self.received.complete).expect("small"), s.complete_sent, "{at} completeSent");
    assert_eq!(i64::try_from(self.received.failure).expect("small"), s.failure_sent, "{at} failureSent");
    let phase = if stopped { self.ending.unwrap_or(COMPLETED) } else { RUNNING };
    assert_eq!(phase, s.phase, "{at} phase");
    self.check_failure_cause(at, s.phase);
    if s.phase == TARGET_TERMINATED {
      let result = self.cancellations.lock().expect("cancellations");
      assert!(matches!(result.as_slice(), [None]), "{at} expected one cancellation without an error, got {result:?}");
    }
  }

  fn check_failure_cause(&self, at: &str, phase: i64) {
    let failures = self.failures.lock().expect("failure causes");
    match phase {
      | ABORTED | TARGET_TERMINATED => {
        assert_eq!(failures.len(), 1, "{at} failure adapter calls");
        assert!(failures[0].downcast_ref::<AbruptStageTerminationError>().is_some(), "{at} abrupt failure cause");
      },
      | FAILED => {
        assert_eq!(failures.len(), 1, "{at} failure adapter calls");
        assert_eq!(failures[0].to_string(), "upstream failure", "{at} upstream failure cause");
      },
      | _ => assert!(failures.is_empty(), "{at} unexpected failure adapter call"),
    }
  }
}

fn init_args(action: &str) -> (i64, u32, bool) {
  if let Some(inner) = action.strip_prefix("initWithAnyAck(") {
    return (1, inner.trim_end_matches(')').trim().parse().expect("maxBuffer"), false);
  }
  let inner = action.trim_start_matches("initWith(").trim_end_matches(')');
  let (kind, max) = inner.split_once(',').expect("initWith(kind, mb)");
  let kind = if kind.trim() == "KIND_PLAIN" { KIND_PLAIN } else { 1 };
  (kind, max.trim().parse().expect("maxBuffer"), true)
}

fn replay_steps(run: &str, rows: &[Row]) {
  let mut harness: Option<Harness> = None;
  for (index, row) in rows.iter().enumerate() {
    let action = row.action.as_str();
    if let Some(max) = action.strip_prefix("initWithSelectedAck(").and_then(|args| args.strip_suffix(')')) {
      harness = Some(Harness::new(1, max.parse().expect("maxBuffer"), Some(ConfiguredAck(1)), true));
    } else if let Some(max) = action.strip_prefix("initWithIntAck(").and_then(|args| args.strip_suffix(')')) {
      harness = Some(Harness::new(1, max.parse().expect("maxBuffer"), Some(1_i32), false));
    } else if action.starts_with("initWith") {
      let (kind, max, ack_configured) = init_args(action);
      harness = Some(Harness::new(kind, max, ack_configured.then_some("ack"), false));
    } else {
      let h = harness.as_mut().expect("initWith comes first");
      match action {
        | "upstreamPush" => h.upstream_push(),
        | "upstreamFinish" => h.upstream_finish(),
        | "upstreamFail" => h.upstream_fail(),
        | "targetAcks" => h.tell_stage(h.matching_ack.clone(), Queued::Ack),
        | "targetSendsLongAck(1)" => h.tell_stage(1_i64, Queued::Ack),
        | "targetSendsLongAck(2)" => h.tell_stage(2_i64, Queued::Other),
        | "targetSendsSelectedAck(1)" => h.tell_stage(ReturnedAck(1), Queued::Ack),
        | "targetSendsSelectedAck(2)" => h.tell_stage(ReturnedAck(2), Queued::Other),
        | "targetSendsOther" => h.tell_stage("other", Queued::Other),
        | "targetTerminates" => h.target_terminates(),
        | "rejectZeroInputBuffer" => assert!(Attributes::input_buffer(0, 0).is_err(), "zero input buffer"),
        | "popStageQueue" => {},
        | "handleCurrent" => h.handle_current(),
        | "abruptTermination" => h.abrupt(),
        | other => panic!("{run} step {index}: unexpected Quint action: {other}"),
      }
    }
    let h = harness.as_mut().expect("initialized");
    h.check(&format!("{run} step {index} ({action})"), &row.s);
  }
}

/// Replays `rows` and returns the diagnostic for the first diverging step.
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
  serde_json::from_str(json).expect("decode actor_ref_sink traces")
}

#[test]
fn actor_ref_sink_runs_replay_on_interpreter() {
  let traces = load(include_str!("../../../../../tests/actor_ref_sink_traces.json"));
  assert_eq!(traces.len(), 11);
  for (run, rows) in &traces {
    if let Err(mismatch) = replay_run(run, rows) {
      panic!("{mismatch}");
    }
  }
}

#[test]
fn actor_ref_sink_rejects_other_counts_as_ack_mutant() {
  // Negative control: the mutant takes a message other than the configured ack as an ack; the
  // stage ignores it (`ackMessage.contains(ackMsg)`), so the replay must reject it.
  let run = "otherMessagesIgnoredTest";
  let original = load(include_str!("../../../../../tests/actor_ref_sink_traces.json"));
  let mutant = load(include_str!("../../../../../tests/actor_ref_sink_other_counts_as_ack_traces.json"));
  let rows = &mutant[run];
  assert_eq!(mutant.len(), 1);
  let correct_handling = &original[run][3];
  let mutant_handling = &rows[3];
  assert_eq!(correct_handling.action, "handleCurrent");
  assert_eq!(mutant_handling.action, correct_handling.action);
  assert_eq!((correct_handling.s.acks, correct_handling.s.ignored_messages), (0, 1));
  assert_eq!((mutant_handling.s.acks, mutant_handling.s.ignored_messages), (1, 0));
  assert_eq!((original[run][4].s.pulled, rows[4].s.pulled), (false, true));
  assert_eq!(
    replay_run(run, rows).err().as_deref(),
    Some("otherMessagesIgnoredTest step 4 (upstreamPush) pulled: got false, expected true"),
  );
}

#[test]
fn actor_ref_sink_rejects_same_ack_type_requirement() {
  let original = load(include_str!("../../../../../tests/actor_ref_sink_traces.json"));
  let mutant = load(include_str!("../../../../../tests/actor_ref_sink_require_same_ack_type_traces.json"));
  assert_eq!(mutant.len(), 2);
  let rows = &mutant[NUMERIC_ACK_RUN];
  assert_eq!(rows[5].s.ignored_messages, 1, "a different value is ignored");
  assert_eq!(rows[8].s.ignored_messages, 2, "the mutant also ignores an equal value");
  assert_eq!(original[NUMERIC_ACK_RUN][8].s.sent_data, [1]);
  assert!(rows[8].s.sent_data.is_empty());
  assert_eq!(
    replay_run(NUMERIC_ACK_RUN, rows).err().as_deref(),
    Some("numericAcknowledgementComparesTheValueAcrossTypesTest step 8 (handleCurrent) sentData: got [1], expected []"),
  );
  let rows = &mutant[SELECTED_ACK_RUN];
  assert_eq!(original[SELECTED_ACK_RUN][11].s.sent_data, [1]);
  assert!(rows[11].s.sent_data.is_empty());
  assert_eq!(
    replay_run(SELECTED_ACK_RUN, rows).err().as_deref(),
    Some("selectedAckTypeMatchesConfiguredValueTest step 11 (handleCurrent) sentData: got [1], expected []"),
  );
}
