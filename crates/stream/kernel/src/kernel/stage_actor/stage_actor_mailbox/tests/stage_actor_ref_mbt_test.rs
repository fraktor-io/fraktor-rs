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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/stage_actor_ref_contract.qnt` against the stage
//! actor of a sink stage on `GraphInterpreter` (#1898).
//!
//! The drain batch is 1, so `drainHandle` is one async input: the drain takes the queue's head,
//! runs the behaviour, and reschedules itself while messages remain. `drainPoll` only moves the
//! head into the model's `current`, which the implementation still counts as queued. The count of
//! drained messages (`handled`) is private to the dispatch; the replay checks what each drained
//! message did.

use std::{
  collections::BTreeMap,
  panic,
  prelude::v1::*,
  sync::{
    atomic::{AtomicBool, AtomicI64, Ordering},
    Arc,
  },
  thread,
  time::{Duration, Instant},
  vec,
};

use crate::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::{StageActorReceive, StreamSupervisor},
  sync::Arc as KernelArc,
};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, dead_letter::DeadLetter, supervision::ActorError, Actor,
    ActorContext, Kill, PoisonPill, Props, Terminated,
  },
  event::EventClass,
  message::Message,
};
use fraktor_stream_kernel_domain::actor_interop::StageActorDispatch;
use serde::Deserialize;

use super::{actor_probe::ActorProbe, EventRecorder, QueueBoundary, StageActorMailbox, TestTime};

const LIMIT: usize = 10_000;
const NO_MSG: i64 = -9;
const MSG_ADD: i64 = 1;
const MSG_ADD_AND_TELL: i64 = 2;
const MSG_CALL_GET_STAGE_ACTOR: i64 = 4;
const MSG_TARGET_TERMINATED: i64 = 7;
const BEHAVIOR_SUM: i64 = 0;

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct State {
  ref_creations: i64,
  behavior: i64,
  sum: i64,
  queue: Vec<i64>,
  current: i64,
  dispatch: i64,
  replies: i64,
  stage_done: bool,
  done_by: i64,
  dead_letters: i64,
  warnings: i64,
  watcher: i64,
  terminated_sent: i64,
  target_watched: bool,
  target_terminated_delivered: i64,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  s: State,
}

#[derive(Clone, Debug)]
struct Add;
#[derive(Clone, Debug)]
struct AddAndTell;
#[derive(Clone, Debug)]
struct BecomeEcho;
#[derive(Clone, Debug)]
struct CallGetStageActor;
#[derive(Clone, Debug)]
struct StopNow;
#[derive(Clone, Debug)]
struct SelfTell;
struct ObservedTermination(ActorRef);

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[derive(Clone, Default)]
struct Counters {
  sum: Arc<AtomicI64>,
  echo: Arc<AtomicBool>,
  stopped_by_message: Arc<AtomicBool>,
  terminated_delivered: Arc<AtomicI64>,
  ref_creations: Arc<AtomicI64>,
}

fn self_ref(cx: &StageContext<'_>) -> ActorRef {
  cx.stage_actor().expect("stage actor").actor_ref()
}

fn echo(c: Counters) -> StageActorReceive {
  StageActorReceive::new(move |cx, sender, message| {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      c.terminated_delivered.fetch_add(1, Ordering::SeqCst);
      // An ordinary reply's DeadLetter retains the stopped recipient.
      sender.tell(ObservedTermination(notice.target().clone()), self_ref(cx));
    } else {
      sender.tell(message, self_ref(cx));
    }
    Ok(())
  })
}

fn sum(c: Counters) -> StageActorReceive {
  StageActorReceive::new(move |cx, sender, message| {
    if message.is::<Terminated>() {
      c.terminated_delivered.fetch_add(1, Ordering::SeqCst);
    } else if message.is::<Add>() {
      c.sum.fetch_add(1, Ordering::SeqCst);
    } else if message.is::<AddAndTell>() {
      let sum = c.sum.fetch_add(1, Ordering::SeqCst) + 1;
      sender.tell(sum, self_ref(cx));
    } else if message.is::<BecomeEcho>() {
      c.echo.store(true, Ordering::SeqCst);
      cx.get_stage_actor(echo(c.clone()))?;
    } else if message.is::<CallGetStageActor>() {
      let before = self_ref(cx);
      let reference = cx.get_stage_actor(sum(c.clone()))?;
      if reference != before {
        c.ref_creations.fetch_add(1, Ordering::SeqCst);
      }
      sender.tell(reference, self_ref(cx));
    } else if message.is::<StopNow>() {
      c.stopped_by_message.store(true, Ordering::SeqCst);
      cx.complete_stage();
    } else if message.is::<SelfTell>() {
      let me = self_ref(cx);
      me.tell(Add, me.clone());
    }
    Ok(())
  })
}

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

struct Harness {
  system: ActorSystem,
  interpreter: GraphInterpreter,
  counters: Counters,
  stage_ref: ActorRef,
  test_actor: ActorProbe,
  dead_replies: ActorProbe,
  replies: i64,
  watcher: ActorProbe,
  spy: ActorProbe,
  target: ActorRef,
  events: EventRecorder,
  watcher_state: i64,
  watcher_terminated: i64,
  target_stopped: bool,
}

impl Harness {
  fn new() -> Self {
    let mut system = ActorSystem::new("StageActorRefMbt", Arc::new(QueueBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor").with_drain_batch(1);
    let events = EventRecorder::subscribe(&mut system);
    let counters = Counters::default();
    counters.ref_creations.store(1, Ordering::SeqCst);
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream));
    let mut stage = StageLogic::new(vec![0], vec![]);
    stage.set_in_handler(0, Box::new(Ignore));
    let start = counters.clone();
    stage.set_pre_start(move |cx| {
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
      cx.get_stage_actor(sum(start))?;
      Ok(())
    });
    let mut interpreter =
      GraphInterpreter::new(vec![upstream, stage], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
        .with_supervisor(supervisor);
    interpreter.init();
    interpreter.execute(LIMIT);
    let stage_ref = interpreter.stage(1).stage_actor().expect("stage actor").actor_ref();
    let test_actor = ActorProbe::new(&mut system);
    events.count_dead_letters_from(&test_actor.reference());
    let watcher = ActorProbe::new(&mut system);
    let spy = ActorProbe::new(&mut system);
    let target = system.actor_of(Props::new(|| Idle));
    spy.watch(&target);
    let dead_replies = ActorProbe::new(&mut system);
    system.event_stream().subscribe(Some(dead_replies.reference()), EventClass::of::<DeadLetter>());
    Self {
      system,
      interpreter,
      counters,
      stage_ref,
      test_actor,
      dead_replies,
      replies: 0,
      watcher,
      spy,
      target,
      events,
      watcher_state: 0,
      watcher_terminated: 0,
      target_stopped: false,
    }
  }

  fn queued(&self) -> i64 {
    self.mailbox().map_or(0, |mailbox| mailbox.state.with(|state| i64::try_from(state.queue.len()).expect("small")))
  }

  fn mailbox(&self) -> Option<KernelArc<StageActorMailbox>> {
    self.interpreter.stage(1).stage_actor()?.mailbox()
  }

  fn stage_done(&self) -> bool {
    self.interpreter.stage(1).is_finalized()
  }

  fn tell(&mut self, code: &str) {
    let sender = self.test_actor.reference();
    match code {
      | "MSG_POISON" => self.stage_ref.tell(PoisonPill, sender),
      | "MSG_KILL" => self.stage_ref.tell(Kill, sender),
      | "MSG_ADD" => self.stage_ref.tell(Add, sender),
      | "MSG_ADD_AND_TELL" => self.stage_ref.tell(AddAndTell, sender),
      | "MSG_BECOME_ECHO" => self.stage_ref.tell(BecomeEcho, sender),
      | "MSG_CALL_GET_STAGE_ACTOR" => self.stage_ref.tell(CallGetStageActor, sender),
      | "MSG_STOP_NOW" => self.stage_ref.tell(StopNow, sender),
      | "MSG_SELF_TELL" => self.stage_ref.tell(SelfTell, sender),
      | other => panic!("unknown message {other}"),
    }
  }

  fn target_terminates(&mut self) {
    let watching = self.interpreter.stage(1).stage_actor().is_some_and(|actor| actor.is_watching(&self.target));
    let before = self.queued();
    if !self.target_stopped {
      self.system.stop(&self.target);
      self.target_stopped = true;
    }
    let notice = self.spy.expect_message();
    if watching {
      let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
      while self.queued() == before && Instant::now() < deadline {
        self.system.downgrade().run_until_idle();
        thread::sleep(TestTime::dilated(Duration::from_millis(1)));
      }
    } else {
      self.stage_ref.tell(notice, self.target.clone());
    }
  }

  fn watch_stopped_target(&mut self) {
    if !self.target_stopped {
      self.system.stop(&self.target);
      self.target_stopped = true;
      self.spy.expect_terminated(&self.target);
    }
    let actor = self.interpreter.stage(1).stage_actor().expect("stage actor");
    actor.watch(&self.target);
  }

  fn drain_handle(&mut self) {
    self.interpreter.run_async_inputs(1, LIMIT);
  }

  fn upstream_completes(&mut self) {
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    self.interpreter.execute(LIMIT);
  }

  fn external_watch(&mut self) {
    self.watcher.watch(&self.stage_ref);
    self.watcher_state = 1;
  }

  fn external_unwatch(&mut self) {
    self.watcher.unwatch(&self.stage_ref);
    self.watcher_state = 2;
  }

  fn observe_watcher(&mut self, expect_terminated: bool) {
    let wait = if expect_terminated { Duration::from_secs(3) } else { Duration::from_millis(5) };
    let mut received = self.watcher.receive(wait);
    while let Some(message) = received {
      let notice = message.downcast_ref::<Terminated>().expect("the watcher only gets Terminated");
      assert_eq!(notice.target(), &self.stage_ref, "Terminated must name the watched stage");
      self.watcher_terminated += 1;
      self.watcher_state = 3;
      received = self.watcher.receive(Duration::ZERO);
    }
  }

  fn dispatch(&self) -> i64 {
    match self.mailbox().map(|mailbox| mailbox.state.with(|state| state.dispatch)) {
      | Some(StageActorDispatch::Idle) => 0,
      | Some(StageActorDispatch::Scheduled) => 1,
      | Some(StageActorDispatch::Stopped) | None => 2,
    }
  }

  fn observe_replies(&mut self, at: &str, previous: Option<&State>, current: &State) {
    self.system.run_until_idle();
    while let Some(message) = self.test_actor.receive(Duration::ZERO) {
      assert_eq!(self.test_actor.last_sender(), self.stage_ref, "{at} reply sender");
      let previous = previous.expect("a reply follows a message");
      match (previous.behavior, previous.current) {
        | (BEHAVIOR_SUM, MSG_ADD_AND_TELL) => assert_eq!(message.downcast_ref::<i64>(), Some(&current.sum)),
        | (BEHAVIOR_SUM, MSG_CALL_GET_STAGE_ACTOR) => {
          assert_eq!(message.downcast_ref::<ActorRef>(), Some(&self.stage_ref))
        },
        | (_, MSG_ADD) => assert!(message.is::<Add>(), "{at} reply payload"),
        | _ => panic!("{at} unexpected reply: {}", message.payload_type_name()),
      }
      self.replies += 1;
    }
    while let Some(message) = self.dead_replies.receive(Duration::ZERO) {
      let letter = message.downcast_ref::<DeadLetter>().expect("dead letter");
      if letter.sender() == &self.stage_ref && letter.recipient() == &self.target {
        assert!(self.target_stopped, "{at} dead letter to live watchee");
        assert_eq!(previous.map(|state| state.current), Some(MSG_TARGET_TERMINATED));
        let reply = letter.message().downcast_ref::<ObservedTermination>().expect("terminal reply");
        assert_eq!(reply.0, self.target);
        self.replies += 1;
      }
    }
    let observed = (self.replies, self.counters.terminated_delivered.load(Ordering::SeqCst));
    let expected = (current.replies, current.target_terminated_delivered);
    assert!(observed == expected, "{at} replies/targetTerminatedDelivered: got {observed:?}, expected {expected:?}");
  }

  fn check(&mut self, at: &str, s: &State) {
    self.events.settle(
      &self.system,
      usize::try_from(s.dead_letters).unwrap_or(0),
      usize::try_from(s.warnings).unwrap_or(0),
    );
    self.observe_watcher(s.terminated_sent > self.watcher_terminated);
    let c = &self.counters;
    assert_eq!(c.ref_creations.load(Ordering::SeqCst), s.ref_creations, "{at} refCreations");
    assert_eq!(i64::from(c.echo.load(Ordering::SeqCst)), s.behavior, "{at} behavior");
    assert_eq!(c.sum.load(Ordering::SeqCst), s.sum, "{at} sum");
    let in_flight = i64::from(s.current != NO_MSG);
    assert_eq!(self.queued(), i64::try_from(s.queue.len()).expect("small") + in_flight, "{at} queue+current");
    assert_eq!(self.dispatch(), s.dispatch, "{at} dispatch");
    assert_eq!(self.stage_done(), s.stage_done, "{at} stageDone");
    let done_by = if !self.stage_done() {
      0
    } else if c.stopped_by_message.load(Ordering::SeqCst) {
      1
    } else {
      2
    };
    assert_eq!(done_by, s.done_by, "{at} doneBy");
    assert_eq!(i64::try_from(self.events.dead_letters()).expect("small"), s.dead_letters, "{at} deadLetters");
    let warnings = i64::try_from(self.events.warnings()).expect("small");
    assert!(warnings == s.warnings, "{at} warnings: got {warnings}, expected {}", s.warnings);
    assert_eq!(self.watcher_state, s.watcher, "{at} watcher");
    assert_eq!(self.watcher_terminated, s.terminated_sent, "{at} terminatedSent");
    let watching = self
      .interpreter
      .stage(1)
      .stage_actor()
      .is_some_and(|actor| !self.stage_done() && actor.is_watching(&self.target));
    assert_eq!(watching, s.target_watched, "{at} targetWatched");
  }
}

fn replay_steps(run: &str, rows: &[Row]) {
  let mut h = Harness::new();
  for (index, row) in rows.iter().enumerate() {
    let action = row.action.as_str();
    match action {
      | "init" => {},
      | "drainPoll" => {},
      | "drainHandle" => h.drain_handle(),
      | "targetTerminates" => h.target_terminates(),
      | "stageWatchesStoppedTarget" => h.watch_stopped_target(),
      | "stageWatchesTarget" => {
        if let Some(actor) = h.interpreter.stage(1).stage_actor() {
          actor.watch(&h.target);
        }
      },
      | "upstreamCompletes" => h.upstream_completes(),
      | "externalWatch" => h.external_watch(),
      | "externalUnwatch" => h.external_unwatch(),
      | tell if tell.starts_with("tell(") => h.tell(tell.trim_start_matches("tell(").trim_end_matches(')')),
      | other => panic!("{run} step {index}: unexpected Quint action: {other}"),
    }
    let at = format!("{run} step {index} ({action})");
    let previous = index.checked_sub(1).map(|index| &rows[index].s);
    h.observe_replies(&at, previous, &row.s);
    h.check(&at, &row.s);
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
  serde_json::from_str(json).expect("decode stage_actor_ref traces")
}

#[test]
fn stage_actor_ref_runs_replay_on_interpreter() {
  let traces = load(include_str!("../../../../../tests/stage_actor_ref_traces.json"));
  assert_eq!(traces.len(), 14);
  for (run, rows) in &traces {
    if let Err(mismatch) = replay_run(run, rows) {
      panic!("{mismatch}");
    }
  }
}

#[test]
fn stage_actor_ref_rejects_deliver_unwatched_terminated_mutant() {
  // Negative control: the mutant hands a `Terminated` of an actor the stage does not watch to
  // the behaviour; `internalReceive` drops it unless `functionRef.isWatching`, so the replay must
  // reject it.
  let run = "unwatchedTargetTerminatedIsDroppedTest";
  let original = load(include_str!("../../../../../tests/stage_actor_ref_traces.json"));
  let mutant = load(include_str!("../../../../../tests/stage_actor_ref_deliver_unwatched_terminated_traces.json"));
  let rows = &mutant[run];
  assert_eq!(mutant.len(), 2);
  assert_eq!((original[run][6].s.replies, original[run][6].s.target_terminated_delivered), (0, 0));
  assert_eq!((rows[6].s.replies, rows[6].s.target_terminated_delivered), (1, 1));
  assert_eq!(
    replay_run(run, rows).err().as_deref(),
    Some(
      "unwatchedTargetTerminatedIsDroppedTest step 6 (drainHandle) replies/targetTerminatedDelivered: got (0, 0), expected (1, 1)",
    ),
  );
  let repeat = "watchStoppedTargetDeliversTerminatedOnceTest";
  assert_eq!(original[repeat][2].s.queue, [MSG_TARGET_TERMINATED, MSG_TARGET_TERMINATED]);
  assert_eq!(
    replay_run(repeat, &mutant[repeat]).err().as_deref(),
    Some(
      "watchStoppedTargetDeliversTerminatedOnceTest step 6 (drainHandle) replies/targetTerminatedDelivered: got (0, 1), expected (0, 2)",
    ),
  );
}

#[test]
fn stage_actor_ref_rejects_kill_without_warning() {
  let run = "poisonPillAndKillIgnoredWithWarningTest";
  let mutant = load(include_str!("../../../../../tests/stage_actor_ref_skip_kill_warning_traces.json"));
  assert_eq!(mutant.len(), 1);
  assert_eq!(
    replay_run(run, &mutant[run]).err().as_deref(),
    Some("poisonPillAndKillIgnoredWithWarningTest step 2 (tell(MSG_KILL)) warnings: got 2, expected 1"),
  );
}
