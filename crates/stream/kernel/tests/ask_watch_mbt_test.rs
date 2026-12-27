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

//! Replays `crates/stream/kernel/specs/interface/ask_watch_contract.qnt` 1:1 against `AskStage` and
//! `WatchStage` on a `GraphInterpreter` driven by a real actor system (#255).

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod test_system;
  mod test_time;

  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  collections::{BTreeMap, VecDeque},
  error::Error,
  fmt,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, PoisonPill, Props,
    Status,
  },
  message::Message,
  routing::AskTimeoutException,
  timing::timeout::Timeout,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{AskStage, WatchStage},
  attributes::{Attributes, SupervisionStrategyAttribute},
  error::{StreamError, WatchedActorTerminatedError},
  interpreter::{Connection, GraphInterpreter},
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  supervision::SupervisionDecider,
};
use serde::Deserialize;
use support::{TestSystem, TestTime};

const LIMIT: usize = 10_000;
const UPSTREAM: usize = 0;
const DOWNSTREAM: usize = 2;

const RUNNING: i64 = 0;
const COMPLETED: i64 = 1;
const FAILED: i64 = 2;
const CANCELLED: i64 = 3;
const CAUSE_NONE: i64 = 0;
const CAUSE_REPLY_FAILURE: i64 = 1;
const CAUSE_TIMEOUT: i64 = 2;
const CAUSE_CLASS_CAST: i64 = 3;
const CAUSE_WATCHED_TERMINATED: i64 = 4;
const NAME_NONE: i64 = -1;
const NAME_ASK: i64 = 0;
const NAME_WATCH: i64 = 1;

/// The parts of `ask_watch.qnt`'s `s` the replay reads: the slots address replies, `continuing`
/// marks a state inside one callback, and the rest is observed at the stream boundaries.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  seq0: i64,
  seq1: i64,
  emit_len: usize,
  emit0: i64,
  emit1: i64,
  emit2: i64,
  phase: i64,
  fail_cause: i64,
  fail_name: i64,
  continuing: bool,
}

impl ModelState {
  fn observed(&self) -> Observed {
    let slots = [self.emit0, self.emit1, self.emit2];
    Observed {
      emitted: slots[..self.emit_len].to_vec(),
      phase: self.phase,
      fail_cause: self.fail_cause,
      fail_name: self.fail_name,
    }
  }
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  s: ModelState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
  Ask,
  Watch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplyKind {
  Ok,
  Failure,
  Timeout,
  WrongType,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
  InitWith(Mode, SupervisionChoice),
  UpstreamPush,
  Reply(usize, ReplyKind),
  PushReady,
  RequestDemand,
  UpstreamFinish,
  TargetTerminates,
  HandleTermination,
  CancelDownstream,
  LateReply,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SupervisionChoice {
  Stop,
  Resume,
}

impl Action {
  fn parse(text: &str) -> Self {
    let (name, args) = text.split_once('(').map_or((text, ""), |(name, rest)| (name, rest.trim_end_matches(')')));
    let mut args = args.split(',').map(str::trim);
    match name {
      | "initWith" => {
        let mode = match args.next() {
          | Some("MODE_ASK") => Mode::Ask,
          | Some("MODE_WATCH") => Mode::Watch,
          | other => panic!("unknown mode {other:?}"),
        };
        let decider = match args.next() {
          | Some("DECIDER_STOP") => SupervisionChoice::Stop,
          | Some("DECIDER_RESUME") => SupervisionChoice::Resume,
          | other => panic!("unknown decider {other:?}"),
        };
        Self::InitWith(mode, decider)
      },
      | "reply" => {
        let slot = args.next().and_then(|slot| slot.parse().ok()).expect("reply slot");
        let kind = match args.next() {
          | Some("REPLY_OK") => ReplyKind::Ok,
          | Some("REPLY_FAILURE") => ReplyKind::Failure,
          | Some("REPLY_TIMEOUT") => ReplyKind::Timeout,
          | Some("REPLY_WRONG_TYPE") => ReplyKind::WrongType,
          | other => panic!("unknown reply kind {other:?}"),
        };
        Self::Reply(slot, kind)
      },
      | "upstreamPush" => Self::UpstreamPush,
      | "pushReady" => Self::PushReady,
      | "requestDemand" => Self::RequestDemand,
      | "upstreamFinish" => Self::UpstreamFinish,
      | "targetTerminates" => Self::TargetTerminates,
      | "handleTermination" => Self::HandleTermination,
      | "cancelDownstream" => Self::CancelDownstream,
      | "lateReply" => Self::LateReply,
      | other => panic!("unexpected Quint action {other}"),
    }
  }
}

/// What the upstream and downstream probes observe, in the model's encoding.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  emitted: Vec<i64>,
  phase: i64,
  fail_cause: i64,
  fail_name: i64,
}

#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  step: usize,
  action: Action,
  actual: Observed,
  expected: Observed,
}

#[derive(Clone, Debug)]
struct BoomError;

impl fmt::Display for BoomError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("boom")
  }
}

impl Error for BoomError {}

#[derive(Clone, Debug)]
struct WrongTypeReply;

type Inbox = Arc<Mutex<VecDeque<(i64, ActorRef)>>>;

/// Records each asked element with the temporary reply-to of its ask; the replay answers later.
struct TargetActor {
  inbox: Inbox,
}

impl Actor for TargetActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&n) = message.downcast_ref::<i64>() {
      self.inbox.lock().expect("inbox").push_back((n, context.sender()));
    }
    Ok(())
  }
}

#[derive(Default)]
struct Downstream {
  emitted: Vec<i64>,
  completed: bool,
  failure: Option<StreamError>,
}

struct UpstreamOut {
  cancelled: Arc<AtomicBool>,
}

impl OutHandler for UpstreamOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.cancelled.store(true, Ordering::Relaxed);
    cx.cancel_stage(cause);
    Ok(())
  }
}

struct DownstreamIn(Arc<Mutex<Downstream>>);

impl InHandler for DownstreamIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value = cx.grab::<i64>(InletId::new(0))?;
    self.0.lock().expect("downstream").emitted.push(value);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("downstream").completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("downstream").failure = Some(error);
    Ok(())
  }
}

fn classify(error: &StreamError) -> (i64, i64) {
  if let Some(watched) = error.downcast_ref::<WatchedActorTerminatedError>() {
    let name = match watched.watching_stage_name() {
      | "ask()" => NAME_ASK,
      | "Watch" => NAME_WATCH,
      | other => panic!("unexpected watching stage name {other}"),
    };
    (CAUSE_WATCHED_TERMINATED, name)
  } else if error.downcast_ref::<AskTimeoutException>().is_some() {
    (CAUSE_TIMEOUT, NAME_NONE)
  } else if error.downcast_ref::<BoomError>().is_some() {
    (CAUSE_REPLY_FAILURE, NAME_NONE)
  } else if error.to_string().starts_with("'Flow.ask' failed: expected response of type") {
    (CAUSE_CLASS_CAST, NAME_NONE)
  } else {
    panic!("unclassified stream failure: {error}")
  }
}

struct Harness {
  system: ActorSystem,
  _supervisor: StreamSupervisor,
  interpreter: GraphInterpreter,
  mode: Mode,
  target: ActorRef,
  inbox: Inbox,
  upstream_cancelled: Arc<AtomicBool>,
  downstream: Arc<Mutex<Downstream>>,
  next_seq: i64,
  /// The reply-to of each asked element the replay has not answered yet.
  unanswered: BTreeMap<i64, ActorRef>,
}

impl Harness {
  fn new(mode: Mode, decider: SupervisionChoice, ask_timeout: Duration) -> Self {
    let (mut system, supervisor) = TestSystem::start("AskWatchMbt");
    let inbox: Inbox = Arc::new(Mutex::new(VecDeque::new()));
    let actor_inbox = inbox.clone();
    let target = system.actor_of(Props::new(move || TargetActor { inbox: actor_inbox.clone() }));
    let decider = match decider {
      | SupervisionChoice::Stop => SupervisionDecider::stopping(),
      | SupervisionChoice::Resume => SupervisionDecider::resuming(),
    };
    let attrs = Attributes::from_attribute(SupervisionStrategyAttribute::new(decider));
    let env = MaterializationEnv::empty().with_supervisor(supervisor.clone());
    let cx = CreateContext::new(&attrs, &env);
    let (stage, _) = match mode {
      | Mode::Ask => AskStage::<i64, i64>::new(2, target.clone(), Timeout::new(ask_timeout))
        .unwrap()
        .create_logic_and_materialized_value(0, 1, &cx),
      | Mode::Watch => WatchStage::<i64>::new(target.clone()).create_logic_and_materialized_value(0, 1, &cx),
    }
    .expect("stage under test");
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_label("upstream");
    let upstream_cancelled = Arc::new(AtomicBool::new(false));
    source.set_out_handler(0, Box::new(UpstreamOut { cancelled: upstream_cancelled.clone() }));
    let downstream = Arc::new(Mutex::new(Downstream::default()));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_label("downstream");
    sink.set_in_handler(0, Box::new(DownstreamIn(downstream.clone())));
    let mut interpreter = GraphInterpreter::new(
      vec![source, stage, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    )
    .with_supervisor(supervisor.clone());
    interpreter.init();
    let mut harness = Self {
      system,
      _supervisor: supervisor,
      interpreter,
      mode,
      target,
      inbox,
      upstream_cancelled,
      downstream,
      next_seq: 1,
      unanswered: BTreeMap::new(),
    };
    harness.pump();
    harness
  }

  /// Runs the actor system, the stage's async inputs (reply callbacks and stage actor messages),
  /// and the interpreter until none has work.
  fn pump(&mut self) {
    loop {
      self.system.run_until_idle();
      let ran = self.interpreter.run_async_inputs(usize::MAX, LIMIT);
      let executed = self.interpreter.execute(LIMIT);
      if ran == 0 && executed == 0 {
        break;
      }
    }
  }

  /// Runs only the interpreter's event queue and the actor system: a `Terminated` the stage actor
  /// holds stays queued, as `terminationQueued` does in the model.
  fn run_events(&mut self) {
    self.interpreter.execute(LIMIT);
    self.system.run_until_idle();
  }

  fn upstream_push(&mut self) {
    let seq = self.next_seq;
    self.next_seq += 1;
    self.interpreter.with_stage_context(UPSTREAM, |cx| {
      assert!(cx.is_available_out(OutletId::new(0)), "the stage must have pulled before element {seq}");
      cx.push(OutletId::new(0), seq).expect("upstream push");
    });
    self.run_events();
    if self.mode == Mode::Ask {
      let (asked, reply_to) = self.inbox.lock().expect("inbox").pop_front().expect("target received the asked element");
      assert_eq!(asked, seq);
      self.unanswered.insert(seq, reply_to);
    }
  }

  fn reply(&mut self, seq: i64, kind: ReplyKind) {
    let reply_to = self.unanswered.remove(&seq).expect("the slot's element was asked and not answered");
    match kind {
      | ReplyKind::Ok => reply_to.tell(seq, self.target.clone()),
      | ReplyKind::Failure => reply_to.tell(Status::failure(BoomError), self.target.clone()),
      | ReplyKind::WrongType => reply_to.tell(WrongTypeReply, self.target.clone()),
      | ReplyKind::Timeout => {
        let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(5));
        while self.downstream.lock().expect("downstream").failure.is_none() {
          assert!(Instant::now() < deadline, "the ask of element {seq} must time out");
          thread::sleep(TestTime::dilated(Duration::from_millis(2)));
          self.pump();
        }
      },
    }
    self.pump();
  }

  fn request_demand(&mut self) {
    self.interpreter.with_stage_context(DOWNSTREAM, |cx| cx.pull(InletId::new(0)).expect("downstream pull"));
    self.run_events();
  }

  fn upstream_finish(&mut self) {
    self.interpreter.with_stage_context(UPSTREAM, |cx| cx.complete(OutletId::new(0)));
    self.run_events();
    self.pump();
  }

  fn target_terminates(&mut self) {
    self.target.tell(PoisonPill, self.target.no_sender());
    self.system.run_until_idle();
  }

  fn cancel_downstream(&mut self) {
    self.interpreter.with_stage_context(DOWNSTREAM, |cx| cx.cancel(InletId::new(0), None));
    self.pump();
  }

  /// Answers an ask the stopped stage dropped; the reply must not reach downstream.
  fn late_reply(&mut self) {
    let (seq, reply_to) = self.unanswered.pop_first().expect("an ask the stopped stage dropped");
    reply_to.tell(seq, self.target.clone());
    self.pump();
  }

  fn observe(&self) -> Observed {
    let downstream = self.downstream.lock().expect("downstream");
    let phase = if downstream.failure.is_some() {
      FAILED
    } else if downstream.completed {
      COMPLETED
    } else if self.upstream_cancelled.load(Ordering::Relaxed) {
      CANCELLED
    } else {
      RUNNING
    };
    let (fail_cause, fail_name) = downstream.failure.as_ref().map_or((CAUSE_NONE, NAME_NONE), classify);
    Observed { emitted: downstream.emitted.clone(), phase, fail_cause, fail_name }
  }
}

fn ask_timeout(rows: &[Row]) -> Duration {
  let times_out = rows.iter().any(|row| matches!(Action::parse(&row.action), Action::Reply(_, ReplyKind::Timeout)));
  TestTime::dilated(if times_out { Duration::from_millis(20) } else { Duration::from_secs(30) })
}

fn started(harness: &mut Option<Harness>) -> &mut Harness {
  harness.as_mut().expect("a run starts with initWith")
}

/// The first step whose boundary observation departs from the model. A state inside one
/// callback (`continuing`) has no Rust counterpart: `AskStage` finishes the loop in the callback,
/// so the replay compares at the `pushReady` that ends it.
fn mismatch(rows: &[Row]) -> Option<Mismatch> {
  assert!(rows.len() > 1, "run must include an action after initialization");
  let timeout = ask_timeout(rows);
  let mut harness: Option<Harness> = None;
  let mut previous: Option<&ModelState> = None;
  for (step, row) in rows.iter().enumerate() {
    let action = Action::parse(&row.action);
    match action {
      | Action::InitWith(mode, decider) => harness = Some(Harness::new(mode, decider, timeout)),
      | Action::Reply(slot, kind) => {
        let before = previous.expect("a reply follows a push");
        started(&mut harness).reply(if slot == 0 { before.seq0 } else { before.seq1 }, kind);
      },
      | Action::UpstreamPush => started(&mut harness).upstream_push(),
      | Action::PushReady | Action::HandleTermination => started(&mut harness).pump(),
      | Action::RequestDemand => started(&mut harness).request_demand(),
      | Action::UpstreamFinish => started(&mut harness).upstream_finish(),
      | Action::TargetTerminates => started(&mut harness).target_terminates(),
      | Action::CancelDownstream => started(&mut harness).cancel_downstream(),
      | Action::LateReply => started(&mut harness).late_reply(),
    }
    previous = Some(&row.s);
    if row.s.continuing {
      continue;
    }
    let actual = harness.as_ref().expect("initialized").observe();
    let expected = row.s.observed();
    if actual != expected {
      return Some(Mismatch { step, action, actual, expected });
    }
  }
  None
}

fn load(json: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(json).expect("decode ask_watch traces")
}

#[test]
fn ask_watch_runs_replay_on_interpreter() {
  let traces = load(include_str!("ask_watch_traces.json"));
  assert_eq!(traces.len(), 11);
  for (run, rows) in &traces {
    assert_eq!(mismatch(rows), None, "{run}");
  }
}

#[test]
fn ask_watch_rejects_keep_watch_name_in_ask_mutant() {
  let traces = load(include_str!("ask_watch_keep_watch_name_in_ask_traces.json"));
  let diff =
    mismatch(&traces["askTargetTerminationNamesAskStageTest"]).expect("the Watch name inside ask must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.fail_name), (3, Action::HandleTermination, NAME_ASK));
  assert_eq!(diff.expected, Observed { fail_name: NAME_WATCH, ..diff.actual });
}

#[test]
fn ask_watch_rejects_name_watch_as_ask_mutant() {
  let traces = load(include_str!("ask_watch_name_watch_as_ask_traces.json"));
  let diff = mismatch(&traces["watchPassesThroughUntilTerminationTest"]).expect("the ask() name on Watch must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.fail_name), (8, Action::HandleTermination, NAME_WATCH));
  assert_eq!(diff.expected, Observed { fail_name: NAME_ASK, ..diff.actual });
}

#[test]
fn ask_watch_rejects_wrong_type_skips_under_stop_mutant() {
  let traces = load(include_str!("ask_watch_wrong_type_skips_under_stop_traces.json"));
  let diff =
    mismatch(&traces["wrongReplyTypeFailsUnderStopTest"]).expect("skipping a wrong type under Stop must diverge");
  assert_eq!(
    (diff.step, diff.action, diff.actual.phase, diff.actual.fail_cause),
    (3, Action::Reply(0, ReplyKind::WrongType), FAILED, CAUSE_CLASS_CAST)
  );
  assert_eq!(diff.expected, Observed { phase: RUNNING, fail_cause: CAUSE_NONE, ..diff.actual });
}
