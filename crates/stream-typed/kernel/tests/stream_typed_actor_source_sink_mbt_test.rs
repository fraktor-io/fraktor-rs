// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay typed source and sink contracts against the graph interpreter and live actors.

extern crate fraktor_actor;

mod actor_dsl {
  mod running_streams;
  mod system_actors;

  pub(super) use running_streams::{listener, Heard, RunningReplay};
  pub(super) use system_actors::system_actors;
}

mod dsl_graph {
  mod connect;

  pub(super) use connect::connect;
}

use std::{
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
  panic::{catch_unwind, AssertUnwindSafe},
  path::Path,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef, supervision::ActorError, Actor, ActorContext, ClassicActorSystemProvider,
    Props,
  },
  drop_one_by_one::DropOneByOne,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::{classic::ClassicActorRefOps, typed::TypedActorRefOps},
};
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy,
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  graph_ops::{GraphFragment, GraphStage},
  interpreter::GraphInterpreter,
  operators::OverflowStrategy,
  shape::{Inlet, InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::{GraphSourceProbe, InterpreterTestEvent};
use fraktor_stream_typed_kernel::{actor_sink::ActorSink, actor_source::ActorSource};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::TestInbox, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};

use actor_dsl::{listener, system_actors, Heard, RunningReplay};
use dsl_graph::connect;

const SPEC: &str = "specs/interface/stream_typed_actor_source_sink_contract.qnt";

const LIMIT: usize = 100_000;
const IN0: InletId = InletId::new(0);
const OUT0: OutletId = OutletId::new(0);
fn dilated(d: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(d)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Endpoint {
  Direct,
  DirectWithoutClassic,
  AckSink,
  AckSinkWithoutClassic,
  Buffered,
  AckSource,
  AckSourceWithoutClassic,
  InvalidOverflow,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  New,
  Running,
  Waiting,
  Draining,
  Completed,
  Failed,
  Cancelled,
  Rejected,
  Abrupt,
}

/// Who sent the last message that the target of a sink, or the one that a source acknowledges to, has received.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Sender {
  #[default]
  Unheard,
  Nobody,
  StageActor,
}

impl Sender {
  /// Tells the sender that `ctx` names from nobody and from `stage`, the actor that the message itself names.
  fn of(ctx: &ActorContext<'_>, stage: Option<&ClassicActorRef>) -> Self {
    let sender = ctx.sender();
    if Some(&sender) == stage {
      return Self::StageActor;
    }
    assert_eq!(sender, ctx.system().dead_letters(), "another actor sends the message");
    Self::Nobody
  }

  /// Tells `from`, which sent an acknowledgement, from `stage`, the actor of the source.
  fn of_ack(from: Option<&ClassicActorRef>, stage: &ClassicActorRef) -> Self {
    from.map_or(Self::Nobody, |from| {
      assert_eq!(from, stage, "another actor sends the acknowledgement");
      Self::StageActor
    })
  }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Snapshot {
  endpoint: Endpoint,
  phase: Phase,
  pending: usize,
  delivered: usize,
  terminal_count: usize,
  source_actor_alive: bool,
  initialized: bool,
  target_alive: bool,
  credits: usize,
  offered: usize,
  intermediaries: usize,
  sender: Sender,
  #[serde(skip)]
  progress: Option<Rc<RefCell<Progress>>>,
}

#[derive(Default, Debug)]
struct Progress {
  steps: usize,
  action: String,
  difference: Option<String>,
}

impl PartialEq for Snapshot {
  fn eq(&self, actual: &Self) -> bool {
    let expected = serde_json::to_value(self).expect("model state");
    let observed = serde_json::to_value(actual).expect("actor observations");
    for (field, value) in expected.as_object().expect("record") {
      if observed[field] != *value {
        let mut p = actual.progress.as_ref().expect("driver state").borrow_mut();
        p.difference =
          Some(format!("step {} {}.{field}: expected {value}, got {}", p.steps - 1, p.action, observed[field]));
        return false;
      }
    }
    true
  }
}
#[derive(Clone)]
struct DropTok(Arc<AtomicBool>, Arc<AtomicUsize>);
impl Drop for DropTok {
  fn drop(&mut self) {
    if !self.0.load(Ordering::Acquire) {
      self.1.fetch_add(1, Ordering::AcqRel);
    }
  }
}
#[derive(Clone)]
enum SrcMsg {
  Data(Arc<DropTok>),
  Drain,
  Immediate,
  Fail(String),
}
#[derive(PartialEq, Eq)]
enum SrcEv {
  Next,
  Complete,
  Error,
}
#[derive(Debug, Clone)]
enum SnkMsg {
  Init(ActorRef<String>),
  Elem(ActorRef<String>, ()),
  Plain,
  Complete,
  Failed,
  Abrupt,
  Stop,
}
struct Down(Arc<Mutex<VecDeque<SrcEv>>>);
impl InHandler for Down {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let SrcMsg::Data(t) = cx.grab::<SrcMsg>(IN0)? {
      t.0.store(true, Ordering::Release);
    }
    self.0.lock().expect("ev").push_back(SrcEv::Next);
    Ok(())
  }
  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("ev").push_back(SrcEv::Complete);
    Ok(())
  }
  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("ev").push_back(SrcEv::Error);
    Ok(())
  }
}
impl GraphStage for Down {
  type Shape = Inlet<SrcMsg>;
  type Mat = NotUsed;
  fn inlet_count(&self) -> usize {
    1
  }
  fn outlet_count(&self) -> usize {
    0
  }
  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }
  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut down = StageLogic::new(in_connections, out_connections);
    down.set_in_handler(0, Box::new(Self(self.0.clone())));
    Ok((down, NotUsed))
  }
}
fn pump(sup: &StreamSupervisor, i: &mut GraphInterpreter) {
  while {
    sup.system().run_until_idle();
    i.run_async_inputs(usize::MAX, LIMIT) > 0 || i.execute(LIMIT) > 0
  } {}
}
fn wait_until<T>(mut f: impl FnMut() -> Option<T>) -> T {
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  loop {
    if let Some(v) = f() {
      return v;
    }
    assert!(Instant::now() < deadline, "mbt wait timed out");
    thread::sleep(dilated(Duration::from_millis(2)));
  }
}
fn wait_async(sup: &StreamSupervisor, i: &mut GraphInterpreter) {
  wait_until(|| {
    (sup.system().run_until_idle(), i.run_async_inputs(usize::MAX, LIMIT) > 0 || i.execute(LIMIT) > 0)
      .1
      .then(|| pump(sup, i))
  });
}
fn run_graph<T: Send + 'static, A: Send + 'static, B: Send + 'static>(
  sup: &StreamSupervisor,
  source: &Source<T, A>,
  sink: &Sink<T, B>,
) -> (GraphInterpreter, A, B) {
  let (mut i, a, b) = connect(sup, source, sink).expect("the graph materializes");
  i.init();
  i.execute(LIMIT);
  pump(sup, &mut i);
  (i, a, b)
}
fn upstream<T: Send + 'static>(log: &UpLog) -> Source<T> {
  Source::from_graph(GraphFragment::from_stage(GraphSourceProbe::new("up", log.clone())))
}
type EvQueue = Arc<Mutex<VecDeque<SrcEv>>>;
type UpLog = Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>;
type SrcRt = (GraphInterpreter, ActorRef<SrcMsg>, EvQueue, Option<Heard<String>>);

#[derive(Default)]
struct SinkObs {
  initialized: bool,
  delivered: usize,
  terminals: usize,
  acknowledgements: usize,
  sender: Sender,
  /// The stage, which the messages of an acknowledging sink name.
  stage: Option<ClassicActorRef>,
}

/// Makes the init function of an acknowledging sink. One that fails hands nothing to the target, so it notes the
/// stage that it was called with.
fn init_message(fails: bool, obs: Arc<Mutex<SinkObs>>) -> impl Fn(ActorRef<String>) -> SnkMsg + Send + Sync {
  move |acks| {
    if fails {
      obs.lock().expect("observations").stage = Some(acks.to_classic().expect("the stage is a classic actor"));
      panic!("no init message");
    }
    SnkMsg::Init(acks)
  }
}

/// The target of a sink: a classic actor, which sees the sender of each message.
struct SinkTarget {
  auto_ack: Arc<AtomicBool>,
  obs: Arc<Mutex<SinkObs>>,
  seen: ActorRef<SnkMsg>,
}

impl Actor for SinkTarget {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, msg: Message) -> Result<(), ActorError> {
    let msg = msg.downcast_ref::<SnkMsg>().cloned().expect("a message of the protocol");
    if matches!(msg, SnkMsg::Stop) {
      let me = ctx.self_ref();
      ctx.stop(&me);
      return Ok(());
    }
    let mut o = self.obs.lock().expect("observations");
    if let SnkMsg::Init(acks) | SnkMsg::Elem(acks, ()) = &msg {
      o.stage = Some(acks.to_classic().expect("the stage is a classic actor"));
    }
    o.sender = Sender::of(ctx, o.stage.as_ref());
    match &msg {
      | SnkMsg::Init(_) => o.initialized = true,
      | SnkMsg::Elem(acks, ()) => {
        o.delivered += 1;
        if self.auto_ack.swap(false, Ordering::AcqRel) {
          o.acknowledgements += 1;
          acks.tell("ACK".into());
        }
      },
      | SnkMsg::Plain => o.delivered += 1,
      // `Stop` has returned above.
      | SnkMsg::Complete | SnkMsg::Failed | SnkMsg::Abrupt | SnkMsg::Stop => o.terminals += 1,
    }
    drop(o);
    self.seen.tell(msg);
    Ok(())
  }
}

struct SnkRt {
  interp: GraphInterpreter,
  up_log: UpLog,
  target: ActorRef<SnkMsg>,
  probe: TestProbe<SnkMsg>,
  auto_ack: Arc<AtomicBool>,
  ack_ref: Option<ActorRef<String>>,
  failures: Arc<AtomicUsize>,
  obs: Arc<Mutex<SinkObs>>,
}

struct Harness {
  kit: ActorTestKit,
  sup: StreamSupervisor,
  endpoint: Endpoint,
  phase: Phase,
  offered: usize,
  emitted: usize,
  dropped: Arc<AtomicUsize>,
  src: Option<SrcRt>,
  snk: Option<SnkRt>,
  /// Who sent the last acknowledgement of a source.
  ack_sender: Sender,
  /// What a target without a classic reference has received.
  refused: usize,
  /// The system actors right before the stream runs.
  before: Option<BTreeSet<String>>,
}

impl Drop for Harness {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

impl Harness {
  fn new(endpoint: Endpoint) -> Self {
    let kit = ActorTestKit::new("TypedSourceSink");
    let sup = StreamSupervisor::start(kit.system().classic_system()).expect("supervisor");
    let mut h = Self {
      kit,
      sup,
      endpoint,
      phase: Phase::New,
      offered: 0,
      emitted: 0,
      dropped: Arc::default(),
      src: None,
      snk: None,
      ack_sender: Sender::Unheard,
      refused: 0,
      before: None,
    };
    if endpoint == Endpoint::Direct {
      h.mount_sink(false, false);
      h.phase = Phase::Running;
    }
    h
  }

  fn mount_sink(&mut self, bp: bool, init_fails: bool) {
    let probe = self.kit.create_test_probe::<SnkMsg>();
    let p_ref = probe.actor_ref().clone();
    let auto_ack = Arc::new(AtomicBool::new(false));
    let obs = Arc::new(Mutex::new(SinkObs::default()));
    let (auto, seen) = (auto_ack.clone(), obs.clone());
    let props =
      Props::new(move || SinkTarget { auto_ack: Arc::clone(&auto), obs: Arc::clone(&seen), seen: p_ref.clone() });
    let target = self.spawn(props, "sinkTarget").to_typed::<SnkMsg>();
    self.before = Some(self.system_actors());
    let failures = Arc::new(AtomicUsize::new(0));
    let calls = failures.clone();
    let failed = move |e: StreamError| {
      calls.fetch_add(1, Ordering::AcqRel);
      if e.downcast_ref::<AbruptStageTerminationError>().is_some() {
        SnkMsg::Abrupt
      } else {
        assert_eq!(e.to_string(), "boom");
        SnkMsg::Failed
      }
    };
    let up_log = UpLog::default();
    let (interp, NotUsed, NotUsed) = if bp {
      let sink = ActorSink::actor_ref_with_backpressure(
        target.clone(),
        SnkMsg::Elem,
        init_message(init_fails, obs.clone()),
        Some("ACK".into()),
        SnkMsg::Complete,
        failed,
      );
      run_graph(&self.sup, &upstream(&up_log), &sink)
    } else {
      run_graph(&self.sup, &upstream(&up_log), &ActorSink::actor_ref(target.clone(), SnkMsg::Complete, failed))
    };
    self.snk = Some(SnkRt { interp, up_log, target, probe, auto_ack, ack_ref: None, failures, obs });
  }

  fn spawn(&self, props: Props, name: &str) -> ClassicActorRef {
    self.sup.system().system_actor_of(props, name).expect("a target")
  }

  fn system_actors(&self) -> BTreeSet<String> {
    system_actors(self.kit.system().classic_system())
  }

  /// Builds a stream on a real typed reference that no classic actor is behind.
  fn build_without_classic(&mut self) {
    let sinks = TestInbox::<SnkMsg>::new();
    let acks = TestInbox::<String>::new();
    let failed = |_| SnkMsg::Failed;
    let built = catch_unwind(AssertUnwindSafe(|| match self.endpoint {
      | Endpoint::DirectWithoutClassic => {
        drop(ActorSink::actor_ref(sinks.actor_ref().clone(), SnkMsg::Complete, failed));
      },
      | Endpoint::AckSinkWithoutClassic => drop(ActorSink::actor_ref_with_backpressure::<(), SnkMsg, String>(
        sinks.actor_ref().clone(),
        SnkMsg::Elem,
        SnkMsg::Init,
        Some("ACK".into()),
        SnkMsg::Complete,
        failed,
      )),
      | Endpoint::AckSourceWithoutClassic => drop(ActorSource::actor_ref_with_backpressure::<SrcMsg, String>(
        acks.actor_ref().clone(),
        "ACK".into(),
        |_| None,
        |_| None,
      )),
      | other => panic!("{other:?} has a classic target"),
    }));
    self.phase = built.map_or_else(
      |payload| {
        let refusal = StreamError::from_panic_payload(payload).to_string();
        assert!(refusal.starts_with("Only adapted classic ActorRefs permissible"), "{refusal}");
        Phase::Rejected
      },
      |()| Phase::Running,
    );
    self.refused = sinks.receive_all().len() + acks.receive_all().len();
  }

  fn next_snk(&mut self) -> SnkMsg {
    let rt = self.snk.as_mut().expect("snk");
    pump(&self.sup, &mut rt.interp);
    rt.probe.receive_message()
  }

  fn observe(&self, progress: Rc<RefCell<Progress>>) -> Snapshot {
    let mut s = Snapshot {
      endpoint: self.endpoint,
      phase: self.phase,
      offered: self.offered,
      delivered: self.emitted,
      pending: self.offered.saturating_sub(self.emitted + self.dropped.load(Ordering::Acquire)),
      terminal_count: 0,
      initialized: false,
      target_alive: true,
      credits: 0,
      source_actor_alive: self.src.as_ref().is_some_and(|r| !r.1.to_classic().expect("source").is_terminated()),
      intermediaries: self.before.as_ref().map_or(0, |before| self.system_actors().difference(before).count()),
      sender: self.ack_sender,
      progress: Some(progress),
    };
    if let Some(rt) = &self.snk {
      let o = rt.obs.lock().expect("observations");
      s.initialized = o.initialized;
      s.delivered = o.delivered;
      s.credits = o.acknowledgements;
      s.pending = self.offered.saturating_sub(o.delivered);
      s.sender = o.sender;
      s.target_alive = !rt.target.to_classic().expect("target").is_terminated();
      // A dead recipient cannot acknowledge delivery. Observe the failure adapter instead.
      s.terminal_count = if s.target_alive { o.terminals } else { rt.failures.load(Ordering::Acquire) };
    }
    s.delivered += self.refused;
    s
  }

  fn drive(&mut self, action: &str) {
    match action {
      | "Create" => self.src_create(),
      | "Refuse" => self.build_without_classic(),
      | "InitSink" => {
        self.mount_sink(true, false);
        let SnkMsg::Init(ack) = self.next_snk() else { panic!("Init") };
        self.snk.as_mut().expect("sink").ack_ref = Some(ack);
        self.phase = Phase::Waiting;
      },
      | "InitFails" => {
        self.mount_sink(true, true);
        self.receive_terminal();
      },
      | "Idle" => {},
      | _ if self.src.is_some() => self.source_step(action),
      | _ => self.sink_step(action),
    }
  }

  fn source_step(&mut self, action: &str) {
    let rt = self.src.as_mut().expect("source");
    match action {
      | "Emit" => {
        rt.0.with_stage_context(1, |cx| cx.pull(IN0).expect("pull"));
        pump(&self.sup, &mut rt.0);
        assert!(rt.2.lock().expect("events").pop_front() == Some(SrcEv::Next));
        if let Some(acks) = &rt.3 {
          let (message, from) = acks.recv_timeout(dilated(Duration::from_secs(3))).expect("an acknowledgement");
          assert_eq!(message, "ACK");
          self.ack_sender = Sender::of_ack(from.as_ref(), &rt.1.to_classic().expect("source"));
        }
        self.emitted += 1;
      },
      | "Cancel" => {
        rt.0.with_stage_context(1, |cx| cx.cancel(IN0, None));
        pump(&self.sup, &mut rt.0);
        self.phase = Phase::Cancelled;
      },
      | _ => {
        let msg = match action {
          | "Enqueue" | "BeforeAck" => {
            self.offered += usize::from(action == "Enqueue");
            SrcMsg::Data(Arc::new(DropTok(Arc::new(AtomicBool::new(action == "BeforeAck")), self.dropped.clone())))
          },
          | "Drain" => {
            self.phase = Phase::Draining;
            SrcMsg::Drain
          },
          | "Immediate" => SrcMsg::Immediate,
          | "FailSource" => SrcMsg::Fail("boom".into()),
          | _ => panic!("unexpected {action}"),
        };
        rt.1.tell(msg);
        wait_async(&self.sup, &mut rt.0);
      },
    }
    let mut events = rt.2.lock().expect("events");
    match events.pop_front() {
      | Some(SrcEv::Complete) => self.phase = Phase::Completed,
      | Some(SrcEv::Error) => self.phase = Phase::Failed,
      | Some(SrcEv::Next) => panic!("output without demand"),
      | None => {},
    }
    assert!(events.is_empty(), "duplicate output");
  }

  fn src_create(&mut self) {
    let fail = |m: &SrcMsg| if let SrcMsg::Fail(t) = m { Some(StreamError::from_message(t.clone())) } else { None };
    let (source, ack) = if self.endpoint != Endpoint::AckSource {
      let ov = if self.endpoint == Endpoint::InvalidOverflow {
        OverflowStrategy::Backpressure
      } else {
        OverflowStrategy::DropBuffer
      };
      let Ok(s) = catch_unwind(|| ActorSource::actor_ref::<SrcMsg>(|m| matches!(m, SrcMsg::Drain), fail, 2, ov)) else {
        self.phase = Phase::Rejected;
        return;
      };
      (s, None)
    } else {
      let (ack_to, acks) = listener::<String>(self.kit.system().classic_system(), "acks");
      let s = ActorSource::actor_ref_with_backpressure::<SrcMsg, String>(
        ack_to,
        "ACK".into(),
        |m| match m {
          | SrcMsg::Drain => Some(CompletionStrategy::Draining),
          | SrcMsg::Immediate => Some(CompletionStrategy::Immediately),
          | _ => None,
        },
        fail,
      );
      (s, Some(acks))
    };
    self.before = Some(self.system_actors());
    let events = EvQueue::default();
    let sink = Sink::from_graph(GraphFragment::from_stage(Down(events.clone())));
    let (interp, actor, NotUsed) = run_graph(&self.sup, &source, &sink);
    self.src = Some((interp, actor, events, ack));
    self.phase = Phase::Running;
  }

  fn sink_step(&mut self, action: &str) {
    let rt = self.snk.as_mut().expect("sink");
    match action {
      | "Buffer" | "Send" | "Reentrant" => {
        self.offered += 1;
        rt.auto_ack.store(action == "Reentrant", Ordering::Release);
        rt.interp.with_stage_context(0, |cx| {
          if self.endpoint == Endpoint::Direct {
            cx.push(OUT0, SnkMsg::Plain).expect("plain");
          } else {
            cx.push(OUT0, ()).expect("acknowledged");
          }
        });
        pump(&self.sup, &mut rt.interp);
        if action != "Buffer" {
          self.receive_element(action == "Reentrant");
        }
      },
      | "Ack" => {
        let buffered = self.offered > rt.obs.lock().expect("observations").delivered;
        rt.obs.lock().expect("observations").acknowledgements += 1;
        rt.ack_ref.take().expect("reply address").tell("ACK".into());
        wait_async(&self.sup, &mut rt.interp);
        if buffered {
          self.receive_element(false);
        } else if self.phase == Phase::Draining {
          self.receive_terminal();
        } else {
          self.phase = Phase::Running;
        }
      },
      | "TargetStops" => {
        rt.target.tell(SnkMsg::Stop);
        wait_until(|| {
          pump(&self.sup, &mut rt.interp);
          rt.up_log.lock().expect("log").iter().any(|e| matches!(e, InterpreterTestEvent::Cancel { .. })).then_some(())
        });
        self.phase = Phase::Cancelled;
      },
      | _ => self.end_sink(action),
    }
  }

  fn receive_element(&mut self, immediate: bool) {
    match self.next_snk() {
      | SnkMsg::Plain if self.endpoint == Endpoint::Direct => {},
      | SnkMsg::Elem(ack, ()) => {
        let rt = self.snk.as_mut().expect("sink");
        if immediate {
          pump(&self.sup, &mut rt.interp);
          self.phase = Phase::Running;
        } else {
          rt.ack_ref = Some(ack);
          if self.phase != Phase::Draining {
            self.phase = Phase::Waiting;
          }
        }
      },
      | msg => panic!("expected element, received {msg:?}"),
    }
  }

  fn end_sink(&mut self, action: &str) {
    let rt = self.snk.as_mut().expect("sink");
    match action {
      | "Defer" | "Complete" => {
        rt.interp.with_stage_context(0, |cx| cx.complete(OUT0));
      },
      | "Fail" => {
        rt.interp.with_stage_context(0, |cx| cx.fail(OUT0, StreamError::from_message("boom")));
      },
      | "Shutdown" => rt.interp.try_abort(StreamError::from_message("shutdown")),
      | _ => panic!("unexpected action {action}"),
    }
    pump(&self.sup, &mut rt.interp);
    if action == "Defer" {
      assert!(!rt.interp.is_completed(), "buffered element lost");
      self.phase = Phase::Draining;
    } else {
      self.receive_terminal();
    }
  }

  fn receive_terminal(&mut self) {
    self.phase = match self.next_snk() {
      | SnkMsg::Complete => Phase::Completed,
      | SnkMsg::Failed => Phase::Failed,
      | SnkMsg::Abrupt => Phase::Abrupt,
      | msg => panic!("expected terminal, received {msg:?}"),
    };
    let rt = self.snk.as_mut().expect("sink");
    rt.interp.finish();
    pump(&self.sup, &mut rt.interp);
    rt.probe.expect_no_message_within(dilated(Duration::from_millis(20)));
  }
}

struct Replay {
  harness: Option<Harness>,
  progress: Rc<RefCell<Progress>>,
}

impl ReplayDriver for Replay {
  type State = Snapshot;
  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }
  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut p = self.progress.borrow_mut();
    p.steps += 1;
    p.action = step.action_taken().into();
    if p.action == "Start" {
      let endpoint = Endpoint::deserialize(step.nondet_pick("endpoint").expect("endpoint").clone())?;
      self.harness = Some(Harness::new(endpoint));
    } else {
      self.harness.as_mut().expect("start").drive(&p.action);
    }
    Ok(())
  }
  fn observe_state(&self) -> QuintResult<Snapshot> {
    Ok(self.harness.as_ref().expect("start").observe(self.progress.clone()))
  }
}

impl Driver for Replay {
  type State = Snapshot;
  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }
  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Snapshot {
  fn from_driver(driver: &Replay) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn replay(mode: ReplayMode, run: &str) -> Result<usize, String> {
  let progress = Rc::new(RefCell::new(Progress::default()));
  let driver = Replay { harness: None, progress: progress.clone() };
  let result = match mode {
    | ReplayMode::Cache => ItfRunner::replay_entry(
      Path::new(env!("CARGO_MANIFEST_DIR")),
      &format!("stream_typed_actor_source_sink_contract/{run}"),
      driver,
    ),
    | ReplayMode::Live => {
      let config = TestRunner {
        test_name: run.into(),
        gen_config: TestConfig {
          spec: SPEC.into(),
          main: None,
          test: run.into(),
          max_samples: Some(1),
          seed: "0x2790".into(),
        },
      };
      run_test(driver, config)
    },
  };
  outcome(run, result, &progress)
}

/// Returns the number of steps, or the first difference between the contract and the actors.
fn outcome(run: &str, result: QuintResult, progress: &RefCell<Progress>) -> Result<usize, String> {
  let p = progress.borrow();
  match (result, &p.difference) {
    | (Ok(()), None) => Ok(p.steps),
    | (Err(_), Some(difference)) => Err(difference.clone()),
    | (other, _) => panic!("{run} stopped without a state comparison: {other:?}"),
  }
}

fn replays_all_positive_traces(mode: ReplayMode) {
  let runs = [
    ("actorSourceDrainAndAckTest", 7),
    ("actorSourceBackpressureSendBeforeAckFailsTest", 4),
    ("actorSourceImmediateCompletionAndRejectOverflowTest", 4),
    ("actorSourceFailAndCancelDropTest", 5),
    ("actorSourceRejectBackpressureOverflowTest", 2),
    ("actorSourceAckTest", 5),
    ("actorSourceCancelTest", 4),
    ("actorSinkNoBackpressureAcceptsDirectlyTest", 4),
    ("actorSinkBufferedElementDefersCompletionTest", 6),
    ("actorSinkBackpressureProtocolTest", 7),
    ("actorSinkTargetTerminationTest", 3),
    ("actorSinkFailTest", 3),
    ("actorSinkInitFailureTest", 2),
    ("actorSinkDirectTargetTerminationTest", 2),
    ("actorSinkAbruptTest", 3),
    ("actorSinkRefusesTargetWithoutClassicTest", 2),
    ("actorAckSinkRefusesTargetWithoutClassicTest", 2),
    ("actorAckSourceRefusesTargetWithoutClassicTest", 2),
  ];
  for (run, states) in runs {
    assert_eq!(replay(mode, run), Ok(states), "{run}");
  }
}

fn rejects_each_mutant(mode: ReplayMode) {
  let mutants = [
    ("bugSourceLeakActorAfterCancelTest", "step 3 Cancel.sourceActorAlive: expected true, got false"),
    ("bugSourceAddsIntermediaryTest", "step 1 Create.intermediaries: expected 1, got 0"),
    ("bugSinkSendBeforeInitOrAckTest", "step 1 InitSink.delivered: expected 1, got 0"),
    ("bugSinkDoubleTerminalMessageTest", "step 1 Complete.terminalCount: expected 2, got 1"),
    (
      "bugSinkIgnoreTargetTerminationTest",
      r#"step 1 TargetStops.phase: expected {"tag":"Running"}, got {"tag":"Cancelled"}"#,
    ),
    ("bugReentrantDoubleSendTest", "step 3 Reentrant.delivered: expected 2, got 1"),
    ("bugSinkAddsIntermediaryTest", "step 1 InitSink.intermediaries: expected 1, got 0"),
    ("bugSinkMissingAbruptTest", "step 1 Shutdown.terminalCount: expected 0, got 1"),
    ("bugSinkHidesStageTest", r#"step 1 InitSink.sender: expected {"tag":"Nobody"}, got {"tag":"StageActor"}"#),
    (
      "bugSinkLosesStageAfterFailedInitTest",
      r#"step 1 InitFails.sender: expected {"tag":"Nobody"}, got {"tag":"StageActor"}"#,
    ),
    ("bugSourceAckNamesStageTest", r#"step 3 Emit.sender: expected {"tag":"StageActor"}, got {"tag":"Nobody"}"#),
    (
      "bugSinkAcceptsTargetWithoutClassicTest",
      r#"step 1 Refuse.phase: expected {"tag":"Running"}, got {"tag":"Rejected"}"#,
    ),
    (
      "bugAckSinkAcceptsTargetWithoutClassicTest",
      r#"step 1 Refuse.phase: expected {"tag":"Running"}, got {"tag":"Rejected"}"#,
    ),
    (
      "bugAckSourceAcceptsTargetWithoutClassicTest",
      r#"step 1 Refuse.phase: expected {"tag":"Running"}, got {"tag":"Rejected"}"#,
    ),
  ];
  for (run, divergence) in mutants {
    assert_eq!(replay(mode, run), Err(divergence.to_owned()), "{run}");
  }
}

fn mode() -> ReplayMode {
  ReplayMode::from_env().expect("replay mode")
}

#[test]
#[ignore = "run with the Quint replay suite"]
fn stream_typed_actor_source_sink_replays_all_positive_traces() {
  replays_all_positive_traces(mode());
}

#[test]
#[ignore = "run with the Quint replay suite"]
fn stream_typed_actor_source_sink_rejects_each_mutant() {
  rejects_each_mutant(mode());
}

#[test]
fn stream_typed_actor_source_sink_replays_the_cached_traces() {
  replays_all_positive_traces(ReplayMode::Cache);
}

#[test]
fn stream_typed_actor_source_sink_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

/// Replays `run` on the threads of a system that nobody drives.
fn replay_running(run: &str) -> Result<usize, String> {
  let progress = Rc::new(RefCell::new(Progress::default()));
  let entry = format!("stream_typed_actor_source_sink_contract/{run}");
  let driver = RunningReplay::new(progress.clone());
  let result = ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver);
  outcome(run, result, &progress)
}

#[test]
fn stream_typed_actor_source_sink_follows_the_cached_traces_on_its_own_threads() {
  let runs = [
    ("actorSinkBackpressureProtocolTest", 7),
    ("actorSinkBufferedElementDefersCompletionTest", 6),
    ("actorSinkTargetTerminationTest", 3),
    ("actorSinkNoBackpressureAcceptsDirectlyTest", 4),
    ("actorSinkFailTest", 3),
    ("actorSinkInitFailureTest", 2),
    ("actorSinkDirectTargetTerminationTest", 2),
    ("actorSourceAckTest", 5),
    ("actorSourceBackpressureSendBeforeAckFailsTest", 4),
    ("actorSourceCancelTest", 4),
  ];
  for (run, states) in runs {
    assert_eq!(replay_running(run), Ok(states), "{run}");
  }
}

#[test]
fn stream_typed_actor_source_sink_rejects_the_cached_mutants_on_its_own_threads() {
  let mutants = [
    ("bugSourceAddsIntermediaryTest", "step 1 Create.intermediaries: expected 1, got 0"),
    ("bugSinkAddsIntermediaryTest", "step 1 InitSink.intermediaries: expected 1, got 0"),
    ("bugSinkHidesStageTest", r#"step 1 InitSink.sender: expected {"tag":"Nobody"}, got {"tag":"StageActor"}"#),
    (
      "bugSinkLosesStageAfterFailedInitTest",
      r#"step 1 InitFails.sender: expected {"tag":"Nobody"}, got {"tag":"StageActor"}"#,
    ),
    ("bugSourceAckNamesStageTest", r#"step 3 Emit.sender: expected {"tag":"StageActor"}, got {"tag":"Nobody"}"#),
    ("bugReentrantDoubleSendTest", "step 3 Reentrant.delivered: expected 2, got 1"),
    (
      "bugSinkIgnoreTargetTerminationTest",
      r#"step 1 TargetStops.phase: expected {"tag":"Running"}, got {"tag":"Cancelled"}"#,
    ),
  ];
  for (run, divergence) in mutants {
    assert_eq!(replay_running(run), Err(divergence.to_owned()), "{run}");
  }
}
