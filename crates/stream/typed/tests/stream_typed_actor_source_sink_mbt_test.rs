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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/stream_typed_actor_source_sink_contract.qnt` (#258).

extern crate fraktor_actor;

use std::{
  collections::{BTreeMap, VecDeque},
  panic::catch_unwind,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, ClassicActorSystemProvider},
  timing::timeout::Timeout,
};
use fraktor_actor_typed::{actor_ref::ActorRef, adapter::typed::TypedActorRefOps, behavior::Behaviors};
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy,
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{OverflowStrategy, SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};
use fraktor_stream_typed::{actor_sink::ActorSink, actor_source::ActorSource};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use serde::Deserialize;

const LIMIT: usize = 100_000;
const IN0: InletId = InletId::new(0);
const OUT0: OutletId = OutletId::new(0);
fn dilated(d: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(d)
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Snap {
  source_api_mode: String,
  source_overflow_config: String,
  source_state: String,
  source_buf_len: usize,
  source_awaiting_ack: bool,
  source_actor_alive: bool,
  source_bridge_alive: bool,
  source_dropped_on_cancel: usize,
  sink_api_mode: String,
  sink_state: String,
  sink_init_sent: bool,
  sink_pending_elem: bool,
  sink_completion_pending: bool,
  sink_sent_elems: usize,
  sink_terminal_sent_count: usize,
  sink_target_alive: bool,
  sink_bridge_alive: bool,
  sent_before_ack: bool,
  reentrant_double_send: bool,
}
impl Snap {
  fn diff_fields(&self, expected: &Self) -> Vec<&'static str> {
    let checks: [(&'static str, bool); 19] = [
      ("sourceApiMode", self.source_api_mode != expected.source_api_mode),
      ("sourceOverflowConfig", self.source_overflow_config != expected.source_overflow_config),
      ("sourceState", self.source_state != expected.source_state),
      ("sourceBufLen", self.source_buf_len != expected.source_buf_len),
      ("sourceAwaitingAck", self.source_awaiting_ack != expected.source_awaiting_ack),
      ("sourceActorAlive", self.source_actor_alive != expected.source_actor_alive),
      ("sourceBridgeAlive", self.source_bridge_alive != expected.source_bridge_alive),
      ("sourceDroppedOnCancel", self.source_dropped_on_cancel != expected.source_dropped_on_cancel),
      ("sinkApiMode", self.sink_api_mode != expected.sink_api_mode),
      ("sinkState", self.sink_state != expected.sink_state),
      ("sinkInitSent", self.sink_init_sent != expected.sink_init_sent),
      ("sinkPendingElem", self.sink_pending_elem != expected.sink_pending_elem),
      ("sinkCompletionPending", self.sink_completion_pending != expected.sink_completion_pending),
      ("sinkSentElems", self.sink_sent_elems != expected.sink_sent_elems),
      ("sinkTerminalSentCount", self.sink_terminal_sent_count != expected.sink_terminal_sent_count),
      ("sinkTargetAlive", self.sink_target_alive != expected.sink_target_alive),
      ("sinkBridgeAlive", self.sink_bridge_alive != expected.sink_bridge_alive),
      ("sentBeforeAck", self.sent_before_ack != expected.sent_before_ack),
      ("reentrantDoubleSend", self.reentrant_double_send != expected.reentrant_double_send),
    ];
    checks.into_iter().filter_map(|(field, differs)| differs.then_some(field)).collect()
  }
}
#[derive(Debug, Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Snap,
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
fn run_graph(sup: &StreamSupervisor, s0: StageLogic, s1: StageLogic) -> GraphInterpreter {
  let mut i =
    GraphInterpreter::new(vec![s0, s1], vec![Connection::new(Some((0, 0)), Some((1, 0)))]).with_supervisor(sup.clone());
  i.init();
  i.execute(LIMIT);
  pump(sup, &mut i);
  i
}
fn resolve_bridge(kit: &ActorTestKit, sup: &StreamSupervisor) -> ClassicActorRef {
  let t = dilated(Duration::from_secs(3));
  let selection = kit.system().classic_system().actor_selection_from_string("/system/StreamTypedDelivery-*");
  let resolved = selection.resolve_one(Timeout::new(t));
  sup.system().run_until_idle();
  resolved.try_await_result(t).expect("delivery bridge alive")
}
fn await_bridge_stopped(sup: &StreamSupervisor, i: &mut GraphInterpreter, bridge: Option<&ClassicActorRef>) {
  let Some(bridge) = bridge else {
    return;
  };
  wait_until(|| {
    pump(sup, i);
    bridge.is_terminated().then_some(())
  });
}
type EvQueue = Arc<Mutex<VecDeque<SrcEv>>>;
type UpLog = Arc<Mutex<Vec<InterpreterTestEvent>>>;
type SrcRt = (GraphInterpreter, ActorRef<SrcMsg>, EvQueue, Option<TestProbe<String>>, Option<ClassicActorRef>);
#[derive(Default)]
struct SinkObs {
  backpressure: bool,
  init_sent: bool,
  awaiting_ack: bool,
  in_reentrant_ack: bool,
  pushed_elems: usize,
  sent_elems: usize,
  terminal_sent_count: usize,
  sent_before_ack: bool,
  reentrant_double_send: bool,
}
struct SnkRt {
  interp: GraphInterpreter,
  up_log: UpLog,
  target: ActorRef<SnkMsg>,
  probe: TestProbe<SnkMsg>,
  auto_ack: Arc<AtomicBool>,
  ack_ref: Option<ActorRef<String>>,
  bridge: Option<ClassicActorRef>,
  obs: Arc<Mutex<SinkObs>>,
}
struct Harness {
  kit: ActorTestKit,
  sup: StreamSupervisor,
  snap: Snap,
  enq: usize,
  emit: usize,
  dropped: Arc<AtomicUsize>,
  src: Option<SrcRt>,
  snk: Option<SnkRt>,
}
impl Harness {
  fn new(name: &str, init: &Snap) -> Self {
    let kit = ActorTestKit::new(name);
    let sup = StreamSupervisor::start(kit.system().classic_system()).expect("sup");
    let mut h = Self { kit, sup, snap: init.clone(), enq: 0, emit: 0, dropped: Arc::default(), src: None, snk: None };
    if init.sink_api_mode == "actor_ref" {
      h.mount_sink(false);
    }
    h
  }
  fn mount_sink(&mut self, bp: bool) {
    let probe = self.kit.create_test_probe::<SnkMsg>();
    let (p_ref, auto_ack) = (probe.actor_ref().clone(), Arc::new(AtomicBool::new(false)));
    let obs = Arc::new(Mutex::new(SinkObs { backpressure: bp, ..Default::default() }));
    let (a_cb, obs_cb) = (Arc::clone(&auto_ack), Arc::clone(&obs));
    let target = self.kit.spawn(Behaviors::receive_message(move |msg: SnkMsg| {
      if matches!(msg, SnkMsg::Stop) {
        return Behaviors::stopped();
      }
      let mut reentrant_ack = None;
      {
        let mut o = obs_cb.lock().expect("obs");
        match &msg {
          | SnkMsg::Init(_) => {
            o.init_sent = true;
            o.awaiting_ack = true;
          },
          | SnkMsg::Elem(ack, ()) => {
            if o.backpressure && (!o.init_sent || o.awaiting_ack) {
              o.sent_before_ack = true;
            }
            if o.in_reentrant_ack || o.sent_elems >= o.pushed_elems {
              o.reentrant_double_send = true;
            }
            o.sent_elems += 1;
            if a_cb.swap(false, Ordering::AcqRel) {
              o.in_reentrant_ack = true;
              o.awaiting_ack = false;
              reentrant_ack = Some(ack.clone());
            } else if o.backpressure {
              o.awaiting_ack = true;
            }
          },
          | SnkMsg::Plain => o.sent_elems += 1,
          | SnkMsg::Complete | SnkMsg::Failed => o.terminal_sent_count += 1,
          | SnkMsg::Stop => {},
        }
      }
      if let Some(ack) = reentrant_ack {
        ack.tell("ACK".into());
        obs_cb.lock().expect("obs").in_reentrant_ack = false;
      }
      p_ref.tell(msg);
      Behaviors::same()
    }));
    let up_log = Arc::default();
    let up = GraphInterpreterSpecKit::upstream_probe("up", 0, Arc::clone(&up_log));
    let (env, attrs) = (MaterializationEnv::empty().with_supervisor(self.sup.clone()), Attributes::none());
    let cx = CreateContext::new(&attrs, &env);
    let (logic, NotUsed) = if bp {
      let s = ActorSink::actor_ref_with_backpressure(
        target.clone(),
        SnkMsg::Elem,
        SnkMsg::Init,
        Some("ACK".into()),
        SnkMsg::Complete,
        |_| SnkMsg::Failed,
      );
      s.create_logic_and_materialized_value(0, &cx).expect("bp")
    } else {
      ActorSink::actor_ref(target.clone(), SnkMsg::Complete, |_| SnkMsg::Failed)
        .create_logic_and_materialized_value(0, &cx)
        .expect("plain")
    };
    let interp = run_graph(&self.sup, up, logic);
    let bridge = resolve_bridge(&self.kit, &self.sup);
    self.snk = Some(SnkRt { interp, up_log, target, probe, auto_ack, ack_ref: None, bridge: Some(bridge), obs });
  }
  fn next_snk(&mut self) -> SnkMsg {
    let rt = self.snk.as_mut().expect("snk");
    pump(&self.sup, &mut rt.interp);
    rt.probe.receive_message_within(Duration::from_secs(3))
  }
  fn tell_src(&mut self, msg: SrcMsg, expect: Option<(SrcEv, &str)>) {
    let rt = self.src.as_mut().expect("src");
    rt.1.tell(msg);
    wait_async(&self.sup, &mut rt.0);
    if let Some((ev, st)) = expect {
      assert!(rt.2.lock().expect("ev").pop_front() == Some(ev));
      await_bridge_stopped(&self.sup, &mut rt.0, rt.4.as_ref());
      self.set_src(st);
    }
  }
  fn snk_push<T: Send + 'static>(&mut self, v: T) {
    let rt = self.snk.as_mut().expect("snk");
    rt.obs.lock().expect("obs").pushed_elems += 1;
    rt.interp.with_stage_context(0, |cx| cx.push(OUT0, v).expect("push"));
    pump(&self.sup, &mut rt.interp);
  }
  fn observe(&self) -> Snap {
    let dropped = self.dropped.load(Ordering::Acquire);
    let mut s = self.snap.clone();
    s.source_buf_len = self.enq.saturating_sub(self.emit).saturating_sub(dropped);
    s.source_dropped_on_cancel = dropped;
    s.source_actor_alive =
      self.src.as_ref().is_some_and(|rt| !rt.1.to_classic().expect("source classic ref").is_terminated());
    s.source_bridge_alive = self.src.as_ref().and_then(|rt| rt.4.as_ref()).is_some_and(|b| !b.is_terminated());
    s.sink_bridge_alive = self.snk.as_ref().and_then(|rt| rt.bridge.as_ref()).is_some_and(|b| !b.is_terminated());
    if let Some(snk) = &self.snk {
      let o = snk.obs.lock().expect("obs");
      s.sink_init_sent = o.init_sent;
      s.sink_sent_elems = o.sent_elems;
      s.sink_terminal_sent_count = o.terminal_sent_count;
      s.sent_before_ack = o.sent_before_ack;
      s.reentrant_double_send = o.reentrant_double_send;
    } else {
      s.sink_init_sent = false;
      s.sink_sent_elems = 0;
      s.sink_terminal_sent_count = 0;
      s.sent_before_ack = false;
      s.reentrant_double_send = false;
    }
    s
  }
  fn set_src(&mut self, st: &str) {
    self.snap.source_state = st.into();
    self.snap.source_awaiting_ack = false;
  }
  fn step(&mut self, action: &str) {
    match action {
      | a if a.starts_with("initWith(") => {},
      | "sourceCreateOrReject" => self.src_create(),
      | "sourceEnqueueBuffered" | "sourceEnqueueBackpressure" => {
        self.tell_src(SrcMsg::Data(Arc::new(DropTok(Arc::default(), Arc::clone(&self.dropped)))), None);
        self.enq += 1;
        self.snap.source_awaiting_ack |= action == "sourceEnqueueBackpressure";
      },
      | "sourceSendBeforeAckFails" => self.tell_src(
        SrcMsg::Data(Arc::new(DropTok(Arc::new(AtomicBool::new(true)), Arc::clone(&self.dropped)))),
        Some((SrcEv::Error, "failed")),
      ),
      | "sourceEmitAndAck" => {
        let rt = self.src.as_mut().expect("src");
        rt.0.with_stage_context(1, |cx| cx.pull(IN0).expect("pull"));
        pump(&self.sup, &mut rt.0);
        assert!(rt.2.lock().expect("ev").pop_front() == Some(SrcEv::Next));
        if let Some(p) = rt.3.as_ref() {
          assert_eq!(p.expect_message_within(Duration::from_secs(3), "ACK".into()), "ACK");
        }
        self.emit += 1;
        let dropped = self.dropped.load(Ordering::Acquire);
        if self.snap.source_state == "draining" && self.enq.saturating_sub(self.emit).saturating_sub(dropped) == 0 {
          assert!(rt.2.lock().expect("ev").pop_front() == Some(SrcEv::Complete));
          await_bridge_stopped(&self.sup, &mut rt.0, rt.4.as_ref());
          self.set_src("completed");
        } else {
          self.snap.source_awaiting_ack = false;
        }
      },
      | "sourceMatchCompleteDraining" => {
        let empty = self.observe().source_buf_len == 0;
        self.tell_src(SrcMsg::Drain, empty.then_some((SrcEv::Complete, "completed")));
        if !empty {
          self.snap.source_state = "draining".into();
        }
      },
      | "sourceMatchCompleteImmediately" => self.tell_src(SrcMsg::Immediate, Some((SrcEv::Complete, "completed"))),
      | "sourceCancelDrop" | "bugSourceLeakActorAfterCancel" | "bugSourceLeakBridgeAfterCancel" => {
        let rt = self.src.as_mut().expect("src");
        rt.0.with_stage_context(1, |cx| cx.cancel(IN0, None));
        pump(&self.sup, &mut rt.0);
        await_bridge_stopped(&self.sup, &mut rt.0, rt.4.as_ref());
        self.set_src("cancelled");
      },
      | "sourceMatchFailure" => self.tell_src(SrcMsg::Fail("boom".into()), Some((SrcEv::Error, "failed"))),
      | "sinkSendElementNoBackpressure" => {
        self.snk_push(SnkMsg::Plain);
        assert!(matches!(self.next_snk(), SnkMsg::Plain));
      },
      | "sinkSendInit" => {
        self.mount_sink(true);
        let SnkMsg::Init(ack) = self.next_snk() else { panic!("Init") };
        self.snk.as_mut().expect("snk").ack_ref = Some(ack);
        self.snap.sink_state = "awaiting_init_ack".into();
      },
      | "sinkBufferElementWhileAwaitingAck" => {
        self.snk_push(());
        self.snap.sink_pending_elem = true;
      },
      | "sinkUpstreamCompleteDeferred" | "sinkComplete" | "bugSinkLeakBridgeAfterComplete" => {
        let rt = self.snk.as_mut().expect("snk");
        rt.interp.with_stage_context(0, |cx| cx.complete(OUT0));
        pump(&self.sup, &mut rt.interp);
        if action != "sinkUpstreamCompleteDeferred" {
          let bridge = rt.bridge.clone();
          await_bridge_stopped(&self.sup, &mut rt.interp, bridge.as_ref());
          assert!(matches!(self.next_snk(), SnkMsg::Complete));
          self.snap.sink_state = "completed".into();
        } else {
          self.snap.sink_completion_pending = true;
        }
      },
      | "sinkFail" => {
        let rt = self.snk.as_mut().expect("snk");
        rt.interp.with_stage_context(0, |cx| cx.fail(OUT0, StreamError::from_message("boom")));
        pump(&self.sup, &mut rt.interp);
        let bridge = rt.bridge.clone();
        await_bridge_stopped(&self.sup, &mut rt.interp, bridge.as_ref());
        assert!(matches!(self.next_snk(), SnkMsg::Failed));
        self.snap.sink_state = "failed".into();
      },
      | "sinkReceiveAck" => self.snk_ack(),
      | "sinkSendElement" | "sinkReentrantAckSerialized" | "bugReentrantDoubleSend" => {
        let re = action != "sinkSendElement";
        if re {
          self.snk.as_ref().expect("snk").auto_ack.store(true, Ordering::Release);
        }
        self.snk_push(());
        let SnkMsg::Elem(ack, ()) = self.next_snk() else { panic!("Elem") };
        let rt = self.snk.as_mut().expect("snk");
        rt.ack_ref = Some(ack);
        if re {
          pump(&self.sup, &mut rt.interp);
        }
        self.snap.sink_state = if re { "ready" } else { "awaiting_elem_ack" }.into();
      },
      | "sinkTargetTerminates" | "bugSinkIgnoreTargetTermination" => {
        self.snk.as_ref().expect("snk").target.tell(SnkMsg::Stop);
        let (sup, rt) = (self.sup.clone(), self.snk.as_mut().expect("snk"));
        wait_until(|| {
          pump(&sup, &mut rt.interp);
          rt.up_log.lock().expect("log").iter().any(|e| matches!(e, InterpreterTestEvent::Cancel { .. })).then_some(())
        });
        await_bridge_stopped(&sup, &mut rt.interp, rt.bridge.as_ref());
        self.snap.sink_target_alive = false;
        self.snap.sink_state = "cancelled".into();
      },
      | "bugSinkSendBeforeInitOrAck" | "bugSinkDoubleTerminalMessage" => {
        if let Some(rt) = self.snk.as_mut() {
          pump(&self.sup, &mut rt.interp);
        }
      },
      | other => panic!("unhandled: {other}"),
    }
  }
  fn src_create(&mut self) {
    let (env, attrs) = (MaterializationEnv::empty().with_supervisor(self.sup.clone()), Attributes::none());
    let cx = CreateContext::new(&attrs, &env);
    let fail = |m: &SrcMsg| if let SrcMsg::Fail(t) = m { Some(StreamError::from_message(t.clone())) } else { None };
    let (logic, actor, ack) = if self.snap.source_api_mode == "actor_ref" {
      let ov = match self.snap.source_overflow_config.as_str() {
        | "dropBuffer" => OverflowStrategy::DropBuffer,
        | "fail" => OverflowStrategy::Fail,
        | "backpressure" => OverflowStrategy::Backpressure,
        | o => panic!("unknown: {o}"),
      };
      let Ok(s) = catch_unwind(|| ActorSource::actor_ref::<SrcMsg>(|m| matches!(m, SrcMsg::Drain), fail, 2, ov)) else {
        self.snap.source_state = "rejected_invalid_config".into();
        return;
      };
      let (l, r) = s.create_logic_and_materialized_value(0, &cx).expect("source");
      (l, r, None)
    } else {
      let p = self.kit.create_test_probe::<String>();
      let s = ActorSource::actor_ref_with_backpressure::<SrcMsg, String>(
        p.actor_ref().clone(),
        "ACK".into(),
        |m| match m {
          | SrcMsg::Drain => Some(CompletionStrategy::Draining),
          | SrcMsg::Immediate => Some(CompletionStrategy::Immediately),
          | _ => None,
        },
        fail,
      );
      let (l, r) = s.create_logic_and_materialized_value(0, &cx).expect("bp");
      (l, r, Some(p))
    };
    let events = Arc::default();
    let mut down = StageLogic::new(vec![0], vec![]);
    down.set_in_handler(0, Box::new(Down(Arc::clone(&events))));
    let interp = run_graph(&self.sup, logic, down);
    let bridge = ack.is_some().then(|| resolve_bridge(&self.kit, &self.sup));
    self.src = Some((interp, actor, events, ack, bridge));
    self.snap.source_state = "running".into();
  }
  fn snk_ack(&mut self) {
    let rt = self.snk.as_mut().expect("snk");
    rt.obs.lock().expect("obs").awaiting_ack = false;
    rt.ack_ref.clone().expect("ack").tell("ACK".into());
    wait_async(&self.sup, &mut rt.interp);
    if self.snap.sink_pending_elem {
      let SnkMsg::Elem(ack, ()) = self.next_snk() else { panic!("Elem") };
      self.snk.as_mut().expect("snk").ack_ref = Some(ack);
      self.snap.sink_pending_elem = false;
      self.snap.sink_state = "awaiting_elem_ack".into();
    } else if self.snap.sink_completion_pending {
      let rt = self.snk.as_mut().expect("snk");
      let bridge = rt.bridge.clone();
      await_bridge_stopped(&self.sup, &mut rt.interp, bridge.as_ref());
      assert!(matches!(self.next_snk(), SnkMsg::Complete));
      self.snap.sink_completion_pending = false;
      self.snap.sink_state = "completed".into();
    } else {
      self.snap.sink_state = "ready".into();
    }
  }
}
fn first_divergence(name: &str, rows: &[Row]) -> Option<(usize, String, Vec<&'static str>)> {
  let mut h = Harness::new(name, &rows[0].state);
  let mut divergence = None;
  for (idx, row) in rows.iter().enumerate() {
    h.step(&row.action);
    let observed = h.observe();
    if observed != row.state {
      divergence = Some((idx, row.action.clone(), observed.diff_fields(&row.state)));
      break;
    }
  }
  h.kit.shutdown_test_kit();
  divergence
}
#[test]
fn stream_typed_actor_source_sink_replays_all_positive_traces() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("stream_typed_actor_source_sink_traces.json")).expect("traces");
  assert_eq!(traces.len(), 10);
  for (name, rows) in &traces {
    assert_eq!(first_divergence(name, rows), None, "{name} diverged");
  }
}
#[test]
fn stream_typed_actor_source_sink_rejects_each_mutant() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("stream_typed_actor_source_sink_bug_runs_traces.json")).expect("traces");
  let expected: [(&str, usize, &str, &[&str]); 7] = [
    (
      "bugSourceLeakActorAfterCancelTest",
      3,
      "bugSourceLeakActorAfterCancel",
      &["sourceBufLen", "sourceActorAlive", "sourceDroppedOnCancel"],
    ),
    (
      "bugSinkSendBeforeInitOrAckTest",
      1,
      "bugSinkSendBeforeInitOrAck",
      &["sinkState", "sinkSentElems", "sentBeforeAck"],
    ),
    ("bugSinkDoubleTerminalMessageTest", 3, "bugSinkDoubleTerminalMessage", &["sinkState", "sinkTerminalSentCount"]),
    ("bugSinkIgnoreTargetTerminationTest", 3, "bugSinkIgnoreTargetTermination", &["sinkState", "sinkBridgeAlive"]),
    ("bugReentrantDoubleSendTest", 3, "bugReentrantDoubleSend", &["sinkState", "sinkSentElems", "reentrantDoubleSend"]),
    ("bugSinkLeakBridgeAfterCompleteTest", 1, "bugSinkLeakBridgeAfterComplete", &["sinkBridgeAlive"]),
    ("bugSourceLeakBridgeAfterCancelTest", 2, "bugSourceLeakBridgeAfterCancel", &["sourceBridgeAlive"]),
  ];
  assert_eq!(traces.len(), expected.len());
  for (name, step_idx, action, fields) in expected {
    let rows = traces.get(name).unwrap_or_else(|| panic!("missing mutant trace {name}"));
    let expected_div = Some((step_idx, action.to_owned(), fields.to_vec()));
    assert_eq!(first_divergence(name, rows), expected_div, "{name} divergence mismatch");
  }
}
