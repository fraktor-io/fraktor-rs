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

//! Port of `ActorSourceSinkSpec.scala` (6 cases, Pekko v2.0.0, #258), plus delivery actor lifecycle cases.

extern crate fraktor_actor;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, ClassicActorSystemProvider},
  timing::timeout::Timeout,
};
use fraktor_actor_typed::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy,
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  interpreter::{Connection, GraphInterpreter},
  operators::{OverflowStrategy, SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, MaterializationEnv, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{GraphInterpreterSpecKit, GraphSeqResult, GraphSeqSink};
use fraktor_stream_typed::{actor_sink::ActorSink, actor_source::ActorSource};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use std::{
  sync::Arc,
  thread,
  time::{Duration, Instant},
};
const LIMIT: usize = 100_000;
fn dilated(d: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(d)
}
#[derive(Debug, Clone, PartialEq, Eq)]
enum AckProto {
  Init(ActorRef<String>),
  Msg(ActorRef<String>, String),
  Complete,
  Failed,
}
fn pump(sup: &StreamSupervisor, i: &mut GraphInterpreter) {
  while {
    sup.system().run_until_idle();
    i.run_async_inputs(usize::MAX, LIMIT) > 0 || i.execute(LIMIT) > 0
  } {}
}
fn run_graph(sup: &StreamSupervisor, s0: StageLogic, s1: StageLogic) -> GraphInterpreter {
  let mut i =
    GraphInterpreter::new(vec![s0, s1], vec![Connection::new(Some((0, 0)), Some((1, 0)))]).with_supervisor(sup.clone());
  i.init();
  i.execute(LIMIT);
  pump(sup, &mut i);
  i
}
fn start_sink(sup: &StreamSupervisor, sink: &impl SinkStage<Mat = NotUsed>) -> GraphInterpreter {
  let up = GraphInterpreterSpecKit::upstream_probe("up", 0, Arc::default());
  let env = MaterializationEnv::empty().with_supervisor(sup.clone());
  let (logic, NotUsed) =
    sink.create_logic_and_materialized_value(0, &CreateContext::new(&Attributes::none(), &env)).expect("sink");
  run_graph(sup, up, logic)
}
fn run_source<S: SourceStage<Mat = ActorRef<String>>>(
  sup: &StreamSupervisor,
  src: &S,
  drive: impl FnOnce(&ActorRef<String>, &mut GraphInterpreter),
) -> Result<Vec<String>, String> {
  let (env, attrs) = (MaterializationEnv::empty().with_supervisor(sup.clone()), Attributes::none());
  let cx = CreateContext::new(&attrs, &env);
  let (logic, actor) = src.create_logic_and_materialized_value(0, &cx).expect("src");
  let (down, seq): (_, GraphSeqResult<String>) =
    GraphSeqSink::new().create_logic_and_materialized_value(vec![0], vec![], &cx).expect("seq");
  let mut i = run_graph(sup, logic, down);
  drive(&actor, &mut i);
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  loop {
    pump(sup, &mut i);
    if let Some(term) = seq.terminal() {
      return term.map(|()| seq.elements());
    }
    assert!(Instant::now() < deadline, "timed out");
    thread::sleep(dilated(Duration::from_millis(2)));
  }
}
fn with_kit(name: &str, f: impl FnOnce(&mut ActorTestKit, &StreamSupervisor)) {
  let mut kit = ActorTestKit::new(name);
  let sup = StreamSupervisor::start(kit.system().classic_system()).expect("sup");
  f(&mut kit, &sup);
  kit.shutdown_test_kit();
}
fn acking_pilot(kit: &mut ActorTestKit, p_ref: ActorRef<AckProto>) -> ActorRef<AckProto> {
  kit.spawn(Behaviors::receive_message(move |msg: AckProto| {
    if let AckProto::Init(ref s) | AckProto::Msg(ref s, _) = msg {
      p_ref.tell(msg.clone());
      s.tell("ACK".into());
    } else {
      p_ref.tell(msg);
    }
    Behaviors::same()
  }))
}
fn resolve_delivery_actor(kit: &ActorTestKit, sup: &StreamSupervisor, t: Duration) -> Option<ClassicActorRef> {
  let selection = kit.system().classic_system().actor_selection_from_string("/system/StreamTypedDelivery-*");
  let resolved = selection.resolve_one(Timeout::new(t));
  sup.system().run_until_idle();
  resolved.try_await_result(t).ok()
}
fn live_delivery_actor(kit: &ActorTestKit, sup: &StreamSupervisor) -> ClassicActorRef {
  resolve_delivery_actor(kit, sup, dilated(Duration::from_secs(3))).expect("delivery actor alive while the stream runs")
}
fn await_stopped(sup: &StreamSupervisor, i: &mut GraphInterpreter, actor: &ClassicActorRef) {
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  while !actor.is_terminated() {
    pump(sup, i);
    assert!(Instant::now() < deadline, "delivery actor outlived the stream");
    thread::sleep(dilated(Duration::from_millis(2)));
  }
}
fn verify_sink_delivery_stops(name: &str, end: impl FnOnce(&mut GraphInterpreter), terminal: &str) {
  with_kit(name, |kit, sup| {
    let probe = kit.create_test_probe::<String>();
    let sink = ActorSink::actor_ref(probe.actor_ref().clone(), "DONE".into(), |e| format!("FAILED: {e}"));
    let mut i = start_sink(sup, &sink);
    let delivery = live_delivery_actor(kit, sup);
    end(&mut i);
    await_stopped(sup, &mut i, &delivery);
    assert!(probe.receive_message_within(dilated(Duration::from_secs(3))).starts_with(terminal));
  });
}
fn verify_source_delivery_stops(name: &str, end: impl FnOnce(&ActorRef<String>, &mut GraphInterpreter)) {
  with_kit(name, |kit, sup| {
    let ack_probe = kit.create_test_probe::<String>();
    let src = ActorSource::actor_ref_with_backpressure::<String, String>(
      ack_probe.actor_ref().clone(),
      "ack".into(),
      |m| (m == "complete").then_some(CompletionStrategy::Draining),
      |m| (m == "fail").then(|| StreamError::from_message("boom")),
    );
    let (env, attrs) = (MaterializationEnv::empty().with_supervisor(sup.clone()), Attributes::none());
    let cx = CreateContext::new(&attrs, &env);
    let (logic, actor) = src.create_logic_and_materialized_value(0, &cx).expect("src");
    let (down, _seq): (_, GraphSeqResult<String>) =
      GraphSeqSink::new().create_logic_and_materialized_value(vec![0], vec![], &cx).expect("seq");
    let mut i = run_graph(sup, logic, down);
    let delivery = live_delivery_actor(kit, sup);
    end(&actor, &mut i);
    await_stopped(sup, &mut i, &delivery);
    assert!(i.stage(0).is_finalized());
  });
}
fn verify_protocol(name: &str, ack: Option<String>) {
  with_kit(name, |kit, sup| {
    let probe = kit.create_test_probe::<AckProto>();
    let pilot = acking_pilot(kit, probe.actor_ref().clone());
    let sink =
      ActorSink::actor_ref_with_backpressure(pilot, AckProto::Msg, AckProto::Init, ack, AckProto::Complete, |_| {
        AckProto::Failed
      });
    let mut i = start_sink(sup, &sink);
    let t = dilated(Duration::from_secs(3));
    assert!(matches!(probe.receive_message_within(t), AckProto::Init(_)));
    for payload in ["Dabu!", "Lok'tar!", "Swobu!"] {
      i.with_stage_context(0, |cx| cx.push(OutletId::new(0), payload.to_owned()).expect("push"));
      pump(sup, &mut i);
      assert!(matches!(probe.receive_message_within(t), AckProto::Msg(_, x) if x == payload));
    }
  });
}
#[test]
fn actor_sink_accepts_messages() {
  with_kit("ActorSourceSinkSpecAccept", |kit, sup| {
    let probe = kit.create_test_probe::<String>();
    let sink = ActorSink::actor_ref(probe.actor_ref().clone(), "DONE".into(), |e| format!("FAILED: {e}"));
    let mut i = start_sink(sup, &sink);
    i.with_stage_context(0, |cx| cx.push(OutletId::new(0), "Zug zug!".to_owned()).expect("push"));
    pump(sup, &mut i);
    assert_eq!(probe.expect_message_within(dilated(Duration::from_secs(3)), "Zug zug!".into()), "Zug zug!");
  });
}
#[test]
fn actor_sink_obeys_protocol() {
  verify_protocol("ActorSourceSinkSpecProtocol", Some("ACK".into()));
}
#[test]
fn actor_sink_obeys_protocol_without_specific_ack_message() {
  verify_protocol("ActorSourceSinkSpecAnyAck", None);
}
#[test]
fn actor_source_sends_messages_and_completes() {
  with_kit("ActorSourceSinkSpecSendComplete", |_, sup| {
    let src = ActorSource::actor_ref::<String>(|m| m == "complete", |_| None, 10, OverflowStrategy::DropBuffer);
    let out = run_source(sup, &src, |i, _| ["one", "two", "complete"].into_iter().for_each(|m| i.tell(m.into())));
    assert_eq!(out.expect("complete"), vec!["one".to_owned(), "two".to_owned()]);
  });
}
#[test]
fn actor_source_fails_the_stream() {
  with_kit("ActorSourceSinkSpecFail", |_, sup| {
    let src = ActorSource::actor_ref::<String>(
      |_| false,
      |m| Some(StreamError::from_message(m.clone())),
      10,
      OverflowStrategy::DropBuffer,
    );
    assert_eq!(run_source(sup, &src, |i, _| i.tell("boom!".into())).expect_err("fail"), "boom!");
  });
}
#[test]
fn actor_source_sends_message_and_ack() {
  with_kit("ActorSourceSinkSpecAck", |kit, sup| {
    let p = kit.create_test_probe::<String>();
    let src = ActorSource::actor_ref_with_backpressure::<String, String>(
      p.actor_ref().clone(),
      "ack".into(),
      |m| (m == "complete").then_some(CompletionStrategy::Draining),
      |_| None,
    );
    let out = run_source(sup, &src, |inp, i| {
      for m in ["one", "two"] {
        inp.tell(m.into());
        pump(sup, i);
        assert_eq!(p.expect_message_within(dilated(Duration::from_secs(3)), "ack".into()), "ack");
      }
      inp.tell("complete".into());
    });
    assert_eq!(out.expect("complete"), vec!["one".to_owned(), "two".to_owned()]);
  });
}
#[test]
fn actor_sink_delivery_actor_stops_on_completion() {
  let complete = |i: &mut GraphInterpreter| {
    i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
  };
  verify_sink_delivery_stops("DeliveryStopsSinkComplete", complete, "DONE");
}
#[test]
fn actor_sink_delivery_actor_stops_on_failure() {
  let fail = |i: &mut GraphInterpreter| {
    i.with_stage_context(0, |cx| cx.fail(OutletId::new(0), StreamError::from_message("boom")));
  };
  verify_sink_delivery_stops("DeliveryStopsSinkFail", fail, "FAILED: boom");
}
#[test]
fn actor_sink_delivery_actor_stops_on_abrupt_termination() {
  verify_sink_delivery_stops("DeliveryStopsSinkAbort", |i| i.try_abort(StreamError::from_message("abort")), "FAILED");
}
#[test]
fn actor_sink_with_backpressure_delivery_actor_stops_on_completion() {
  with_kit("DeliveryStopsBackpressureSink", |kit, sup| {
    let probe = kit.create_test_probe::<AckProto>();
    let pilot = acking_pilot(kit, probe.actor_ref().clone());
    let sink =
      ActorSink::actor_ref_with_backpressure(pilot, AckProto::Msg, AckProto::Init, None, AckProto::Complete, |_| {
        AckProto::Failed
      });
    let mut i = start_sink(sup, &sink);
    let t = dilated(Duration::from_secs(3));
    assert!(matches!(probe.receive_message_within(t), AckProto::Init(_)));
    let delivery = live_delivery_actor(kit, sup);
    i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    await_stopped(sup, &mut i, &delivery);
    assert_eq!(probe.receive_message_within(t), AckProto::Complete);
  });
}
#[test]
fn actor_source_with_backpressure_delivery_actor_stops_on_completion() {
  verify_source_delivery_stops("DeliveryStopsSourceComplete", |a, _| a.tell("complete".into()));
}
#[test]
fn actor_source_with_backpressure_delivery_actor_stops_on_failure() {
  verify_source_delivery_stops("DeliveryStopsSourceFail", |a, _| a.tell("fail".into()));
}
#[test]
fn actor_source_with_backpressure_delivery_actor_stops_on_cancellation() {
  verify_source_delivery_stops("DeliveryStopsSourceCancel", |_, i| {
    i.with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
  });
}
#[test]
fn actor_source_with_backpressure_delivery_actor_stops_on_failed_materialization() {
  with_kit("DeliveryStopsSourceMatFail", |kit, sup| {
    let ack_probe = kit.create_test_probe::<String>();
    sup.system().stop(sup.actor_ref());
    sup.system().run_until_idle();
    let src = ActorSource::actor_ref_with_backpressure::<String, String>(
      ack_probe.actor_ref().clone(),
      "ack".into(),
      |_| None,
      |_| None,
    );
    let (env, attrs) = (MaterializationEnv::empty().with_supervisor(sup.clone()), Attributes::none());
    assert!(src.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).is_err());
    let deadline = Instant::now() + dilated(Duration::from_secs(3));
    while resolve_delivery_actor(kit, sup, dilated(Duration::from_millis(200))).is_some() {
      assert!(Instant::now() < deadline, "delivery actor outlived the failed materialization");
    }
  });
}
