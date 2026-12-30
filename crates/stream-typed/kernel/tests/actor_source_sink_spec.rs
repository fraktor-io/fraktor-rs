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

//! Port of `ActorSourceSinkSpec.scala` (6 cases, Pekko v2.0.0, #258), plus delivery actor lifecycle
//! and `Message`-typed protocol cases (#382).

extern crate fraktor_actor;
use std::{
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dispatch_settings::{DispatchSettings, MailboxDefinition, PushTimeout},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, ClassicActorSystemProvider, Props,
  },
  message::Message,
  timing::timeout::Timeout,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef, adapter::classic::ClassicActorRefOps, behavior::Behaviors,
  context::ActorContext as TypedActorContext,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy,
  attributes::Attributes,
  error::{AbruptStageTerminationError, StreamError},
  graph_ops::GraphStage,
  interpreter::{Connection, GraphInterpreter},
  operators::{OverflowStrategy, SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, MaterializationEnv, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::harness::GraphSeqResult;
use fraktor_stream_testkit::testkit::graph::GraphInterpreterSpecKit;
use fraktor_stream_testkit::testkit::graph::GraphSeqSink;
use fraktor_stream_typed_kernel::{actor_sink::ActorSink, actor_source::ActorSource};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::TestInbox};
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
fn with_kit_setup(name: &str, setup: ActorSystemSetup, f: impl FnOnce(&mut ActorTestKit, &StreamSupervisor)) {
  let mut kit = ActorTestKit::with_setup(name, setup);
  let sup = StreamSupervisor::start(kit.system().classic_system()).expect("sup");
  f(&mut kit, &sup);
  kit.shutdown_test_kit();
}
fn with_kit(name: &str, f: impl FnOnce(&mut ActorTestKit, &StreamSupervisor)) {
  with_kit_setup(name, ActorSystemSetup::empty(), f);
}
fn bounded_default_mailbox() -> ActorSystemSetup {
  let mut settings = DispatchSettings::new();
  settings.define_mailbox(
    "pekko.actor.default-mailbox",
    MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::ZERO),
  );
  ActorSystemSetup::empty().with_setup(settings)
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
/// Classic receiver that records every message, viewed as `ActorRef<Message>` and acking `AckProto`
/// init/elements.
struct MessageRecorder(Arc<Mutex<Vec<Message>>>);
impl Actor for MessageRecorder {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, msg: Message) -> Result<(), ActorError> {
    if let Some(AckProto::Init(s) | AckProto::Msg(s, _)) = msg.downcast_ref::<AckProto>() {
      s.tell("ACK".into());
    }
    self.0.lock().expect("recorder").push(msg);
    Ok(())
  }
}
fn message_recorder(sup: &StreamSupervisor, name: &str) -> (ActorRef<Message>, Arc<Mutex<Vec<Message>>>) {
  let received = Arc::new(Mutex::new(Vec::new()));
  let shared = received.clone();
  let props = Props::new(move || MessageRecorder(shared.clone()));
  let classic = sup.system().system_actor_of(props, name).expect("recorder");
  (classic.to_typed::<Message>(), received)
}
fn await_received(
  sup: &StreamSupervisor,
  i: &mut GraphInterpreter,
  rec: &Mutex<Vec<Message>>,
  n: usize,
) -> Vec<Message> {
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  loop {
    pump(sup, i);
    let received = rec.lock().expect("recorder").clone();
    if received.len() >= n {
      return received;
    }
    assert!(Instant::now() < deadline, "Message-typed target received {} of {n} messages", received.len());
    thread::sleep(dilated(Duration::from_millis(2)));
  }
}
fn texts(received: &[Message]) -> Vec<String> {
  received.iter().map(|m| m.downcast_ref::<String>().cloned().expect("String payload")).collect()
}
fn verify_message_typed_sink(name: &str, end: impl FnOnce(&mut GraphInterpreter), terminal: &str) {
  with_kit(name, |_, sup| {
    let (target, rec) = message_recorder(sup, "MessageTypedSinkTarget");
    let sink =
      ActorSink::actor_ref(target, Message::new(String::from("DONE")), |e| Message::new(format!("FAILED: {e}")));
    let mut i = start_sink(sup, &sink);
    i.with_stage_context(0, |cx| cx.push(OutletId::new(0), Message::new(String::from("Zug zug!"))).expect("push"));
    assert_eq!(texts(&await_received(sup, &mut i, &rec, 1)), vec!["Zug zug!".to_owned()]);
    end(&mut i);
    assert_eq!(texts(&await_received(sup, &mut i, &rec, 2)), vec!["Zug zug!".to_owned(), terminal.to_owned()]);
  });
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
fn verify_direct_sink(name: &str, end: impl FnOnce(&mut GraphInterpreter), terminal: &str) {
  with_kit(name, |kit, sup| {
    let probe = kit.create_test_probe::<String>();
    let sink = ActorSink::actor_ref(probe.actor_ref().clone(), "DONE".into(), |e| {
      if e.downcast_ref::<AbruptStageTerminationError>().is_some() {
        format!("ABRUPT: {e}")
      } else {
        format!("FAILED: {e}")
      }
    });
    let mut i = start_sink(sup, &sink);
    assert!(
      resolve_delivery_actor(kit, sup, dilated(Duration::from_millis(100))).is_none(),
      "unexpected delivery actor"
    );
    end(&mut i);
    pump(sup, &mut i);
    assert_eq!(probe.receive_message(), terminal);
  });
}
fn verify_adapted_target() {
  with_kit("DirectSinkAdapter", |kit, sup| {
    let ready = kit.create_test_probe::<ActorRef<u8>>();
    let received = kit.create_test_probe::<String>();
    let (address, output) = (ready.actor_ref().clone(), received.actor_ref().clone());
    let recipient = kit.spawn(Behaviors::setup(move |ctx: &mut dyn TypedActorContext<String>| {
      address.tell(ctx.message_adapter(|n: u8| format!("value {n}")));
      let output = output.clone();
      Behaviors::receive_message(move |text| {
        output.tell(text);
        Behaviors::same()
      })
    }));
    let sink = ActorSink::actor_ref(ready.receive_message(), 2, |_| 3);
    let mut i = start_sink(sup, &sink);
    i.with_stage_context(0, |cx| cx.push(OutletId::new(0), 1_u8).expect("push"));
    pump(sup, &mut i);
    i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    pump(sup, &mut i);
    assert_eq!(received.receive_messages(2), ["value 1", "value 2"]);
    kit.stop(&recipient);
  });
}
fn verify_stopped_target(before_start: bool) {
  with_kit("DirectSinkTargetStops", |kit, sup| {
    let target = kit.spawn(Behaviors::receive_message(|_: String| Behaviors::same()));
    let failures = Arc::new(Mutex::new(Vec::new()));
    let observed = failures.clone();
    let sink = ActorSink::actor_ref(target.clone(), "DONE".into(), move |e| {
      observed.lock().expect("failures").push(e);
      "FAILED".into()
    });
    if before_start {
      kit.stop(&target);
    }
    let mut i = start_sink(sup, &sink);
    if !before_start {
      kit.stop(&target);
    }
    let deadline = Instant::now() + dilated(Duration::from_secs(3));
    while !i.is_completed() {
      pump(sup, &mut i);
      assert!(Instant::now() < deadline, "target termination must cancel upstream");
      thread::yield_now();
    }
    let errors = failures.lock().expect("errors");
    assert_eq!(errors.len(), 1);
    assert!(errors[0].downcast_ref::<AbruptStageTerminationError>().is_some());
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
    let t = Duration::from_secs(3);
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
    assert_eq!(probe.expect_message_within(Duration::from_secs(3), "Zug zug!".into()), "Zug zug!");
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
        assert_eq!(p.expect_message_within(Duration::from_secs(3), "ack".into()), "ack");
      }
      inp.tell("complete".into());
    });
    assert_eq!(out.expect("complete"), vec!["one".to_owned(), "two".to_owned()]);
  });
}
#[test]
fn actor_sink_delivers_directly_without_delivery_actor() {
  verify_direct_sink(
    "DirectComplete",
    |i| {
      i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    },
    "DONE",
  );
  verify_direct_sink(
    "DirectFail",
    |i| {
      i.with_stage_context(0, |cx| cx.fail(OutletId::new(0), StreamError::from_message("boom")));
    },
    "FAILED: boom",
  );
  // The classic stage stops: the error names `ActorRefSink` (`ActorRefSinkStage.scala:76-79`).
  let abrupt = format!("ABRUPT: {}", AbruptStageTerminationError::new("ActorRefSink"));
  verify_direct_sink("DirectAbort", |i| i.try_abort(StreamError::from_message("abort")), &abrupt);
  verify_adapted_target();
  verify_stopped_target(true);
  verify_stopped_target(false);
}
// `ActorRefAdapter.scala:60-68` — `toClassic` refuses a reference that no classic actor is behind.
#[test]
fn actor_sink_refuses_a_target_without_a_classic_reference() {
  with_kit("SinkWithoutClassicTarget", |_, sup| {
    let inbox = TestInbox::<String>::new();
    let sink = ActorSink::actor_ref(inbox.actor_ref().clone(), "DONE".into(), |e| format!("FAILED: {e}"));
    let (env, attrs) = (MaterializationEnv::empty().with_supervisor(sup.clone()), Attributes::none());
    let Err(error) = sink.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)) else {
      panic!("a target without a classic reference must fail the materialization");
    };
    assert_eq!(error.to_string(), "ActorSink requires a target with a classic actor address");
    assert!(!inbox.has_messages());
  });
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
    let t = Duration::from_secs(3);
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
#[test]
fn actor_sink_delivers_message_typed_protocol_elements_and_completion() {
  let complete = |i: &mut GraphInterpreter| {
    i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
  };
  verify_message_typed_sink("MessageTypedSinkComplete", complete, "DONE");
}
#[test]
fn actor_sink_delivers_message_typed_protocol_failure() {
  let fail = |i: &mut GraphInterpreter| {
    i.with_stage_context(0, |cx| cx.fail(OutletId::new(0), StreamError::from_message("boom")));
  };
  verify_message_typed_sink("MessageTypedSinkFail", fail, "FAILED: boom");
}
#[test]
fn actor_sink_with_backpressure_delivers_message_typed_protocol() {
  with_kit("MessageTypedBackpressureSink", |_, sup| {
    let (target, rec) = message_recorder(sup, "MessageTypedBackpressureTarget");
    let sink = ActorSink::actor_ref_with_backpressure::<String, Message, String>(
      target,
      |ack, elem| Message::new(AckProto::Msg(ack, elem)),
      |ack| Message::new(AckProto::Init(ack)),
      Some("ACK".into()),
      Message::new(AckProto::Complete),
      |_| Message::new(AckProto::Failed),
    );
    let mut i = start_sink(sup, &sink);
    let protocol = |received: Vec<Message>| -> Vec<AckProto> {
      received.iter().map(|m| m.downcast_ref::<AckProto>().cloned().expect("AckProto payload")).collect()
    };
    assert!(matches!(protocol(await_received(sup, &mut i, &rec, 1))[..], [AckProto::Init(_)]));
    i.with_stage_context(0, |cx| cx.push(OutletId::new(0), "Dabu!".to_owned()).expect("push"));
    assert!(matches!(&protocol(await_received(sup, &mut i, &rec, 2))[1], AckProto::Msg(_, x) if x == "Dabu!"));
    i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    assert_eq!(protocol(await_received(sup, &mut i, &rec, 3))[2], AckProto::Complete);
  });
}
#[test]
fn actor_sink_delivers_directly_under_bounded_default_mailbox() {
  with_kit_setup("DeliveryBoundedDefaultMailbox", bounded_default_mailbox(), |kit, sup| {
    let probe = kit.create_test_probe::<String>();
    let sink = ActorSink::actor_ref(probe.actor_ref().clone(), "DONE".into(), |e| format!("FAILED: {e}"));
    let mut i = start_sink(sup, &sink);
    assert!(resolve_delivery_actor(kit, sup, dilated(Duration::from_millis(100))).is_none());
    i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    i.execute(LIMIT);
    pump(sup, &mut i);
    assert_eq!(probe.expect_message("DONE".into()), "DONE");
  });
}
