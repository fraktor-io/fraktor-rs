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

//! Port of `ActorSourceSinkSpec.scala` (6 cases, Pekko v2.0.0, #258), plus the direct conversion of a
//! typed reference to its classic one (`ActorRefAdapter.scala:60-68`, #4224) and `Message`-typed
//! protocol cases (#382).

extern crate fraktor_actor;

mod dsl_graph {
  mod connect;

  pub(super) use connect::connect;
}

mod actor_dsl {
  mod system_actors;

  pub(super) use system_actors::system_actors;
}

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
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
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef, adapter::classic::ClassicActorRefOps, behavior::Behaviors,
  context::ActorContext as TypedActorContext,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy,
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, StreamError},
  graph_ops::GraphFragment,
  interpreter::GraphInterpreter,
  operators::OverflowStrategy,
  shape::OutletId,
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::harness::GraphSeqResult;
use fraktor_stream_testkit::testkit::graph::{GraphSeqSink, GraphSourceProbe};
use fraktor_stream_typed_kernel::{actor_sink::ActorSink, actor_source::ActorSource};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::TestInbox};

use actor_dsl::system_actors;
use dsl_graph::connect;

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
fn upstream<T: Send + 'static>() -> Source<T> {
  Source::from_graph(GraphFragment::from_stage(GraphSourceProbe::new("up", Arc::default())))
}
fn start_sink<T: Send + 'static>(sup: &StreamSupervisor, sink: &Sink<T, NotUsed>) -> GraphInterpreter {
  run_graph(sup, &upstream(), sink).0
}
fn collector() -> Sink<String, GraphSeqResult<String>> {
  Sink::from_graph(GraphFragment::from_stage(GraphSeqSink::new()))
}
fn run_source(
  sup: &StreamSupervisor,
  src: &Source<String, ActorRef<String>>,
  drive: impl FnOnce(&ActorRef<String>, &mut GraphInterpreter),
) -> Result<Vec<String>, String> {
  let (mut i, actor, seq) = run_graph(sup, src, &collector());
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
/// Runs `i` until `done`.
fn pump_until(sup: &StreamSupervisor, i: &mut GraphInterpreter, done: impl Fn(&GraphInterpreter) -> bool) {
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  loop {
    pump(sup, i);
    if done(i) {
      return;
    }
    assert!(Instant::now() < deadline, "timed out");
    thread::sleep(dilated(Duration::from_millis(2)));
  }
}
/// Runs `start` and checks that the system guardian has the same children as before.
fn adds_no_system_actor<R>(kit: &ActorTestKit, start: impl FnOnce() -> R) -> R {
  let system = kit.system().classic_system();
  let before = system_actors(system);
  assert!(!before.is_empty(), "the supervisor is a system actor");
  let started = start();
  assert_eq!(system_actors(system), before, "the stream starts an actor of its own");
  started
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
    let mut i = adds_no_system_actor(kit, || start_sink(sup, &sink));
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
/// What a classic recipient of a stage has got, and from whom.
type Received = Arc<Mutex<Vec<(AckProto, ClassicActorRef)>>>;

/// A classic recipient that acknowledges to the sender of each message, as a classic actor does.
struct ClassicRecipient(Received);

impl Actor for ClassicRecipient {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, msg: Message) -> Result<(), ActorError> {
    let message = msg.downcast_ref::<AckProto>().cloned().expect("a message of the protocol");
    let sender = ctx.sender();
    self.0.lock().expect("received").push((message, sender.clone()));
    sender.tell(String::from("ACK"), ctx.self_ref());
    Ok(())
  }
}
fn classic_recipient(sup: &StreamSupervisor) -> (ClassicActorRef, Received) {
  let received = Received::default();
  let shared = Arc::clone(&received);
  let props = Props::new(move || ClassicRecipient(Arc::clone(&shared)));
  (sup.system().system_actor_of(props, "ClassicRecipient").expect("recipient"), received)
}
/// A backpressured sink to `target` whose acknowledgement is `ack`.
fn ack_sink(target: ActorRef<AckProto>, ack: Option<String>) -> Sink<String, NotUsed> {
  ActorSink::actor_ref_with_backpressure(target, AckProto::Msg, AckProto::Init, ack, AckProto::Complete, |_| {
    AckProto::Failed
  })
}
fn ack_source(ack_to: ActorRef<String>) -> Source<String, ActorRef<String>> {
  ActorSource::actor_ref_with_backpressure(
    ack_to,
    "ack".into(),
    |m: &String| (m == "complete").then_some(CompletionStrategy::Draining),
    |_| None,
  )
}
// `ActorRefBackpressureSinkStage.scala:43,70-85` — `self` is the implicit sender of every message.
#[test]
fn a_classic_recipient_answers_the_stage_of_a_backpressured_sink() {
  with_kit("SinkSender", |_, sup| {
    let (recipient, received) = classic_recipient(sup);
    let mut i = start_sink(sup, &ack_sink(recipient.to_typed(), Some("ACK".into())));
    let got = |n: usize| {
      let received = Arc::clone(&received);
      move |_: &GraphInterpreter| received.lock().expect("received").len() == n
    };
    pump_until(sup, &mut i, got(1));
    i.with_stage_context(0, |cx| cx.push(OutletId::new(0), "one".to_owned()).expect("push"));
    pump_until(sup, &mut i, got(2));
    i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    pump_until(sup, &mut i, got(3));
    let received = received.lock().expect("received");
    let (AckProto::Init(stage), _) = &received[0] else { panic!("the init message comes first: {received:?}") };
    let messages: Vec<AckProto> = received.iter().map(|(message, _)| message.clone()).collect();
    assert_eq!(
      messages,
      [AckProto::Init(stage.clone()), AckProto::Msg(stage.clone(), "one".into()), AckProto::Complete]
    );
    let stage = stage.classic_ref().expect("the stage has a classic actor");
    assert!(received.iter().all(|(_, sender)| *sender == stage), "another actor sent a message: {received:?}");
  });
}
// `ActorSink.scala:74`, `ActorSource.scala:103` — the stage gets `ref.toClassic` itself.
#[test]
fn backpressured_stages_start_no_actor_between_them_and_the_target() {
  with_kit("NoBridge", |kit, sup| {
    let protocol = kit.create_test_probe::<AckProto>();
    let pilot = acking_pilot(kit, protocol.actor_ref().clone());
    let sink = ack_sink(pilot, Some("ACK".into()));
    let _sink = adds_no_system_actor(kit, || start_sink(sup, &sink));
    let acks = kit.create_test_probe::<String>();
    let source = ack_source(acks.actor_ref().clone());
    let _source = adds_no_system_actor(kit, || run_graph(sup, &source, &collector()));
  });
}
// `ActorRefBackpressureSinkStage.scala:55,72` — the stage watches the target and completes when it stops.
#[test]
fn a_stopped_target_ends_a_backpressured_sink() {
  for before_start in [true, false] {
    with_kit("AckSinkTargetStops", |kit, sup| {
      let target = kit.spawn(Behaviors::receive_message(|_: AckProto| Behaviors::same()));
      let sink = ack_sink(target.clone(), Some("ACK".into()));
      if before_start {
        kit.stop(&target);
      }
      let mut i = adds_no_system_actor(kit, || start_sink(sup, &sink));
      if !before_start {
        assert!(!i.is_completed(), "the target still lives");
        kit.stop(&target);
      }
      pump_until(sup, &mut i, GraphInterpreter::is_completed);
    });
  }
}
// A typed envelope is read once, so each send has one of its own.
#[test]
fn a_typed_target_reads_every_acknowledgement_and_the_end_of_every_run() {
  with_kit("FreshEnvelopes", |kit, sup| {
    let output = kit.create_test_probe::<String>();
    let forward = output.actor_ref().clone();
    let typed = kit.spawn(Behaviors::receive_message(move |text: String| {
      forward.tell(text);
      Behaviors::same()
    }));
    let out = run_source(sup, &ack_source(typed), |input, i| {
      for element in ["one", "two", "three"] {
        input.tell(element.into());
        pump(sup, i);
        assert_eq!(output.receive_message(), "ack", "the acknowledgement of {element}");
      }
      input.tell("complete".into());
    });
    assert_eq!(out.expect("complete"), ["one", "two", "three"]);

    let protocol = kit.create_test_probe::<AckProto>();
    let sink = ack_sink(acking_pilot(kit, protocol.actor_ref().clone()), Some("ACK".into()));
    for run in 1..=2 {
      let mut i = start_sink(sup, &sink);
      assert!(matches!(protocol.receive_message(), AckProto::Init(_)), "run {run}");
      i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
      pump(sup, &mut i);
      assert_eq!(protocol.receive_message(), AckProto::Complete, "run {run}");
    }
  });
}
/// An acknowledgement that a narrowed reference turns into the message of its actor.
#[derive(Clone)]
struct Number(u32);
impl From<Number> for String {
  fn from(Number(number): Number) -> Self {
    format!("number {number}")
  }
}
#[test]
fn a_narrowed_target_gets_converted_acknowledgements() {
  with_kit("NarrowedAcks", |kit, sup| {
    let probe = kit.create_test_probe::<String>();
    let target = kit.spawn(Behaviors::receive_message({
      let forward = probe.actor_ref().clone();
      move |text: String| {
        forward.tell(text);
        Behaviors::same()
      }
    }));
    let source = ActorSource::actor_ref_with_backpressure::<String, Number>(
      target.narrow(),
      Number(7),
      |m| (m == "complete").then_some(CompletionStrategy::Draining),
      |_| None,
    );
    let out = run_source(sup, &source, |input, i| {
      input.tell("one".into());
      pump(sup, i);
      assert_eq!(probe.receive_message(), "number 7");
      input.tell("complete".into());
    });
    assert_eq!(out.expect("complete"), ["one"]);
  });
}
/// What the code of a [`Notice`] has done so far.
#[derive(Default)]
struct Calls {
  clones: AtomicUsize,
  conversions: AtomicUsize,
  clone_panics: bool,
  conversion_panics: bool,
}
impl Calls {
  /// How often the message has been cloned and converted.
  fn counts(&self) -> (usize, usize) {
    (self.clones.load(Ordering::SeqCst), self.conversions.load(Ordering::SeqCst))
  }
}
/// A protocol that a narrowed reference turns into the one of its actor, and that watches its completion message.
enum Notice {
  Protocol(AckProto),
  Done(Arc<Calls>),
}
impl Clone for Notice {
  fn clone(&self) -> Self {
    match self {
      | Self::Protocol(message) => Self::Protocol(message.clone()),
      | Self::Done(calls) => {
        calls.clones.fetch_add(1, Ordering::SeqCst);
        assert!(!calls.clone_panics, "no clone (expected)");
        Self::Done(Arc::clone(calls))
      },
    }
  }
}
impl From<Notice> for AckProto {
  fn from(notice: Notice) -> Self {
    match notice {
      | Notice::Protocol(message) => message,
      | Notice::Done(calls) => {
        calls.conversions.fetch_add(1, Ordering::SeqCst);
        assert!(!calls.conversion_panics, "no conversion (expected)");
        Self::Complete
      },
    }
  }
}
/// Runs a backpressured sink whose completion message is `Notice::Done(calls)` until `end` has ended its upstream.
/// Returns how often that message was cloned and converted before the end, and the last message of the target.
fn end_noticing_sink(calls: &Arc<Calls>, end: impl FnOnce(&mut GraphInterpreter)) -> ((usize, usize), AckProto) {
  let mut outcome = None;
  with_kit("NoticingSink", |kit, sup| {
    let protocol = kit.create_test_probe::<AckProto>();
    let target = acking_pilot(kit, protocol.actor_ref().clone());
    let sink = ActorSink::actor_ref_with_backpressure::<String, Notice, String>(
      target.narrow(),
      |acks, element| Notice::Protocol(AckProto::Msg(acks, element)),
      |acks| Notice::Protocol(AckProto::Init(acks)),
      Some("ACK".into()),
      Notice::Done(Arc::clone(calls)),
      |_| Notice::Protocol(AckProto::Failed),
    );
    let mut i = start_sink(sup, &sink);
    assert!(matches!(protocol.receive_message(), AckProto::Init(_)));
    let before_the_end = calls.counts();
    end(&mut i);
    pump(sup, &mut i);
    outcome = Some((before_the_end, protocol.receive_message()));
    protocol.expect_no_message();
  });
  outcome.expect("the sink has run")
}
fn complete_upstream(i: &mut GraphInterpreter) {
  i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
}
// `ActorRefBackpressureSinkStage.scala:81-85` — the message leaves in `finish`, so its code runs only there.
#[test]
fn a_completion_message_is_made_only_when_the_stream_completes() {
  let calls = Arc::<Calls>::default();
  assert_eq!(end_noticing_sink(&calls, complete_upstream), ((0, 0), AckProto::Complete));
  assert_eq!(calls.counts(), (1, 1));
}
// `ActorRefBackpressureSinkStage.scala:101-105` — a failed stream sends the failure message alone. A completion
// message that cannot be made changes nothing in it.
#[test]
fn a_failed_stream_makes_no_completion_message() {
  for (clone_panics, conversion_panics) in [(false, false), (true, false), (false, true)] {
    let calls = Arc::new(Calls { clone_panics, conversion_panics, ..Calls::default() });
    let fail = |i: &mut GraphInterpreter| {
      i.with_stage_context(0, |cx| cx.fail(OutletId::new(0), StreamError::from_message("boom")));
    };
    assert_eq!(end_noticing_sink(&calls, fail), ((0, 0), AckProto::Failed));
    assert_eq!(calls.counts(), (0, 0));
  }
}
// `ActorRefBackpressureSinkStage.scala:82-83,107-111` — the signal is set behind the send, so `postStop` still tells
// the target of the end.
#[test]
fn a_completion_message_that_cannot_be_made_fails_the_stream() {
  for (clone_panics, conversion_panics) in [(true, false), (false, true)] {
    let calls = Arc::new(Calls { clone_panics, conversion_panics, ..Calls::default() });
    assert_eq!(end_noticing_sink(&calls, complete_upstream), ((0, 0), AckProto::Failed));
    assert_eq!(calls.counts(), (1, usize::from(conversion_panics)));
  }
}
#[test]
fn the_ignoring_reference_takes_every_message_of_a_stage() {
  with_kit("IgnoringTarget", |_, sup| {
    for sink in
      [ack_sink(ActorRef::ignore(), None), ActorSink::actor_ref(ActorRef::ignore(), "DONE".into(), |_| "FAILED".into())]
    {
      let mut i = start_sink(sup, &sink);
      i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
      pump(sup, &mut i);
      assert!(i.is_completed());
    }
    let out = run_source(sup, &ack_source(ActorRef::ignore()), |input, i| {
      input.tell("one".into());
      pump(sup, i);
      input.tell("complete".into());
    });
    assert_eq!(out.expect("complete"), ["one"]);
  });
}
// `ActorRefAdapter.scala:60-68` — `toClassic` refuses a reference that no classic actor is behind, as
// the builder runs and before anything is materialized.
#[test]
fn a_target_without_a_classic_reference_is_refused_by_the_builder() {
  let inbox = TestInbox::<String>::new();
  let refuses = |what: &str, build: &dyn Fn()| {
    let refusal = catch_unwind(AssertUnwindSafe(build)).expect_err(what);
    let text = StreamError::from_panic_payload(refusal).to_string();
    assert!(text.starts_with("Only adapted classic ActorRefs permissible (Actor["), "{what}: {text}");
  };
  refuses("a plain sink", &|| {
    drop(ActorSink::actor_ref(inbox.actor_ref().clone(), "DONE".into(), |_| "FAILED".into()))
  });
  refuses("an acknowledged source", &|| drop(ack_source(inbox.actor_ref().clone())));
  let protocol = TestInbox::<AckProto>::new();
  refuses("a backpressured sink", &|| drop(ack_sink(protocol.actor_ref().clone(), None)));
  assert!(!inbox.has_messages() && !protocol.has_messages());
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
    let mut i = adds_no_system_actor(kit, || start_sink(sup, &sink));
    i.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    i.execute(LIMIT);
    pump(sup, &mut i);
    assert_eq!(probe.expect_message("DONE".into()), "DONE");
  });
}
