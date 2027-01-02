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

//! Apache Pekko v2.0.0 ActorFlowSpec.

extern crate fraktor_actor;
use std::{
  any::type_name,
  fmt::Debug,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, LazyLock, Mutex,
  },
  thread::yield_now,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::error::IllegalStateError;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, ClassicActorSystemProvider, Props, Status};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{ErrorMessage, StatusReply, StatusReplyAck};
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::classic::ClassicActorRefOps, behavior::Behaviors};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{GraphDsl, GraphFlow},
  io::IllegalArgumentError,
  operators::MapErrorStage,
  stage::MaterializationEnv,
  stage_actor::StreamSupervisor,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::{GraphSeqSink, GraphSourceProbe, GraphVecSource};
use fraktor_stream_typed_kernel::actor_flow::ActorFlow;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

mod actor_flow {
  use super::{
    collect, timeout, ActorFlow, ActorRef, ActorTestKit, Behaviors, GraphFlow, Message, NotUsed, StatusReply,
  };

  mod user_value_drops;
}

fn dilated(d: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(d)
}
fn timeout() -> Timeout {
  Timeout::new(dilated(Duration::from_secs(3)))
}

fn collect<I: Clone + Send + Sync + 'static, O: Clone + Send + Debug + 'static>(
  kit: &ActorTestKit,
  inputs: Vec<I>,
  flow: GraphFlow<I, O, NotUsed>,
  start: impl FnOnce(),
) -> Result<Vec<O>, String> {
  let sup = StreamSupervisor::start(kit.system().classic_system()).unwrap();
  let mut b = GraphDsl::new();
  let src = if inputs.is_empty() {
    b.add(GraphSourceProbe::new("open", Default::default()))
  } else {
    b.add(GraphVecSource::new(inputs))
  };
  let (shape, mat) = flow.add_to(&mut b).unwrap();
  b.discard(mat).unwrap();
  let (sink, result) = b.add_mat(GraphSeqSink::new());
  b.connect(src, shape.inlet()).unwrap();
  b.connect(shape.outlet(), sink).unwrap();
  let (i, seq) =
    b.build(result).unwrap().materialize(&MaterializationEnv::empty().with_supervisor(sup.clone())).unwrap();
  let mut i = i.with_supervisor(sup.clone());
  i.init();
  i.execute(10000);
  start();
  let deadline = Instant::now() + dilated(Duration::from_secs(5));
  loop {
    sup.system().run_until_idle();
    i.run_async_inputs(usize::MAX, 10000);
    i.execute(10000);
    if let Some(done) = seq.terminal() {
      return done.map(|()| seq.elements());
    }
    assert!(Instant::now() < deadline, "stream stalled after {:?}", seq.elements());
    yield_now();
  }
}

#[derive(Clone)]
struct Asking(String, ActorRef<String>);

struct Responses {
  plain: Result<Vec<String>, String>,
  contextual: Result<Vec<(String, i64)>, String>,
}

struct ReplierRun {
  responses: Responses,
  termination: String,
}

fn indexed_inputs() -> Vec<(String, i64)> {
  (0..3).map(|n| ("hello".to_owned(), n)).collect()
}

fn indexed_outputs() -> Vec<(String, i64)> {
  (0..3).map(|n| ("hello!!!".to_owned(), n)).collect()
}

// ActorFlowSpec uses the same replier for both flows and terminates it last.
static REPLIER: LazyLock<ReplierRun> = LazyLock::new(|| {
  let mut kit = ActorTestKit::new("ActorFlowSpec");
  let replier = kit.spawn(Behaviors::receive_message(|Asking(s, to): Asking| {
    if s == "TERMINATE" {
      return Behaviors::stopped();
    }
    to.tell(format!("{s}!!!"));
    Behaviors::same()
  }));
  let flow = ActorFlow::ask(2, &replier, timeout(), Asking).unwrap();
  let ctx = ActorFlow::ask_with_context(2, &replier, timeout(), Asking).unwrap();
  let plain = collect(&kit, vec!["hello".to_owned(); 3], flow.clone(), || {});
  let contextual = collect(&kit, indexed_inputs(), ctx, || {});
  let termination =
    collect(&kit, vec![], flow, || replier.tell(Asking("TERMINATE".into(), ActorRef::ignore()))).unwrap_err();
  kit.shutdown_test_kit();
  ReplierRun { responses: Responses { plain, contextual }, termination }
});

#[test]
fn produce_asked_elements() {
  assert_eq!(REPLIER.responses.plain.as_ref().unwrap(), &vec!["hello!!!"; 3]);
}

#[test]
fn produce_asked_elements_with_context() {
  assert_eq!(REPLIER.responses.contextual.as_ref().unwrap(), &indexed_outputs());
}

#[test]
fn signal_failure_when_target_actor_is_terminated() {
  let err = &REPLIER.termination;
  assert!(err.starts_with("Actor watched by [ask()] has terminated!"), "{err}");
}

#[test]
fn produce_asked_elements_in_order() {
  let mut kit = ActorTestKit::new("ActorFlowOrder");
  let target = kit.spawn(Behaviors::receive_message(|Asking(s, to): Asking| {
    to.tell(format!("{s}!!!"));
    Behaviors::same()
  }));
  let flow = ActorFlow::ask(2, &target, timeout(), Asking).unwrap();
  let inputs = (1..=50).map(|i| i.to_string()).collect();
  assert_eq!(collect(&kit, inputs, flow, || {}).unwrap(), (1..=50).map(|i| format!("{i}!!!")).collect::<Vec<_>>());
  kit.shutdown_test_kit();
}

/// A classic actor that stops at once.
struct Stopping;

impl Actor for Stopping {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let me = ctx.self_ref();
    ctx.stop(&me);
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// A question that a narrowed reference turns into the one of its actor.
struct Whisper(String, ActorRef<String>);

impl From<Whisper> for Asking {
  fn from(Whisper(text, to): Whisper) -> Self {
    Self(text.to_uppercase(), to)
  }
}

// `ActorFlow.scala:39-44` asks `ref.toClassic`, which takes what the typed reference takes. A narrowed reference
// converts the question on its way.
#[test]
fn a_narrowed_target_gets_converted_questions() {
  let mut kit = ActorTestKit::new("ActorFlowNarrowed");
  let target = kit.spawn(Behaviors::receive_message(|Asking(s, to): Asking| {
    to.tell(format!("{s}!!!"));
    Behaviors::same()
  }));
  let narrowed = target.narrow::<Whisper>();
  let within = Timeout::new(dilated(Duration::from_millis(500)));
  let plain = ActorFlow::ask(2, &narrowed, within, Whisper).unwrap();
  let replies = collect(&kit, vec!["hello".to_owned(); 2], plain, || {});
  let contextual = ActorFlow::ask_with_context(2, &narrowed, within, Whisper).unwrap();
  let pairs = collect(&kit, indexed_inputs(), contextual, || {});
  kit.shutdown_test_kit();
  assert_eq!(replies.unwrap(), ["HELLO!!!"; 2]);
  assert_eq!(pairs.unwrap(), Vec::from_iter((0..3).map(|n| ("HELLO!!!".to_owned(), n))));
}

/// Asks `target`, which has terminated, one question, and checks the dead letter and the failure that it ends with.
fn assert_asks_a_terminated_target(kit: &mut ActorTestKit, target: &ActorRef<Whisper>, within: Timeout) {
  let dead_letters = kit.create_dead_letter_probe();
  let classic = target.classic_ref().expect("a classic reference");
  let system_dead_letters = kit.system().classic_system().dead_letters();
  let asked = Arc::new(Mutex::new(None));
  let seen = Arc::clone(&asked);
  let flow = ActorFlow::ask(1, target, within, move |text, to: ActorRef<String>| {
    *seen.lock().unwrap() = to.classic_ref();
    Whisper(text, to)
  });
  let failure = collect(kit, vec!["hello".to_owned()], flow.unwrap(), || {}).unwrap_err();

  let letter = dead_letters.receive_message();
  let text = letter.with_message(|Asking(text, _): &Asking| text.clone());
  assert_eq!(text.as_deref(), Some("HELLO"), "the actor of {classic} takes another type of question");
  assert_eq!(letter.recipient(), &classic);
  // `AbstractDispatcher.scala:51` puts the dead letters in the place of no sender.
  assert_eq!(letter.sender(), &system_dead_letters, "the question names a sender");
  assert_eq!(asked.lock().unwrap().as_ref(), Some(&system_dead_letters), "nobody takes the reply");
  let question = type_name::<Whisper>();
  assert_eq!(failure, format!("Recipient [{classic}] had already been terminated. Message of type [{question}]."));
}

// `AskSupport.scala:403-406` sends the question to a terminated recipient with `actorRef ! message`, where no sender is
// in scope, and then fails the ask with a text that names the type of the question. It looks at the recipient before
// it looks at the timeout.
#[test]
fn a_terminated_target_gets_converted_questions_from_no_sender() {
  let mut kit = ActorTestKit::new("ActorFlowTerminated");
  let typed = kit.spawn(Behaviors::stopped::<Asking>());
  let system = kit.system().classic_system().downgrade();
  let adapted = system.system_actor_of(Props::new(|| Stopping), "adapted").unwrap().to_typed::<Asking>();
  for target in [typed, adapted] {
    let classic = target.classic_ref().expect("a classic reference");
    let deadline = Instant::now() + dilated(Duration::from_secs(5));
    while !classic.is_terminated() {
      assert!(Instant::now() < deadline, "{classic} goes on");
      system.run_until_idle();
      yield_now();
    }
    for within in [timeout(), Timeout::new(Duration::ZERO)] {
      assert_asks_a_terminated_target(&mut kit, &target.narrow::<Whisper>(), within);
    }
  }
  kit.shutdown_test_kit();
}

#[test]
fn signal_ask_timeout_failure() {
  let mut kit = ActorTestKit::new("ActorFlowTimeout");
  let target = kit.spawn(Behaviors::ignore::<Asking>());
  let flow = ActorFlow::ask(4, &target, Timeout::new(dilated(Duration::from_millis(10))), Asking).unwrap();
  let err = collect(&kit, (1..=5).map(|i| format!("{i} nope")).collect(), flow, || {}).unwrap_err();
  assert!(err.starts_with("Ask timed out on [Actor"), "{err}");
  // `AskSupport.scala:730-735` names the class of the question, not the envelope that carries it.
  assert!(err.contains(&format!("Message of type [{}].", type_name::<Asking>())), "{err}");
  kit.shutdown_test_kit();
}
#[test]
fn resume_after_make_message_panic() {
  let mut kit = ActorTestKit::new("ActorFlowSupervision");
  let replier = kit.spawn(Behaviors::receive_message(|Asking(s, to): Asking| {
    to.tell(format!("{s}!!!"));
    Behaviors::same()
  }));
  let flow = ActorFlow::ask(2, &replier, timeout(), |s: String, to: ActorRef<String>| {
    assert_ne!(s, "boom", "make_message boom");
    Asking(s, to)
  })
  .unwrap()
  .add_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let inputs = vec!["ok1".to_owned(), "boom".to_owned(), "ok2".to_owned()];
  assert_eq!(collect(&kit, inputs, flow, || {}).unwrap(), vec!["ok1!!!".to_owned(), "ok2!!!".to_owned()]);
  kit.shutdown_test_kit();
}

#[test]
fn preserve_failed_reply_cause_for_downcast() {
  let mut kit = ActorTestKit::new("ActorFlowFailedCause");
  let replier = kit.spawn(Behaviors::receive_message(|Asking(_s, to): Asking| {
    let reply_to = to.classic_ref().unwrap();
    reply_to.tell(Status::failure(IllegalStateError::new("boom".into())), reply_to.no_sender());
    Behaviors::same()
  }));
  let saw_cause = Arc::new(AtomicBool::new(false));
  let flag = saw_cause.clone();
  let check_cause = GraphFlow::from_flow_stage(MapErrorStage::<String>::new(move |err| {
    assert!(err.downcast_ref::<IllegalStateError>().is_some(), "{err:?}");
    flag.store(true, Ordering::SeqCst);
    None
  }));
  let flow = ActorFlow::ask(2, &replier, timeout(), Asking).unwrap().via(check_cause);
  let err = collect(&kit, vec!["hello".to_owned()], flow, || {}).unwrap_err();
  assert_eq!(err, "boom");
  assert!(saw_cause.load(Ordering::SeqCst));
  kit.shutdown_test_kit();
}

#[derive(Clone)]
struct StatusAsk(String, ActorRef<StatusReply<String>>);

fn status_responses(success: bool) -> Responses {
  let mut kit = ActorTestKit::new("ActorFlowStatus");
  let actor = kit.spawn(Behaviors::receive_message(move |StatusAsk(s, to): StatusAsk| {
    to.tell(if success {
      StatusReply::success(format!("{s}!!!"))
    } else {
      StatusReply::error_message(format!("error!!!{s}"))
    });
    Behaviors::same()
  }));
  let flow = ActorFlow::ask_with_status(2, &actor, timeout(), StatusAsk).unwrap();
  let ctx = ActorFlow::ask_with_status_and_context(2, &actor, timeout(), StatusAsk).unwrap();
  let plain = collect(&kit, vec!["hello".to_owned(); 3], flow.via(check_error()), || {});
  let contextual = collect(&kit, indexed_inputs(), ctx.via(check_error()), || {});
  kit.shutdown_test_kit();
  Responses { plain, contextual }
}

fn check_error<T: Send + 'static>() -> GraphFlow<T, T, NotUsed> {
  GraphFlow::from_flow_stage(MapErrorStage::new(|err| {
    assert!(err.downcast_ref::<ErrorMessage>().is_some(), "{err:?}");
    None
  }))
}

static SUCCESS: LazyLock<Responses> = LazyLock::new(|| status_responses(true));
static ERROR: LazyLock<Responses> = LazyLock::new(|| status_responses(false));

#[test]
fn unwrap_status_success() {
  assert_eq!(SUCCESS.plain.as_ref().unwrap(), &vec!["hello!!!"; 3]);
}

#[test]
fn unwrap_status_success_with_context() {
  assert_eq!(SUCCESS.contextual.as_ref().unwrap(), &indexed_outputs());
}

#[test]
fn unwrap_status_error() {
  assert_eq!(ERROR.plain.as_ref().unwrap_err(), "error!!!hello");
}

#[test]
fn unwrap_status_error_with_context() {
  assert_eq!(ERROR.contextual.as_ref().unwrap_err(), "error!!!hello");
}

// A classic actor and remoting answer with the default form, whose value is in a `Message`. Pekko erases the
// type argument (`StatusReply.scala:39`), so `ActorFlow.scala:151-164` takes every status reply.
#[test]
fn a_classic_status_reply_is_unwrapped_as_a_typed_one() {
  fn answer<M: 'static>(to: &ActorRef<M>, reply: StatusReply) {
    let to = to.classic_ref().expect("a classic reference");
    to.tell(Message::new(reply), to.no_sender());
  }
  let mut kit = ActorTestKit::new("ActorFlowClassicStatus");
  let texts = kit.spawn(Behaviors::receive_message(|StatusAsk(s, to): StatusAsk| {
    answer(&to, StatusReply::success(Message::new(format!("{s}!!!"))));
    Behaviors::same()
  }));
  let flow = ActorFlow::ask_with_status(2, &texts, timeout(), StatusAsk).unwrap();
  assert_eq!(collect(&kit, vec!["hello".to_owned(); 3], flow, || {}).unwrap(), vec!["hello!!!"; 3]);
  let flow = ActorFlow::ask_with_status_and_context(2, &texts, timeout(), StatusAsk).unwrap();
  assert_eq!(collect(&kit, indexed_inputs(), flow, || {}).unwrap(), indexed_outputs());

  let acks = kit.spawn(Behaviors::receive_message(|to: ActorRef<StatusReply<StatusReplyAck>>| {
    answer(&to, StatusReply::success(Message::new(StatusReplyAck)));
    Behaviors::same()
  }));
  let flow = ActorFlow::ask(2, &acks, timeout(), |_: u32, to| to).unwrap();
  let replies = collect(&kit, vec![1, 2], flow, || {}).unwrap();
  assert_eq!(replies.iter().filter(|reply| reply.is_success()).count(), 2);
  kit.shutdown_test_kit();
}

// Pekko shares each reply on the JVM, so a reply that its sender keeps is as good as any other (#3872).
#[test]
fn a_status_reply_that_its_sender_keeps_is_unwrapped() {
  let mut kit = ActorTestKit::new("ActorFlowKeptStatus");
  let kept = Arc::new(Mutex::new(Vec::new()));
  let keeper = Arc::clone(&kept);
  let texts = kit.spawn(Behaviors::receive_message(move |StatusAsk(s, to): StatusAsk| {
    let value = Message::new(format!("{s}!!!"));
    let reply = Message::new(StatusReply::success(value.clone()));
    keeper.lock().unwrap().extend([value, reply.clone()]);
    let to = to.classic_ref().expect("a classic reference");
    to.tell(reply, to.no_sender());
    Behaviors::same()
  }));
  let flow = ActorFlow::ask_with_status(2, &texts, timeout(), StatusAsk).unwrap();
  assert_eq!(collect(&kit, vec!["hello".to_owned(); 3], flow, || {}).unwrap(), vec!["hello!!!"; 3]);
  assert_eq!(kept.lock().unwrap().len(), 6);
  kit.shutdown_test_kit();
}

#[test]
fn reject_parallelism_below_one() {
  fn assert_rejected<F>(built: Result<F, StreamError>) {
    let error = built.map(drop).unwrap_err();
    let cause = error.downcast_ref::<IllegalArgumentError>().expect("an IllegalArgumentError was expected");
    assert_eq!(cause.to_string(), "requirement failed: parallelism must be at least 1");
  }
  let mut kit = ActorTestKit::new("ActorFlowParallelism");
  let target = kit.spawn(Behaviors::ignore::<Asking>());
  let status = kit.spawn(Behaviors::ignore::<StatusAsk>());
  for parallelism in [0, -1, i32::MIN] {
    assert_rejected(ActorFlow::ask(parallelism, &target, timeout(), Asking));
    assert_rejected(ActorFlow::ask_with_context::<_, _, _, i64>(parallelism, &target, timeout(), Asking));
    assert_rejected(ActorFlow::ask_with_status(parallelism, &status, timeout(), StatusAsk));
    assert_rejected(ActorFlow::ask_with_status_and_context::<_, _, _, i64>(parallelism, &status, timeout(), StatusAsk));
  }
  kit.shutdown_test_kit();
}
