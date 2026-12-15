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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/InterceptSpec.scala`.
//! All 18 cases are ported here.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  Arc,
};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{
    AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, Behaviors, PoisonPill, PoisonPillInterceptor,
    PreStartTarget, ReceiveTarget, Signal, SignalTarget, SupervisorStrategy,
  },
  context::ActorContext,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestKitSettings,
};

const ACTOR_INITIALIZATION_EXCEPTION: &str = "ActorInitializationException";

struct Msg(String, ActorRef<String>);
struct MyPoisonPill;

#[derive(Clone)]
struct SnitchingInterceptor {
  probe: ActorRef<String>,
  identity: Arc<()>,
}

impl SnitchingInterceptor {
  fn new(probe: ActorRef<String>) -> Self {
    Self { probe, identity: Arc::new(()) }
  }
}

impl BehaviorInterceptor<String> for SnitchingInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<String>,
    message: String,
    target: &ReceiveTarget<'_, String>,
  ) -> Result<Behavior<String>, ActorError> {
    self.probe.tell(format!("before {message}"));
    let next = target.apply(ctx, message.clone())?;
    self.probe.tell(format!("after {message}"));
    Ok(next)
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    other.downcast_ref::<Self>().is_some_and(|other| Arc::ptr_eq(&self.identity, &other.identity))
  }
}

struct SameTypeInterceptor {
  active_depth: Arc<AtomicUsize>,
  max_depth: Arc<AtomicUsize>,
}

impl BehaviorInterceptor<String> for SameTypeInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<String>,
    message: String,
    target: &ReceiveTarget<'_, String>,
  ) -> Result<Behavior<String>, ActorError> {
    let depth = self.active_depth.fetch_add(1, Ordering::SeqCst) + 1;
    self.max_depth.fetch_max(depth, Ordering::SeqCst);
    let result = target.apply(ctx, message);
    self.active_depth.fetch_sub(1, Ordering::SeqCst);
    result
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    other.is::<Self>()
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ExternalResponse(String);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Command(String);

#[derive(Clone, Debug, PartialEq, Eq)]
enum InternalProtocol {
  WrappedCommand(Command),
  WrappedExternalResponse(ExternalResponse),
}

struct ProtocolTransformer;

impl BehaviorInterceptor<Box<dyn Any + Send>, InternalProtocol> for ProtocolTransformer {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Box<dyn Any + Send>>,
    message: Box<dyn Any + Send>,
    target: &ReceiveTarget<'_, InternalProtocol>,
  ) -> Result<Behavior<InternalProtocol>, ActorError> {
    let wrapped = match message.downcast::<Command>() {
      | Ok(cmd) => InternalProtocol::WrappedCommand(*cmd),
      | Err(other) => match other.downcast::<ExternalResponse>() {
        | Ok(rsp) => InternalProtocol::WrappedExternalResponse(*rsp),
        | Err(_) => panic!("Unexpected message in ProtocolTransformer"),
      },
    };
    target.apply(ctx, wrapped)
  }
}

struct CommandToAnyInterceptor;

impl BehaviorInterceptor<Command, Box<dyn Any + Send>> for CommandToAnyInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Command>,
    message: Command,
    target: &ReceiveTarget<'_, Box<dyn Any + Send>>,
  ) -> Result<Behavior<Box<dyn Any + Send>>, ActorError> {
    target.apply(ctx, Box::new(message))
  }
}

fn multi_protocol(probe: ActorRef<String>) -> Behavior<Command> {
  let inner = Behaviors::receive_message(move |msg: InternalProtocol| {
    let text = match msg {
      | InternalProtocol::WrappedCommand(cmd) => cmd.0,
      | InternalProtocol::WrappedExternalResponse(rsp) => rsp.0,
    };
    probe.tell(text);
    Behaviors::same()
  });
  Behaviors::intercept(|| CommandToAnyInterceptor, Behaviors::intercept(|| ProtocolTransformer, inner))
}

fn inner_msg_counter(count: usize) -> Behavior<Msg> {
  Behaviors::receive_message(move |Msg(hello, reply_to)| {
    reply_to.tell(format!("{hello}-{count}"));
    inner_msg_counter(count + 1)
  })
}

fn expect_before_actual_after(probe: &TestProbe<String>, msg: &str, expected: &str) {
  probe.expect_message(format!("before {msg}"));
  probe.expect_message(String::from(expected));
  probe.expect_message(format!("after {msg}"));
}

fn expect_hello_0_1(actor: &ActorRef<Msg>, probe: &TestProbe<String>) {
  for expected in ["hello-0", "hello-1"] {
    actor.tell(Msg(String::from("hello"), probe.actor_ref().clone()));
    probe.expect_message(String::from(expected));
  }
}

// InterceptSpec.scala L109: "intercept messages"
#[test]
fn intercept_messages() {
  let kit = ActorTestKit::new("InterceptMessages");
  let probe = kit.create_test_probe::<String>();
  let interceptor = SnitchingInterceptor::new(probe.actor_ref().clone());
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::intercept(
    move || interceptor.clone(),
    Behaviors::receive_message(move |m: String| {
      reply.tell(format!("actual behavior {m}"));
      Behaviors::same()
    }),
  ));
  actor.tell(String::from("message"));
  expect_before_actual_after(&probe, "message", "actual behavior message");
}

// InterceptSpec.scala L126: "intercept messages only using the outermost of the same interceptor (initially)"
#[test]
fn intercept_messages_only_using_the_outermost_of_the_same_interceptor_initially() {
  let kit = ActorTestKit::new("InterceptSameInitially");
  let probe = kit.create_test_probe::<String>();
  let interceptor = SnitchingInterceptor::new(probe.actor_ref().clone());
  let wrap = |beh: Behavior<String>| {
    let interceptor = interceptor.clone();
    Behaviors::intercept(move || interceptor.clone(), beh)
  };
  let actor = kit.spawn(wrap(wrap(Behaviors::receive_message(|_: String| Behaviors::same()))));
  actor.tell(String::from("message 1"));
  probe.expect_message(String::from("before message 1"));
  probe.expect_message(String::from("after message 1"));
}

// InterceptSpec.scala L144: "intercept messages only using the latest of the same interceptor (recursively)"
#[test]
fn intercept_messages_only_using_the_latest_of_the_same_interceptor_recursively() {
  fn next(interceptor: SnitchingInterceptor) -> Behavior<String> {
    let next_interceptor = interceptor.clone();
    Behaviors::intercept(
      move || interceptor.clone(),
      Behaviors::receive_message(move |_: String| next(next_interceptor.clone())),
    )
  }
  let kit = ActorTestKit::new("InterceptSameRecursively");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(next(SnitchingInterceptor::new(probe.actor_ref().clone())));
  for msg in ["message 1", "message 2", "message 3"] {
    actor.tell(String::from(msg));
    probe.expect_message(format!("before {msg}"));
    probe.expect_message(format!("after {msg}"));
  }
}

// InterceptSpec.scala L168: "intercept messages keeping all different interceptors (initially)"
#[test]
fn intercept_messages_keeping_all_different_interceptors_initially() {
  let kit = ActorTestKit::new("InterceptDifferentInitially");
  let probe = kit.create_test_probe::<String>();
  let wrap = |beh: Behavior<String>| {
    let probe_ref = probe.actor_ref().clone();
    Behaviors::intercept(move || SnitchingInterceptor::new(probe_ref.clone()), beh)
  };
  let actor = kit.spawn(wrap(wrap(Behaviors::receive_message(|_: String| Behaviors::same()))));
  actor.tell(String::from("message 1"));
  for expected in ["before message 1", "before message 1", "after message 1", "after message 1"] {
    probe.expect_message(String::from(expected));
  }
}

// InterceptSpec.scala L188: "intercept messages keeping all different interceptors (recursively)"
#[test]
fn intercept_messages_keeping_all_different_interceptors_recursively() {
  fn next(probe_ref: ActorRef<String>) -> Behavior<String> {
    let next_probe = probe_ref.clone();
    Behaviors::intercept(
      move || SnitchingInterceptor::new(probe_ref.clone()),
      Behaviors::receive_message(move |_: String| next(next_probe.clone())),
    )
  }
  let kit = ActorTestKit::new("InterceptDifferentRecursively");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(next(probe.actor_ref().clone()));
  actor.tell(String::from("message 1"));
  for expected in ["before message 1", "after message 1"] {
    probe.expect_message(String::from(expected));
  }
  actor.tell(String::from("message 2"));
  for expected in ["before message 2", "before message 2", "after message 2", "after message 2"] {
    probe.expect_message(String::from(expected));
  }
}

// InterceptSpec.scala L209: "allow an interceptor to replace started behavior"
#[test]
fn allow_an_interceptor_to_replace_started_behavior() {
  struct StopOnStartInterceptor;
  impl BehaviorInterceptor<String> for StopOnStartInterceptor {
    fn around_start(
      &self,
      _: &mut dyn ActorContext<String>,
      _: &PreStartTarget<'_, String>,
    ) -> Result<Behavior<String>, ActorError> {
      Ok(Behaviors::stopped())
    }
    fn around_receive(
      &self,
      ctx: &mut dyn ActorContext<String>,
      msg: String,
      target: &ReceiveTarget<'_, String>,
    ) -> Result<Behavior<String>, ActorError> {
      target.apply(ctx, msg)
    }
  }
  let kit = ActorTestKit::new("InterceptReplaceStarted");
  let inner_started = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&inner_started);
  let actor = kit.spawn(Behaviors::intercept(
    || StopOnStartInterceptor,
    Behaviors::setup(move |_: &mut dyn ActorContext<String>| {
      flag.store(true, Ordering::SeqCst);
      Behaviors::unhandled()
    }),
  ));
  let probe = kit.create_test_probe::<()>();
  probe.expect_terminated_within(&actor, TestKitSettings::new().dilated(Duration::from_secs(3)));
  assert!(!inner_started.load(Ordering::SeqCst));
}

// InterceptSpec.scala L236: "intercept with nested setup"
#[test]
fn intercept_with_nested_setup() {
  let kit = ActorTestKit::new("InterceptNestedSetup");
  let probe = kit.create_test_probe::<String>();
  let interceptor = SnitchingInterceptor::new(probe.actor_ref().clone());
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::intercept(
    move || interceptor.clone(),
    Behaviors::setup(move |_: &mut dyn ActorContext<String>| {
      let count = AtomicUsize::new(0);
      let reply = reply.clone();
      Behaviors::receive_message(move |m: String| {
        let current = count.fetch_add(1, Ordering::SeqCst) + 1;
        reply.tell(format!("actual behavior {m}-{current}"));
        Behaviors::same()
      })
    }),
  ));
  for (msg, expected) in [("a", "actual behavior a-1"), ("b", "actual behavior b-2")] {
    actor.tell(String::from(msg));
    expect_before_actual_after(&probe, msg, expected);
  }
}

// InterceptSpec.scala L260: "intercept with recursively setup"
#[test]
fn intercept_with_recursively_setup() {
  fn next(count1: usize, interceptor: SnitchingInterceptor, reply: ActorRef<String>) -> Behavior<String> {
    let next_interceptor = interceptor.clone();
    Behaviors::intercept(
      move || interceptor.clone(),
      Behaviors::setup(move |_: &mut dyn ActorContext<String>| {
        let count2 = AtomicUsize::new(0);
        let reply = reply.clone();
        let next_interceptor = next_interceptor.clone();
        Behaviors::receive_message(move |m: String| {
          let current = count2.fetch_add(1, Ordering::SeqCst) + 1;
          reply.tell(format!("actual behavior {m}-{count1}-{current}"));
          next(count1 + 1, next_interceptor.clone(), reply.clone())
        })
      }),
    )
  }
  let kit = ActorTestKit::new("InterceptRecursiveSetup");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(next(1, SnitchingInterceptor::new(probe.actor_ref().clone()), probe.actor_ref().clone()));
  for (msg, expected) in
    [("a", "actual behavior a-1-1"), ("b", "actual behavior b-2-1"), ("c", "actual behavior c-3-1")]
  {
    actor.tell(String::from(msg));
    expect_before_actual_after(&probe, msg, expected);
  }
}

// InterceptSpec.scala L293: "not allow intercept setup(same)"
#[test]
fn not_allow_intercept_setup_same() {
  let kit = ActorTestKit::new("InterceptSetupSame");
  let probe = kit.create_test_probe::<String>();
  let interceptor = SnitchingInterceptor::new(probe.actor_ref().clone());
  LoggingTestKit::error_cause_named(ACTOR_INITIALIZATION_EXCEPTION).expect(kit.system(), || {
    let actor = kit.spawn(Behaviors::intercept(
      move || interceptor.clone(),
      Behaviors::setup(|_: &mut dyn ActorContext<String>| Behaviors::same()),
    ));
    probe.expect_terminated_within(&actor, probe.remaining_or_default());
  });
}

// InterceptSpec.scala L306: "be useful for implementing signal based PoisonPill"
#[test]
fn be_useful_for_implementing_signal_based_poison_pill() {
  let kit = ActorTestKit::new("InterceptSignalPoisonPill");
  let actor = kit.spawn(Behaviors::intercept(PoisonPillInterceptor::<Msg>::new, inner_msg_counter(0)));
  let probe = kit.create_test_probe::<String>();
  expect_hello_0_1(&actor, &probe);
  actor.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  probe.expect_terminated_within(&actor, probe.remaining_or_default());
}

// InterceptSpec.scala L329: "be useful for implementing custom message based PoisonPill"
#[test]
fn be_useful_for_implementing_custom_message_based_poison_pill() {
  struct CustomPoisonInterceptor;
  impl BehaviorInterceptor<Box<dyn Any + Send>, Msg> for CustomPoisonInterceptor {
    fn around_receive(
      &self,
      ctx: &mut dyn ActorContext<Box<dyn Any + Send>>,
      msg: Box<dyn Any + Send>,
      target: &ReceiveTarget<'_, Msg>,
    ) -> Result<Behavior<Msg>, ActorError> {
      if msg.is::<MyPoisonPill>() {
        return Ok(Behaviors::stopped());
      }
      match msg.downcast::<Msg>() {
        | Ok(msg) => target.apply(ctx, *msg),
        | Err(_) => Ok(Behaviors::unhandled()),
      }
    }
  }
  struct MsgToAny;
  impl BehaviorInterceptor<Msg, Box<dyn Any + Send>> for MsgToAny {
    fn around_receive(
      &self,
      ctx: &mut dyn ActorContext<Msg>,
      msg: Msg,
      target: &ReceiveTarget<'_, Box<dyn Any + Send>>,
    ) -> Result<Behavior<Box<dyn Any + Send>>, ActorError> {
      target.apply(ctx, Box::new(msg))
    }
  }
  let kit = ActorTestKit::new("InterceptCustomPoisonPill");
  let actor = kit
    .spawn(Behaviors::intercept(|| MsgToAny, Behaviors::intercept(|| CustomPoisonInterceptor, inner_msg_counter(0))));
  let probe = kit.create_test_probe::<String>();
  expect_hello_0_1(&actor, &probe);
  actor.unsafe_upcast::<MyPoisonPill>().tell(MyPoisonPill);
  probe.expect_terminated_within(&actor, probe.remaining_or_default());
}

// InterceptSpec.scala L365: "be able to intercept message subclasses"
#[test]
fn be_able_to_intercept_message_subclasses() {
  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Message {
    A,
    B,
  }
  struct SubclassInterceptor(ActorRef<Message>);
  impl BehaviorInterceptor<Message> for SubclassInterceptor {
    fn around_receive(
      &self,
      ctx: &mut dyn ActorContext<Message>,
      msg: Message,
      target: &ReceiveTarget<'_, Message>,
    ) -> Result<Behavior<Message>, ActorError> {
      self.0.tell(msg.clone());
      target.apply(ctx, msg)
    }
  }
  let kit = ActorTestKit::new("InterceptSubclasses");
  let intercept_probe = kit.create_test_probe::<Message>();
  let probe = kit.create_test_probe::<Message>();
  let intercept_ref = intercept_probe.actor_ref().clone();
  let reply_ref = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::intercept(
    move || SubclassInterceptor(intercept_ref.clone()),
    Behaviors::receive_message(move |msg: Message| {
      reply_ref.tell(msg);
      Behaviors::same()
    }),
  ));
  actor.tell(Message::A);
  actor.tell(Message::B);
  intercept_probe.expect_message(Message::A);
  probe.expect_message(Message::A);
  intercept_probe.expect_message(Message::B);
  probe.expect_message(Message::B);
}

// InterceptSpec.scala L400: "intercept PostStop"
#[test]
fn intercept_post_stop() {
  struct PostStopInterceptor(ActorRef<String>);
  impl BehaviorInterceptor<String> for PostStopInterceptor {
    fn around_receive(
      &self,
      ctx: &mut dyn ActorContext<String>,
      msg: String,
      target: &ReceiveTarget<'_, String>,
    ) -> Result<Behavior<String>, ActorError> {
      target.apply(ctx, msg)
    }
    fn around_signal(
      &self,
      ctx: &mut dyn ActorContext<String>,
      signal: &Signal,
      target: &SignalTarget<'_, String>,
    ) -> Result<Behavior<String>, ActorError> {
      if matches!(signal, Signal::PostStop) {
        self.0.tell(String::from("interceptor-post-stop"));
      }
      target.apply(ctx, signal)
    }
  }
  let kit = ActorTestKit::new("InterceptPostStop");
  let probe = kit.create_test_probe::<String>();
  let interceptor_probe = probe.actor_ref().clone();
  let callback_probe = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::intercept(
    move || PostStopInterceptor(interceptor_probe.clone()),
    Behaviors::receive_message(move |_: String| {
      let callback_probe = callback_probe.clone();
      Behaviors::stopped_with_post_stop(move || callback_probe.tell(String::from("callback-post-stop")))
    }),
  ));
  actor.tell(String::from("stop"));
  probe.expect_message(String::from("interceptor-post-stop"));
  probe.expect_message(String::from("callback-post-stop"));
}

// InterceptSpec.scala L429: "not grow stack when nesting same interceptor"
#[test]
fn not_grow_stack_when_nesting_same_interceptor() {
  fn next(n: usize, done: ActorRef<usize>, active: Arc<AtomicUsize>, max: Arc<AtomicUsize>) -> Behavior<String> {
    let (fa, fm) = (Arc::clone(&active), Arc::clone(&max));
    Behaviors::intercept(
      move || SameTypeInterceptor { active_depth: Arc::clone(&fa), max_depth: Arc::clone(&fm) },
      Behaviors::receive_message(move |_: String| {
        if n == 20 {
          done.tell(max.load(Ordering::SeqCst));
          Behaviors::stopped()
        } else {
          next(n + 1, done.clone(), Arc::clone(&active), Arc::clone(&max))
        }
      }),
    )
  }
  let kit = ActorTestKit::new("InterceptNoStackGrowth");
  let probe = kit.create_test_probe::<usize>();
  let actor =
    kit.spawn(next(0, probe.actor_ref().clone(), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))));
  for n in 1..=21 {
    actor.tell(n.to_string());
  }
  assert_eq!(probe.receive_message(), 1, "SameTypeInterceptor must not nest more than once on the stack");
}

// InterceptSpec.scala L460: "be possible to combine with another interceptor"
#[test]
fn protocol_transformer_interceptor_must_be_possible_to_combine_with_another_interceptor() {
  struct ToUpper;
  impl BehaviorInterceptor<Command> for ToUpper {
    fn around_receive(
      &self,
      ctx: &mut dyn ActorContext<Command>,
      msg: Command,
      target: &ReceiveTarget<'_, Command>,
    ) -> Result<Behavior<Command>, ActorError> {
      assert!(ctx.as_erased_context().is_some());
      target.apply(ctx, Command(msg.0.to_uppercase()))
    }
  }
  let kit = ActorTestKit::new("InterceptProtocolCombineAnother");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(Behaviors::intercept(|| ToUpper, multi_protocol(probe.actor_ref().clone())));
  actor.tell(Command(String::from("a")));
  probe.expect_message(String::from("A"));
  actor.unsafe_upcast::<ExternalResponse>().tell(ExternalResponse(String::from("b")));
  probe.expect_message(String::from("b"));
}

// InterceptSpec.scala L481: "be possible to combine with transformMessages"
#[test]
fn protocol_transformer_interceptor_must_be_possible_to_combine_with_transform_messages() {
  let kit = ActorTestKit::new("InterceptProtocolCombineTransformMessages");
  let probe = kit.create_test_probe::<String>();
  let actor = kit
    .spawn(multi_protocol(probe.actor_ref().clone()).transform_messages(|s: String| Some(Command(s.to_uppercase()))));
  actor.tell(String::from("a"));
  probe.expect_message(String::from("A"));
  actor.unsafe_upcast::<ExternalResponse>().tell(ExternalResponse(String::from("b")));
  probe.expect_message(String::from("b"));
}

// InterceptSpec.scala L493: "be possible to combine with MDC"
#[test]
fn protocol_transformer_interceptor_must_be_possible_to_combine_with_mdc() {
  let kit = ActorTestKit::new("InterceptProtocolCombineMdc");
  let probe = kit.create_test_probe::<String>();
  let (mdc_probe, inner_probe) = (probe.actor_ref().clone(), probe.actor_ref().clone());
  let actor = kit.spawn(Behaviors::setup(move |_: &mut dyn ActorContext<Command>| {
    let static_mdc = BTreeMap::from([(String::from("x"), String::from("y"))]);
    let mdc_probe = mdc_probe.clone();
    Behaviors::with_mdc(
      static_mdc,
      move |msg: &Command| {
        let upper = msg.0.to_uppercase();
        mdc_probe.tell(format!("mdc:{upper}"));
        BTreeMap::from([(String::from("msg"), upper)])
      },
      multi_protocol(inner_probe.clone()),
    )
  }));
  actor.tell(Command(String::from("a")));
  probe.expect_message(String::from("mdc:A"));
  probe.expect_message(String::from("a"));
  actor.unsafe_upcast::<ExternalResponse>().tell(ExternalResponse(String::from("b")));
  probe.expect_message(String::from("b"));
}

// InterceptSpec.scala L513: "be possible to combine with PoisonPillInterceptor"
#[test]
fn protocol_transformer_interceptor_must_be_possible_to_combine_with_poison_pill_interceptor() {
  let kit = ActorTestKit::new("InterceptProtocolCombinePoisonPill");
  let probe = kit.create_test_probe::<String>();
  let actor =
    kit.spawn(Behaviors::intercept(PoisonPillInterceptor::<Command>::new, multi_protocol(probe.actor_ref().clone())));
  actor.tell(Command(String::from("a")));
  probe.expect_message(String::from("a"));
  actor.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  probe.expect_terminated_within(&actor, probe.remaining_or_default());
}

// WithMdcBehaviorInterceptor.scala clears the MDC in a `finally`, also on failure.
#[test]
fn with_mdc_clears_the_message_mdc_when_the_behavior_panics() {
  let kit = ActorTestKit::new("InterceptWithMdcPanic");
  let probe = kit.create_test_probe::<String>();
  let reply_to = probe.actor_ref().clone();
  let inner = Behaviors::receive_message(move |msg: String| {
    assert_ne!(msg, "boom", "with_mdc failure that unwinds");
    reply_to.tell(msg);
    Behaviors::same()
  });
  let with_mdc = Behaviors::with_mdc(BTreeMap::new(), |m: &String| BTreeMap::from([("msg".into(), m.clone())]), inner);
  let actor = kit.spawn(Behaviors::supervise(with_mdc).on_failure_any(SupervisorStrategy::restart()));
  LoggingTestKit::error("").with_custom(|event| !event.mdc().contains_key("msg")).expect(kit.system(), || {
    actor.tell(String::from("boom"));
  });
  actor.tell(String::from("ping"));
  probe.expect_message(String::from("ping"));
}
