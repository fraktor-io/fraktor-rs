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

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/InterceptSpec.scala
// (`Protocol transformer interceptor` cases, lines 460-492, and the PoisonPill,
// PostStop, and MDC cases at lines 306, 400, 493, and 513).

use std::{any::Any, collections::BTreeMap};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{
    Behavior, BehaviorInterceptor, Behaviors, PoisonPill, PoisonPillInterceptor, ReceiveTarget, Signal, SignalTarget,
    SupervisorStrategy,
  },
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe};

struct Msg(String, ActorRef<String>);

fn inner_msg_counter(count: usize) -> Behavior<Msg> {
  Behaviors::receive_message(move |Msg(hello, reply_to)| {
    reply_to.tell(format!("{hello}-{count}"));
    inner_msg_counter(count + 1)
  })
}

fn expect_hello_0_1(actor: &ActorRef<Msg>, probe: &TestProbe<String>) {
  for expected in ["hello-0", "hello-1"] {
    actor.tell(Msg(String::from("hello"), probe.actor_ref().clone()));
    probe.expect_message(String::from(expected));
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
  let inner = Behaviors::receive_message(move |msg: InternalProtocol| match msg {
    | InternalProtocol::WrappedCommand(cmd) => {
      probe.tell(cmd.0);
      Behaviors::same()
    },
    | InternalProtocol::WrappedExternalResponse(rsp) => {
      probe.tell(rsp.0);
      Behaviors::same()
    },
  });
  let any_behavior = Behaviors::intercept(|| ProtocolTransformer, inner);
  Behaviors::intercept(|| CommandToAnyInterceptor, any_behavior)
}

#[test]
fn protocol_transformer_interceptor_must_be_possible_to_combine_with_another_interceptor() {
  struct ToUpper;

  impl BehaviorInterceptor<Command> for ToUpper {
    fn around_receive(
      &self,
      ctx: &mut dyn ActorContext<Command>,
      message: Command,
      target: &ReceiveTarget<'_, Command>,
    ) -> Result<Behavior<Command>, ActorError> {
      assert!(ctx.as_erased_context().is_some());
      target.apply(ctx, Command(message.0.to_uppercase()))
    }
  }

  let mut kit = ActorTestKit::new("InterceptProtocolCombineAnother");
  let probe = kit.create_test_probe::<String>();

  let actor = kit.spawn(Behaviors::intercept(|| ToUpper, multi_protocol(probe.actor_ref().clone())));

  actor.tell(Command(String::from("a")));
  probe.expect_message(String::from("A"));

  actor.unsafe_upcast::<ExternalResponse>().tell(ExternalResponse(String::from("b")));
  probe.expect_message(String::from("b"));
  kit.shutdown_test_kit();
}

#[test]
fn protocol_transformer_interceptor_must_be_possible_to_combine_with_transform_messages() {
  let mut kit = ActorTestKit::new("InterceptProtocolCombineTransformMessages");
  let probe = kit.create_test_probe::<String>();

  let actor = kit
    .spawn(multi_protocol(probe.actor_ref().clone()).transform_messages(|s: String| Some(Command(s.to_uppercase()))));

  actor.tell(String::from("a"));
  probe.expect_message(String::from("A"));

  actor.unsafe_upcast::<ExternalResponse>().tell(ExternalResponse(String::from("b")));
  probe.expect_message(String::from("b"));
  kit.shutdown_test_kit();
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
