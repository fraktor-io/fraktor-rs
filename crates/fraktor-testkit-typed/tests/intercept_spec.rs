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
// (`Protocol transformer interceptor` cases, lines 460-492).

use std::any::Any;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, ReceiveTarget},
  context::ActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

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
