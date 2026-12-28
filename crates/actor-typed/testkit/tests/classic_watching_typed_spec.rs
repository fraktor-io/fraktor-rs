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

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/coexistence/ClassicWatchingTypedSpec.scala`.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext as ClassicActorContext, Props as ClassicProps, Terminated as ClassicTerminated,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_actor_typed_kernel::adapter::classic::{ClassicActorContextOps, ClassicActorRefOps, ClassicActorSystemOps};
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
use fraktor_actor_typed_kernel::props::Props;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

/// `Typed.Command` (`ClassicWatchingTypedSpec.scala:68-70`).
#[derive(Clone, Debug)]
enum TypedCommand {
  Ping(ActorRef<Pong>),
}

/// `Typed.Pong` (`ClassicWatchingTypedSpec.scala:70`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Pong;

/// `Typed.apply` (`ClassicWatchingTypedSpec.scala:72-81`).
fn typed_behavior() -> Behavior<TypedCommand> {
  Behaviors::receive(|context, message: TypedCommand| match message {
    | TypedCommand::Ping(reply_to) => {
      context.log().info(&format!("{} got Ping from {reply_to:?}", context.self_ref().path()));
      reply_to.tell(Pong);
      Behaviors::same()
    },
  })
}

/// `Classic` (`ClassicWatchingTypedSpec.scala:40-63`).
struct Classic {
  second: Option<ActorRef<TypedCommand>>,
}

impl Classic {
  fn props() -> ClassicProps {
    ClassicProps::new(|| Self { second: None })
  }
}

impl Actor for Classic {
  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    let second = context.spawn(typed_behavior(), "second", &Props::empty()).expect("classic spawns typed child");
    context.watch_typed(&second);
    second.tell(TypedCommand::Ping(context.self_ref().to_typed()));
    self.second = Some(second);
    Ok(())
  }

  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Pong>().is_some() {
      if let Some(second) = &self.second {
        context.stop_typed(second);
      }
    } else if message.downcast_ref::<ClassicTerminated>().is_some() {
      let self_ref = context.self_ref();
      context.stop(&self_ref);
    }
    Ok(())
  }
}

// "Classic -> Typed" must "support creating, watching and messaging"
#[test]
fn classic_watching_typed_supports_creating_watching_and_messaging() {
  let mut spec = FraktorSpec::new("Coexistence");
  let classic_actor = spec.system_mut().actor_of(Classic::props());
  let mut probe = TestProbe::new(spec.system_mut());
  probe.watch(&classic_actor);
  let terminated = probe.expect_msg_terminated_within(Duration::from_millis(200));
  assert_eq!(terminated.target(), &classic_actor);
  spec.terminate();
}

// "Classic -> Typed" must "support converting a classic actor system to an actor system"
#[test]
fn classic_watching_typed_supports_converting_classic_actor_system_to_typed() {
  let mut spec = FraktorSpec::new("ClassicToTypedSystem");
  let typed_system: Arc<ActorSystem<Infallible>> = spec.system().to_typed().expect("the system has a typed view");
  let _scheduler = typed_system.scheduler();
  spec.terminate();
}
