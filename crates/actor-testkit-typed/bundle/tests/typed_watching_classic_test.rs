// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/coexistence/TypedWatchingClassicTest.java`.
//!
//! The extension traits of `adapter` stand for the static methods of the Java
//! DSL's `Adapter`, and `Behaviors::receive_mut_with_signal` for
//! `AbstractBehavior`: it owns the reference that `Typed` keeps in a field.

use std::{convert::Infallible, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext as ClassicActorContext, Props as ClassicProps},
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::{
    classic::{ClassicActorRefOps, ClassicActorSystemOps},
    typed::{TypedActorContextOps, TypedActorRefOps},
  },
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  props::Props,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

/// `Typed.Ping` (`TypedWatchingClassicTest.java:36-42`).
#[derive(Clone, Debug)]
struct Ping {
  reply_to: ActorRef<Pong>,
}

/// `Typed.Pong` (`TypedWatchingClassicTest.java:46-48`).
#[derive(Clone, Copy, Debug)]
struct Pong;

/// `Typed.Command`, the protocol `Pong` belongs to.
#[derive(Clone, Copy, Debug)]
enum Command {
  Pong(Pong),
}

impl From<Pong> for Command {
  fn from(pong: Pong) -> Self {
    Self::Pong(pong)
  }
}

/// `Typed.create` (`TypedWatchingClassicTest.java:57-70`) and the handlers of
/// `Typed` (`TypedWatchingClassicTest.java:72-83`).
fn typed() -> Behavior<Command> {
  Behaviors::setup(|context: &mut dyn ActorContext<Command>| {
    let second = context
      .actor_of_named(Classic::props(), "second")
      .expect("a running typed actor starts classic children")
      .expect("the name `second` is free");
    context.watch(&second.to_typed::<Infallible>());
    let sender = context.self_ref().to_classic().expect("a running typed actor has a classic reference");
    second.tell(Ping { reply_to: context.self_ref().narrow() }, sender);

    Behaviors::receive_mut_with_signal(
      second,
      |second, context, Command::Pong(Pong)| {
        context.stop(&second.to_typed::<Infallible>());
        Behaviors::same()
      },
      |_, _, signal| match signal {
        | Signal::Terminated(_) | Signal::ChildFailed(_) => Behaviors::stopped(),
        | _ => Behaviors::unhandled(),
      },
    )
  })
}

/// `Classic` (`TypedWatchingClassicTest.java:89-102`).
struct Classic;

impl Classic {
  fn props() -> ClassicProps {
    ClassicProps::new(|| Self)
  }
}

impl Actor for Classic {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ping) = message.downcast_ref::<Ping>() {
      ping.reply_to.tell(Pong);
    }
    Ok(())
  }
}

// `testItWorks` (TypedWatchingClassicTest.java:106-116). The Java `TestKit`
// waits for the single-expect default of 3 seconds.
#[test]
fn it_works() {
  let mut spec = FraktorSpec::new("default");
  let typed = spec.system_mut().spawn(typed(), "Typed", &Props::empty()).expect("the name `Typed` is free");
  let typed = typed.to_classic().expect("a typed actor of a classic system has a classic reference");
  let mut probe = TestProbe::new(spec.system_mut());
  probe.watch(&typed);
  assert_eq!(probe.expect_msg_terminated_within(Duration::from_secs(3)).target(), &typed);
  spec.terminate();
}
