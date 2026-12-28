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
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/coexistence/TypedWatchingClassicSpec.scala`.

use std::convert::Infallible;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext as ClassicActorContext, Props as ClassicProps};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::adapter::{
  classic::{ClassicActorRefOps, ClassicActorSystemOps},
  typed::{TypedActorContextOps, TypedActorRefOps},
};
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal};
use fraktor_actor_typed_kernel::props::Props;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

/// `Typed.Ping` (`TypedWatchingClassicSpec.scala:37`).
#[derive(Clone, Debug)]
struct Ping {
  reply_to: ActorRef<TypedCommand>,
}

/// `Typed.Command` (`TypedWatchingClassicSpec.scala:38-39`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TypedCommand {
  Pong,
}

/// `Typed.behavior` (`TypedWatchingClassicSpec.scala:41-64`).
fn typed_behavior() -> Behavior<TypedCommand> {
  Behaviors::setup(|context| {
    let classic = context
      .actor_of_named(Classic::props(), "second")
      .expect("a running typed actor starts classic children")
      .expect("child name is free");
    let classic_typed: ActorRef<Infallible> = classic.to_typed();
    context.watch(&classic_typed);
    let self_classic = context.self_ref().to_classic().expect("a running typed actor has a classic reference");
    classic.tell(Ping { reply_to: context.self_ref() }, self_classic);

    Behaviors::receive_with_signal(
      move |ctx, message: TypedCommand| match message {
        | TypedCommand::Pong => {
          ctx.stop(&classic_typed);
          Behaviors::same()
        },
      },
      |_ctx, signal| match signal {
        | Signal::Terminated(_) | Signal::ChildFailed(_) => Behaviors::stopped(),
        | _ => Behaviors::unhandled(),
      },
    )
  })
}

/// `Classic` (`TypedWatchingClassicSpec.scala:68-76`).
struct Classic;

impl Classic {
  fn props() -> ClassicProps {
    ClassicProps::new(|| Self)
  }
}

impl Actor for Classic {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ping) = message.downcast_ref::<Ping>() {
      ping.reply_to.tell(TypedCommand::Pong);
    }
    Ok(())
  }
}

// "Typed -> Classic" must "support creating, watching and messaging"
#[test]
fn typed_watching_classic_supports_creating_watching_and_messaging() {
  let mut spec = FraktorSpec::new("TypedWatchingClassic");
  let typed = spec.system_mut().spawn(typed_behavior(), "Typed", &Props::empty()).expect("spawn typed actor");
  let typed_classic = typed.to_classic().expect("adapted typed actor has classic ref");
  let mut probe = TestProbe::new(spec.system_mut());
  probe.watch(&typed_classic);
  let terminated = probe.expect_msg_terminated_within(Duration::from_millis(200));
  assert_eq!(terminated.target(), &typed_classic);
  spec.terminate();
}
