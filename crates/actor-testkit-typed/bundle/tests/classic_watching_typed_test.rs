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
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/coexistence/ClassicWatchingTypedTest.java`.
//!
//! The extension traits of `adapter::classic` stand for the static methods of
//! the Java DSL's `Adapter`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    supervision::ActorError, Actor, ActorContext as ClassicActorContext, Props as ClassicProps,
    Terminated as ClassicTerminated,
  },
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::classic::{ClassicActorContextOps, ClassicActorRefOps, ClassicActorSystemOps},
  behavior::{Behavior, Behaviors},
  props::Props,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

/// The name that `ActorSystem.create()` gives a classic system.
const DEFAULT_SYSTEM_NAME: &str = "default";

/// `Typed.Command` (`ClassicWatchingTypedTest.java:69-71`).
#[derive(Clone, Debug)]
enum TypedCommand {
  Ping { reply_to: ActorRef<Pong> },
}

/// `Typed.Pong` (`ClassicWatchingTypedTest.java:73`).
#[derive(Clone, Copy, Debug)]
struct Pong;

/// `Typed.behavior` (`ClassicWatchingTypedTest.java:75-84`).
fn typed_behavior() -> Behavior<TypedCommand> {
  Behaviors::receive_message(|TypedCommand::Ping { reply_to }| {
    reply_to.tell(Pong);
    Behaviors::same()
  })
}

/// `Classic` (`ClassicWatchingTypedTest.java:34-63`).
struct Classic {
  second: ActorRef<TypedCommand>,
}

impl Classic {
  /// `Classic.props`, whose actor spawns `second` while it is constructed.
  fn props() -> ClassicProps {
    ClassicProps::with_context(|context| Self {
      second: context.spawn(typed_behavior(), "second", &Props::empty()).expect("the name `second` is free"),
    })
  }
}

impl Actor for Classic {
  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    context.watch_typed(&self.second);
    self.second.tell(TypedCommand::Ping { reply_to: context.self_ref().to_typed() });
    Ok(())
  }

  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Pong>().is_some() {
      context.stop_typed(&self.second);
    } else if message.downcast_ref::<ClassicTerminated>().is_some() {
      let self_ref = context.self_ref();
      context.stop(&self_ref);
    }
    Ok(())
  }
}

// `testItWorks` (ClassicWatchingTypedTest.java:89-99).
#[test]
fn it_works() {
  let mut spec = FraktorSpec::new(DEFAULT_SYSTEM_NAME);
  let classic = spec.system_mut().actor_of(Classic::props());
  let mut probe = TestProbe::new(spec.system_mut());
  probe.watch(&classic);
  assert_eq!(probe.expect_msg_terminated_within(Duration::from_secs(1)).target(), &classic);
  spec.terminate();
}

// `testConversionFromClassicSystemToTyped` (ClassicWatchingTypedTest.java:101-109).
#[test]
fn conversion_from_classic_system_to_typed() {
  let mut spec = FraktorSpec::new(DEFAULT_SYSTEM_NAME);
  let typed_system = spec.system().to_typed().expect("the classic system has a typed view");
  assert_eq!(typed_system.name(), DEFAULT_SYSTEM_NAME);
  spec.terminate();
}
