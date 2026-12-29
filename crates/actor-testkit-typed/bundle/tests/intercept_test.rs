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
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/javadsl/InterceptTest.java`.
//!
//! Each Java case has an anonymous interceptor that differs from the other
//! only in its message type, so one generic [`Interceptor`] serves both.

use std::fmt::Debug;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal, SignalTarget},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const SYSTEM_NAME: &str = "InterceptTest";

/// Tells `probe` each message, and passes messages and signals on.
struct Interceptor<T: 'static> {
  probe: ActorRef<T>,
}

impl<T: Clone + Send + 'static> BehaviorInterceptor<T> for Interceptor<T> {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<PartialReceive<T>, ActorError> {
    self.probe.tell(message.clone());
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
    target: &SignalTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    target.apply(ctx, signal)
  }
}

/// Spawns a behavior that tells `probe` each message, behind an
/// [`Interceptor`] that tells `intercept_probe` first.
fn spawn_intercepted<T: Clone + Debug + Send>(
  kit: &ActorTestKit,
  intercept_probe: &TestProbe<T>,
  probe: &TestProbe<T>,
) -> ActorRef<T> {
  let (intercept_ref, probe_ref) = (intercept_probe.actor_ref().clone(), probe.actor_ref().clone());
  kit.spawn(Behaviors::intercept(
    move || Interceptor { probe: intercept_ref.clone() },
    Behaviors::receive_message(move |message: T| {
      probe_ref.tell(message);
      Behaviors::same()
    }),
  ))
}

// `interceptMessage` (InterceptTest.java:35-68).
#[test]
fn intercept_message() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let intercept_probe = kit.create_test_probe::<String>();
  let probe = kit.create_test_probe::<String>();
  let actor = spawn_intercepted(&kit, &intercept_probe, &probe);
  actor.tell("Hello".to_owned());

  intercept_probe.expect_message("Hello".to_owned());
  probe.expect_message("Hello".to_owned());
}

/// `Message` with its subclasses `A` and `B` (`InterceptTest.java:70-74`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Message {
  A,
  B,
}

// `interceptMessageSubclasses` (InterceptTest.java:76-113).
#[test]
fn intercept_message_subclasses() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let intercept_probe = kit.create_test_probe::<Message>();
  let probe = kit.create_test_probe::<Message>();
  let actor = spawn_intercepted(&kit, &intercept_probe, &probe);
  actor.tell(Message::A);
  actor.tell(Message::B);

  intercept_probe.expect_message(Message::A);
  probe.expect_message(Message::A);
  intercept_probe.expect_message(Message::B);
  probe.expect_message(Message::B);
}
