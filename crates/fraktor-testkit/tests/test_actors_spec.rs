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

// Checked against Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f): the upstream test
// file is the same as in v1.7.1.
// The record is docs/baseline/pekko-v2.0.0-migration/batch-3.md.
//
// Ported from Pekko v1.7.1:
//   testkit/src/test/scala/org/apache/pekko/testkit/TestActorsSpec.scala
//
// Original test names are kept as comments next to each ported case.

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_testkit::{
  fraktorspec::FraktorSpec,
  implicit_sender::ImplicitSender,
  test_actors::{echo_actor_props, forward_actor_props},
};

const CUSTOM_SPEC_SYSTEM_NAME: &str = "PekkoCustomSpec";

struct TestActorsSpecCase {
  fraktor_spec: FraktorSpec,
}

impl TestActorsSpecCase {
  fn new() -> Self {
    Self { fraktor_spec: FraktorSpec::new(CUSTOM_SPEC_SYSTEM_NAME) }
  }

  fn system(&mut self) -> &mut ActorSystem {
    self.fraktor_spec.system_mut()
  }

  fn test_actor(&self) -> ActorRef {
    self.fraktor_spec.test_actor()
  }

  fn self_actor_ref(&self) -> ActorRef {
    ImplicitSender::self_actor_ref(&self.fraktor_spec)
  }

  fn expect_msg(&mut self, expected: &str) {
    self.fraktor_spec.expect_msg(expected);
  }
}

impl Drop for TestActorsSpecCase {
  fn drop(&mut self) {
    self.fraktor_spec.terminate();
  }
}

// "A EchoActor" must { "send back messages unchanged" in { ... } }
#[test]
fn send_back_messages_unchanged() {
  let mut spec = TestActorsSpecCase::new();
  let message = "hello world";
  let echo: ActorRef = spec.system().actor_of(echo_actor_props());

  echo.tell(message, spec.self_actor_ref());

  spec.expect_msg(message);
}

// "A ForwardActor" must { "forward messages to target actor" in { ... } }
#[test]
fn forward_messages_to_target_actor() {
  let mut spec = TestActorsSpecCase::new();
  let message = "forward me";
  let target = spec.test_actor();
  let forward: ActorRef = spec.system().actor_of(forward_actor_props(target));

  forward.tell(message, spec.self_actor_ref());

  spec.expect_msg(message);
}
