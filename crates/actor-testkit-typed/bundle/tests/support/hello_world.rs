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

//! `HelloWorld` of Apache Pekko v2.0.0
//! (`actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/IntroTest.java:39-82`),
//! which `SpawnProtocolDocTest` imports from `IntroTest`.

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

pub(crate) struct Greet {
  pub(crate) whom: String,
  pub(crate) reply_to: ActorRef<Greeted>,
}

#[derive(Debug, PartialEq)]
pub(crate) struct Greeted {
  pub(crate) whom: String,
  pub(crate) from: ActorRef<Greet>,
}

pub(crate) fn hello_world() -> Behavior<Greet> {
  Behaviors::receive(|context, Greet { whom, reply_to }| {
    context.log().info(&format!("Hello {whom}!"));
    reply_to.tell(Greeted { whom, from: context.self_ref() });
    Behaviors::same()
  })
}
