// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/eventstream/EventStreamTest.java`.
//!
//! Upstream only compiles `compileOnlyTest`. The port runs the same
//! subscription on a real system and publishes an event to it.

use fraktor_actor_typed_kernel::eventstream::EventStream;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// `SomeClass` (`EventStreamTest.java:21`).
#[derive(Clone, Debug, PartialEq)]
struct SomeClass;

// `compileOnlyTest` (`EventStreamTest.java:23-25`)
#[test]
fn compile_only_test() {
  let kit = ActorTestKit::new("EventStreamTest");
  let probe = kit.create_test_probe::<SomeClass>();
  let event_stream = kit.system().event_stream();

  event_stream.tell(EventStream::subscribe::<SomeClass>(probe.actor_ref().clone()));
  event_stream.tell(EventStream::publish(SomeClass));

  probe.expect_message(SomeClass);
}
