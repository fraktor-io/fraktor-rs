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

//! Checks the INFO logs emitted by the typed logging example's actor.

use fraktor_examples::logging_actor;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

#[test]
fn logs_each_received_payload_at_info() {
  let mut kit = ActorTestKit::new("typed-logging-test");
  let actor = kit.spawn_named(logging_actor(), "logging-actor");

  for (payload, expected) in [("hello", "Received message: hello"), ("goodbye", "Received message: goodbye")] {
    LoggingTestKit::info(expected).expect(kit.system(), || actor.tell(payload.to_owned()));
  }

  kit.shutdown_test_kit();
}
