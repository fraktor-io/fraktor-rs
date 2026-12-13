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

//! Send a message to a typed actor and check the INFO log it emits on receipt.
//!
//! Based on Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/LoggingDocExamples.scala`
//! (`#context-log` and `#test-logging`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_logging`.

use std::io;

use fraktor_actor_kernel::kernel::actor::{
  logging::{LogLevel, LoggerSpec, LoggersSetup},
  setup::ActorSystemSetup,
  LoggingSettings,
};
use fraktor_examples::{logging_actor, run_example};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

fn main() -> io::Result<()> {
  // Keep INFO events on the event stream and turn off timestamped console logs.
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
    .and(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut kit = ActorTestKit::with_setup("typed-logging", setup);
  let actor = kit.spawn_named(logging_actor(), "logging-actor");
  let expected = "Received message: hello";

  LoggingTestKit::info(expected).expect(kit.system(), || actor.tell("hello".to_owned()));
  kit.shutdown_test_kit();

  run_example(|out| writeln!(out, "Matched INFO: {expected}"))
}
