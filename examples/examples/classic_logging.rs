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

//! Log from a classic actor and check the DEBUG, INFO and WARNING events it publishes.
//!
//! Teaches:
//! - Handing an actor its own `LogPublisher` with `Props::diagnostic`, the port's form of Pekko's
//!   `Logging(context.system, this)`
//! - Logging at DEBUG from `pre_start`, and at INFO or WARNING (with a `{}` argument) from
//!   `receive`
//! - Checking the published events with `EventFilter` and `FraktorSpec::intercept`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/event/LoggingDocSpec.scala:22-38` (`#my-actor`)
//!
//! Upstream's `MyActor` also logs in `preRestart`; this actor never fails, so the example leaves
//! that hook out.
//!
//! Run:
//! `cargo run -p fraktor-examples --example classic_logging`

use std::io;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::logging::LoggerSpec;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{classic_logging::logging_actor_props, run_example};
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec};

fn main() -> io::Result<()> {
  // Publish DEBUG events on the event stream and turn off timestamped console logs.
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off).with_log_level(LogLevel::Debug))
    .and(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut spec = FraktorSpec::with_setup("classic-logging", setup);
  let sender = spec.test_actor();

  let starting = EventFilter::debug().with_message("Starting").with_occurrences(1);
  let actor = spec.intercept(&starting, |spec| spec.system_mut().actor_of(logging_actor_props()));
  let received = EventFilter::info().with_message("Received test").with_occurrences(1);
  spec.intercept(&received, |_| actor.tell("test", sender.clone()));
  let unknown = EventFilter::warning().with_message("Received unknown message: hello").with_occurrences(1);
  spec.intercept(&unknown, |_| actor.tell("hello", sender));
  spec.terminate();

  run_example(|out| {
    writeln!(out, "Matched DEBUG: Starting")?;
    writeln!(out, "Matched INFO: Received test")?;
    writeln!(out, "Matched WARNING: Received unknown message: hello")
  })
}
