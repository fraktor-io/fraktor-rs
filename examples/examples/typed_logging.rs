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

//! Log from typed actors and check each log with `LoggingTestKit`.
//!
//! Teaches:
//! - Logging through `ActorContext::log` (`#context-log`) and checking it with `LoggingTestKit`
//!   (`#test-logging`)
//! - Renaming the actor's logger with `set_logger_name` (`#logger-name`)
//! - Filling `{}` placeholders with `LoggerOps::info2` and `LoggerOps::info_n` (`#info2`, `#infoN`)
//! - Logging every message with `Behaviors::log_messages_with_options` (`#logMessages`)
//! - Adding MDC entries with `Behaviors::with_mdc` (`#withMdc`)
//! - Spawning a child with `ActorTags`, which appear as the `pekkoTags` MDC entry (`#tags`)
//! - Combining cause, regex, marker, and occurrence criteria in `LoggingTestKit`
//!   (`#test-logging-criteria`)
//!
//! Based on Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/LoggingDocExamples.scala`.
//! `#logger-factory` is not ported: it creates a named SLF4J logger outside any actor, and the
//! nearest fraktor API is the system logger `ActorSystem::log`.
//!
//! Run with `cargo run -p fraktor-examples --example typed_logging`.

use std::{collections::BTreeMap, io};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::logging::LoggerSpec;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  run_example,
  typed_logging::{
    ascii_validator, backend_worker_with_mdc, logging_actor, named_logger_actor, placeholder_actor, tagged_parent,
    traced_backend_worker, BackendCommand, NonAsciiInput, BACKEND_LOGGER_NAME, PROCESSING_TAG, VALIDATION_MARKER,
  },
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

fn check_context_log(kit: &mut ActorTestKit) -> String {
  let actor = kit.spawn_named(logging_actor(), "logging-actor");
  let expected = "Received message: hello";
  LoggingTestKit::info(expected).expect(kit.system(), || actor.tell("hello".to_owned()));
  format!("Matched INFO: {expected}")
}

fn check_logger_name(kit: &mut ActorTestKit) -> String {
  LoggingTestKit::info("Starting up")
    .with_logger_name(BACKEND_LOGGER_NAME)
    .expect(kit.system(), || kit.spawn_named(named_logger_actor(), "backend-manager"));
  format!("Matched INFO from logger {BACKEND_LOGGER_NAME}: Starting up")
}

fn check_placeholders(kit: &mut ActorTestKit) -> String {
  let actor = kit.spawn_named(placeholder_actor(), "placeholder");
  let expected = "placeholder received message of size 16 starting with: abcdefghij";
  LoggingTestKit::info(expected).expect(kit.system(), || actor.tell("abcdefghijklmnop".to_owned()));
  format!("Matched INFO: {expected}")
}

fn check_log_messages(kit: &mut ActorTestKit) -> String {
  let actor = kit.spawn_named(traced_backend_worker(), "traced-backend");
  let expected = format!("actor [{}] received message: BackendCommand(id-1)", actor.path());
  LoggingTestKit::trace(expected).expect(kit.system(), || actor.tell(BackendCommand::new("id-1")));
  "Matched TRACE: received message: BackendCommand(id-1)".to_owned()
}

fn check_with_mdc(kit: &mut ActorTestKit) -> String {
  let actor = kit.spawn_named(backend_worker_with_mdc("t0".to_owned()), "mdc-backend");
  let mdc = BTreeMap::from([("startTime".to_owned(), "t0".to_owned()), ("identifier".to_owned(), "id-2".to_owned())]);
  LoggingTestKit::info("Handling id-2").with_mdc(mdc).expect(kit.system(), || actor.tell(BackendCommand::new("id-2")));
  "Matched INFO with MDC startTime=t0 identifier=id-2: Handling id-2".to_owned()
}

fn check_tags(kit: &mut ActorTestKit) -> String {
  let mdc = BTreeMap::from([("pekkoTags".to_owned(), PROCESSING_TAG.to_owned())]);
  LoggingTestKit::info("Processing started")
    .with_mdc(mdc)
    .expect(kit.system(), || kit.spawn_named(tagged_parent(), "tagged-parent"));
  format!("Matched INFO with pekkoTags={PROCESSING_TAG}: Processing started")
}

fn check_criteria(kit: &mut ActorTestKit) -> String {
  let actor = kit.spawn_named(ascii_validator(), "ascii-validator");
  LoggingTestKit::error_cause::<NonAsciiInput>()
    .with_message_regex(".*was rejected.*expecting ascii input.*")
    .with_custom(|event| event.marker() == Some(VALIDATION_MARKER))
    .with_occurrences(2)
    .expect(kit.system(), || {
      actor.tell("hellö".to_owned());
      actor.tell("hejdå".to_owned());
    });
  format!("Matched 2 ERRORs with cause NonAsciiInput and marker {VALIDATION_MARKER}")
}

fn main() -> io::Result<()> {
  // Keep log events on the event stream and turn off timestamped console logs.
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
    .and(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut kit = ActorTestKit::with_setup("typed-logging", setup);
  kit.system().classic().event_stream().set_log_level(LogLevel::Debug);

  let checks: [fn(&mut ActorTestKit) -> String; 7] = [
    check_context_log,
    check_logger_name,
    check_placeholders,
    check_log_messages,
    check_with_mdc,
    check_tags,
    check_criteria,
  ];
  let lines: Vec<String> = checks.iter().map(|check| check(&mut kit)).collect();
  kit.shutdown_test_kit();

  run_example(|out| lines.iter().try_for_each(|line| writeln!(out, "{line}")))
}
