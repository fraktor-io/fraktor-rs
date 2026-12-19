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

//! Checks the logs emitted by the typed logging example's actors.

use std::collections::BTreeMap;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel as KernelLogLevel;
use fraktor_examples::typed_logging::{
  ascii_validator, backend_manager_with_mdc, logging_actor, named_logger_actor, placeholder_actor, tagged_parent,
  traced_backend_manager, BackendCommand, NonAsciiInput, BACKEND_LOGGER_NAME, PROCESSING_TAG, VALIDATION_MARKER,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

fn debug_kit(name: &str) -> ActorTestKit {
  let kit = ActorTestKit::new(name);
  kit.system().classic().event_stream().set_log_level(KernelLogLevel::Debug);
  kit
}

fn mdc(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
  entries.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())).collect()
}

#[test]
fn logs_each_received_payload_at_info() {
  let mut kit = ActorTestKit::new("typed-logging-test");
  let actor = kit.spawn_named(logging_actor(), "logging-actor");

  for (payload, expected) in [("hello", "Received message: hello"), ("goodbye", "Received message: goodbye")] {
    LoggingTestKit::info(expected).expect(kit.system(), || actor.tell(payload.to_owned()));
  }

  kit.shutdown_test_kit();
}

#[test]
fn logs_under_the_logger_name_set_in_setup() {
  let mut kit = debug_kit("typed-logging-logger-name");

  let actor = LoggingTestKit::info("Starting up")
    .with_logger_name(BACKEND_LOGGER_NAME)
    .expect(kit.system(), || kit.spawn_named(named_logger_actor(), "backend-manager"));
  LoggingTestKit::debug("Received message: ping")
    .with_logger_name(BACKEND_LOGGER_NAME)
    .expect(kit.system(), || actor.tell("ping".to_owned()));

  kit.shutdown_test_kit();
}

#[test]
fn fills_placeholders_with_info2_and_info_n() {
  let mut kit = ActorTestKit::new("typed-logging-placeholders");
  let actor = kit.spawn_named(placeholder_actor(), "placeholder");

  LoggingTestKit::info("placeholder received message: abcdefghijklmnop")
    .expect(kit.system(), || actor.tell("abcdefghijklmnop".to_owned()));
  LoggingTestKit::empty()
    .with_message_regex("^placeholder received message of size 16 starting with: abcdefghij$")
    .expect(kit.system(), || actor.tell("abcdefghijklmnop".to_owned()));

  kit.shutdown_test_kit();
}

#[test]
fn log_messages_logs_each_command_at_trace() {
  let mut kit = debug_kit("typed-logging-log-messages");
  let actor = kit.spawn_named(traced_backend_manager(), "traced-backend");
  let expected = format!("actor [{}] received message: BackendCommand(id-1)", actor.path());

  LoggingTestKit::trace(expected).expect(kit.system(), || actor.tell(BackendCommand::new("id-1")));

  kit.shutdown_test_kit();
}

#[test]
fn with_mdc_adds_static_and_per_message_entries() {
  let mut kit = ActorTestKit::new("typed-logging-with-mdc");
  let actor = kit.spawn_named(backend_manager_with_mdc("t0".to_owned()), "mdc-backend");

  for identifier in ["id-1", "id-2"] {
    LoggingTestKit::info(format!("Handling {identifier}"))
      .with_mdc(mdc(&[("startTime", "t0"), ("identifier", identifier)]))
      .expect(kit.system(), || actor.tell(BackendCommand::new(identifier)));
  }

  kit.shutdown_test_kit();
}

#[test]
fn spawned_child_logs_with_its_actor_tags() {
  let mut kit = ActorTestKit::new("typed-logging-tags");

  LoggingTestKit::info("Processing started")
    .with_mdc(mdc(&[("pekkoTags", PROCESSING_TAG)]))
    .expect(kit.system(), || kit.spawn_named(tagged_parent(), "tagged-parent"));

  kit.shutdown_test_kit();
}

#[test]
fn rejections_match_cause_regex_marker_and_occurrences() {
  let mut kit = ActorTestKit::new("typed-logging-criteria");
  let actor = kit.spawn_named(ascii_validator(), "ascii-validator");

  LoggingTestKit::error_cause::<NonAsciiInput>()
    .with_message_regex(".*was rejected.*expecting ascii input.*")
    .with_custom(|event| event.marker() == Some(VALIDATION_MARKER))
    .with_occurrences(2)
    .expect(kit.system(), || {
      actor.tell("hellö".to_owned());
      actor.tell("hejdå".to_owned());
    });
  LoggingTestKit::error("was rejected").with_occurrences(0).expect(kit.system(), || actor.tell("hello".to_owned()));

  kit.shutdown_test_kit();
}
