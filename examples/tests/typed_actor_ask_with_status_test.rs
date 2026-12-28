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

//! Checks the actors of the typed `ActorContext::ask_with_status` example.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_examples::typed_actor_ask_with_status::{dave, hal, DaveCommand, DoorRequest, HalRequest};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
}

fn spawn_dave(
  kit: &ActorTestKit,
  hal: ActorRef<HalRequest>,
  timeout: Duration,
) -> (ActorRef<DaveCommand>, TestProbe<String>) {
  let responses = kit.create_test_probe::<String>();
  let dave = kit.spawn_named(dave(hal, timeout, responses.actor_ref().clone()), "dave");
  (dave, responses)
}

#[test]
fn a_success_reply_becomes_its_payload() {
  let mut kit = quiet_kit("typed-actor-ask-with-status-success");
  let hal = kit.spawn_named(hal(), "hal");
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  let (dave, responses) = spawn_dave(&kit, hal, timeout);

  dave.tell(DaveCommand::Request(DoorRequest::CheckStatus));
  assert_eq!(responses.receive_message(), "Door status: closed");

  kit.shutdown_test_kit();
}

#[test]
fn an_error_message_reply_becomes_a_denial() {
  let mut kit = quiet_kit("typed-actor-ask-with-status-denied");
  let hal = kit.spawn_named(hal(), "hal");
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  let (dave, responses) = spawn_dave(&kit, hal, timeout);

  dave.tell(DaveCommand::Request(DoorRequest::Open));
  assert_eq!(responses.receive_message(), "Request denied: Opening the pod bay doors is not permitted.");

  kit.shutdown_test_kit();
}

#[test]
fn a_timed_out_ask_becomes_a_failure_not_a_denial() {
  let mut kit = quiet_kit("typed-actor-ask-with-status-timeout");
  let silent_hal = kit.spawn_named(Behaviors::ignore::<HalRequest>(), "silent-hal");
  let timeout = kit.test_kit_settings().dilated(Duration::from_millis(100));
  let (dave, responses) = spawn_dave(&kit, silent_hal, timeout);

  dave.tell(DaveCommand::Request(DoorRequest::CheckStatus));
  let response = responses.receive_message();
  assert!(response.starts_with("Request failed: "), "unexpected response: {response}");

  kit.shutdown_test_kit();
}
