// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Checks the backoff supervision of the typed supervision backoff example.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::typed_supervision_backoff::{backoff_health_responder, Command, RestartEvent};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

fn restart_delay(events: &TestProbe<RestartEvent>) -> Duration {
  let RestartEvent::PreRestart(failed_at) = events.receive_message() else {
    panic!("expected PreRestart after the failure");
  };
  let RestartEvent::Started(started_at) = events.receive_message() else {
    panic!("expected the actor to start again");
  };
  started_at.duration_since(failed_at)
}

#[test]
fn consecutive_restarts_wait_for_a_doubling_backoff_and_the_service_recovers() {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-supervision-backoff-test", setup);
  let events = kit.create_test_probe::<RestartEvent>();
  let settings = kit.test_kit_settings();
  let minimum = settings.dilated(Duration::from_millis(200));
  let maximum = settings.dilated(Duration::from_secs(1));
  let reset_after = settings.dilated(Duration::from_secs(30));
  let responder = kit.spawn_named(
    backoff_health_responder(events.actor_ref().clone(), minimum, maximum, reset_after),
    "health-responder",
  );
  assert!(matches!(events.receive_message(), RestartEvent::Started(_)));

  responder.tell(Command::Fail);
  let first = restart_delay(&events);
  assert!(first >= minimum, "first restart after {first:?}, before {minimum:?}");
  responder.tell(Command::Fail);
  let second = restart_delay(&events);
  assert!(second >= minimum * 2, "second restart after {second:?}, before {:?}", minimum * 2);

  let health = kit.create_test_probe::<&'static str>();
  responder.tell(Command::CheckHealth(health.actor_ref().clone()));
  health.expect_message("ready");

  kit.shutdown_test_kit();
}
