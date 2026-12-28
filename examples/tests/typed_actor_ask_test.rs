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

//! Checks the actors of the typed `ActorContext::ask` example.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_examples::typed_actor_ask::{dave, hal, AdaptedResponse, OpenPodBayDoors};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
}

#[test]
fn dave_adapts_both_replies_and_correlates_the_second_by_request_id() {
  let mut kit = quiet_kit("typed-actor-ask-replies");
  let hal = kit.spawn_named(hal(), "hal");
  let responses = kit.create_test_probe::<AdaptedResponse>();
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  drop(kit.spawn_named(dave(hal, timeout, responses.actor_ref().clone()), "dave"));

  let mut replies = responses.receive_messages(2);
  replies.sort_by_key(|reply| reply.request_id);
  assert_eq!(
    replies,
    vec![
      AdaptedResponse { request_id: None, message: "The pod bay doors will stay closed." },
      AdaptedResponse { request_id: Some(1), message: "The pod bay doors will stay closed." },
    ]
  );

  kit.shutdown_test_kit();
}

#[test]
fn dave_adapts_a_timed_out_ask_into_request_failed() {
  let mut kit = quiet_kit("typed-actor-ask-timeout");
  let silent_hal = kit.spawn_named(Behaviors::ignore::<OpenPodBayDoors>(), "silent-hal");
  let responses = kit.create_test_probe::<AdaptedResponse>();
  let timeout = kit.test_kit_settings().dilated(Duration::from_millis(100));
  drop(kit.spawn_named(dave(silent_hal, timeout, responses.actor_ref().clone()), "dave"));

  let mut replies = responses.receive_messages(2);
  replies.sort_by_key(|reply| reply.request_id);
  assert_eq!(
    replies,
    vec![
      AdaptedResponse { request_id: None, message: "Request failed" },
      AdaptedResponse { request_id: Some(1), message: "Request failed" },
    ]
  );

  kit.shutdown_test_kit();
}
