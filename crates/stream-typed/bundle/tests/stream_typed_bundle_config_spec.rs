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

//! `StreamTypedBundle::actor_system_setup` on a running typed actor system (#3426).

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_config_kernel::Config;
use fraktor_stream_kernel::kernel::materializer::MaterializerSettings;
use fraktor_stream_typed::StreamTypedBundle;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[test]
fn the_configured_settings_reach_the_materializers_of_the_system() {
  let cases = [
    ("", LogLevel::Error, Duration::from_secs(20)),
    ("pekko.stream.materializer.stage-errors-default-log-level = off", LogLevel::Off, Duration::from_secs(20)),
    ("pekko.stream.materializer.creation-timeout = 7 seconds", LogLevel::Error, Duration::from_secs(7)),
    (
      "pekko.stream.materializer { stage-errors-default-log-level = warning, creation-timeout = 9s }",
      LogLevel::Warning,
      Duration::from_secs(9),
    ),
  ];
  for (text, level, creation_timeout) in cases {
    let config = Config::parse_str(text).expect("a valid configuration");
    let setup = StreamTypedBundle::actor_system_setup(&config).expect("valid settings");
    let mut kit = ActorTestKit::with_setup("StreamTypedBundleConfig", setup);

    let materializer = StreamTypedBundle::system_materializer(kit.system()).expect("system materializer");

    let supervisor = materializer.stream_materializer().supervisor().expect("stream supervisor");
    assert_eq!(supervisor.stage_errors_default_log_level(), level, "{text}");
    let settings = kit.system().settings().setup().get::<MaterializerSettings>().copied().expect("the settings");
    assert_eq!(settings.creation_timeout(), creation_timeout, "{text}");
    kit.shutdown_test_kit();
  }
}

#[test]
fn a_setting_of_the_wrong_kind_is_rejected() {
  for (text, reason) in [
    (
      "pekko.stream.materializer.stage-errors-default-log-level = bogus",
      "invalid pekko.stream.materializer.stage-errors-default-log-level: bogus",
    ),
    ("pekko.stream.materializer.creation-timeout = soon", "creation-timeout"),
  ] {
    let config = Config::parse_str(text).expect("a valid configuration");
    let error = StreamTypedBundle::actor_system_setup(&config).expect_err("the settings are rejected");
    assert!(error.to_string().contains(reason), "{text}: {error}");
  }
}
