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

//! `pekko.stream.materializer.stage-errors-default-log-level` (#2577) and `creation-timeout` (#3022)
//! read from a configuration.

use std::{sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, logging::LogLevel, setup::ActorSystemSetup};
use fraktor_config_kernel::Config;
use fraktor_stream::MaterializerSettingsConfigExt;
use fraktor_stream_kernel::kernel::{
  error::StreamError, materializer::MaterializerSettings, stage_actor::StreamSupervisor,
};

fn read(text: &str) -> Result<MaterializerSettings, StreamError> {
  MaterializerSettings::from_config(&Config::parse_str(text).expect("parse"))
}

#[test]
fn the_configured_level_reaches_the_stream_supervisor() {
  let cases = [
    ("", LogLevel::Error),
    ("pekko.stream.materializer.stage-errors-default-log-level = \"warning\"", LogLevel::Warning),
    ("pekko.stream.materializer { stage-errors-default-log-level = off }", LogLevel::Off),
  ];
  for (text, level) in cases {
    let setup = ActorSystemSetup::empty().with_setup(read(text).expect("valid settings"));
    let system = ActorSystem::with_setup("MaterializerSettingsConfig", Arc::new(ChannelBoundary::new()), setup);
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    assert_eq!(supervisor.stage_errors_default_log_level(), level, "{text}");
  }
}

#[test]
fn a_value_that_names_no_level_is_rejected() {
  let error = read("pekko.stream.materializer.stage-errors-default-log-level = bogus").expect_err("no level");
  assert_eq!(error.to_string(), "invalid pekko.stream.materializer.stage-errors-default-log-level: bogus");
  read("pekko.stream.materializer.stage-errors-default-log-level = [1]").expect_err("no string");
}

#[test]
fn the_creation_timeout_is_read_and_defaults_to_20_seconds() {
  let cases = [
    ("", Duration::from_secs(20)),
    ("pekko.stream.materializer.creation-timeout = 3 seconds", Duration::from_secs(3)),
    ("pekko.stream.materializer { creation-timeout = 250ms }", Duration::from_millis(250)),
  ];
  for (text, timeout) in cases {
    assert_eq!(read(text).expect("valid settings").creation_timeout(), timeout, "{text}");
  }
  read("pekko.stream.materializer.creation-timeout = soon").expect_err("no duration");
}
