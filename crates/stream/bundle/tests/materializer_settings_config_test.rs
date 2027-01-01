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

/// Reads `creation-timeout` through `shared.timeout`, where `shared` has the layers of `shared`, lowest first.
///
/// `pekko` is resolved before `shared`, so the lookup has to go through the unresolved layers.
fn timeout_through(others: &str, shared: [&str; 3]) -> Duration {
  let [lowest, middle, highest] = shared;
  let text = format!(
    "pekko.stream.materializer.creation-timeout = ${{?shared.timeout}}\n{others}\n\
     shared = {lowest}\nshared = {middle}\nshared = {highest}"
  );
  let config = Config::parse_str(&text).expect("parse").resolve().unwrap_or_else(|error| panic!("{text}: {error}"));
  MaterializerSettings::from_config(&config).expect("valid settings").creation_timeout()
}

/// A value that is no object hides the layers below it (`HOCON.md:208-213` of `config` v1.4.9), and what is hidden is
/// never evaluated (`HOCON.md:778-780`). The concatenation of an object and a list down there is no error (#3699).
#[test]
fn a_lookup_stops_at_a_layer_that_is_no_object() {
  const HIDDEN: &str = "{ other = 1 } ${?extra}";
  const TOP: &str = "{ timeout = 3 seconds }";
  for (others, barrier) in [
    ("extra = [1]", "${extra}"),
    ("extra = 5", "${extra}"),
    ("extra = null", "${extra}"),
    ("extra = [1], link = ${extra}", "${link}"),
    ("extra = [1]", "[7] ${extra}"),
    ("extra = [1]", "[7]"),
    ("extra = [1]", "7"),
    ("extra = [1]", "null"),
  ] {
    assert_eq!(timeout_through(others, [HIDDEN, barrier, TOP]), Duration::from_secs(3), "{others}, {barrier}");
  }
}

/// The same when the layers belong to a nested key, and the path goes on below it.
#[test]
fn a_nested_lookup_stops_at_a_layer_that_is_no_object() {
  let text = "pekko.stream.materializer.creation-timeout = ${?shared.stream.limits.timeout}\n\
              extra = [1]\n\
              shared.stream = { other = 1 } ${?extra}\n\
              shared.stream = ${extra}\n\
              shared.stream = { limits { timeout = 3 seconds } }";
  let config = Config::parse_str(text).expect("parse").resolve().expect("the concatenation is hidden");
  assert_eq!(MaterializerSettings::from_config(&config).expect("settings").creation_timeout(), Duration::from_secs(3));
}

/// The barrier hides a value as well, and an object in its place does not.
#[test]
fn only_a_layer_that_is_no_object_hides_the_lower_layers() {
  const LOWEST: &str = "{ timeout = 3 seconds } ${?extra}";
  for (others, middle, timeout) in [
    ("extra { a = 1 }", "${extra}", Duration::from_secs(3)),
    ("extra { a = 1 }, link { b = 1 }", "${link}", Duration::from_secs(3)),
    ("extra { a = 1 }", "{ b = 1 }", Duration::from_secs(3)),
    ("extra { a = 1 }, link = [1]", "${link}", Duration::from_secs(20)),
    ("extra { a = 1 }, link = null", "${link}", Duration::from_secs(20)),
    ("extra { a = 1 }", "7", Duration::from_secs(20)),
  ] {
    assert_eq!(timeout_through(others, [LOWEST, middle, "{ c = 1 }"]), timeout, "{others}, {middle}");
  }
}
