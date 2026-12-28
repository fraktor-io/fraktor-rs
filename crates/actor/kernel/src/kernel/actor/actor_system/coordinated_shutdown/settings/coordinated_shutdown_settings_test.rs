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

//! Unit tests for the coordinated shutdown settings.

use alloc::{collections::BTreeMap, string::String};
use core::{any::TypeId, time::Duration};

use super::CoordinatedShutdownSettings;
use crate::kernel::{
  actor::actor_system::coordinated_shutdown::{
    settings::CoordinatedShutdownConfig, ClusterDowningReason, ClusterJoinUnsuccessfulReason, Reason,
    ShutdownPhaseConfig, ShutdownReasonOverride,
  },
  actor::setup::ActorSystemSetup,
};

#[derive(Debug)]
struct LeavingReason;

impl Reason for LeavingReason {}

#[test]
fn close_actor_system_timeout_defaults_to_reference_conf() {
  assert_eq!(CoordinatedShutdownSettings::defaults().close_actor_system_timeout(), Duration::from_secs(60));
  assert_eq!(CoordinatedShutdownSettings::default(), CoordinatedShutdownSettings::defaults());
}

#[test]
fn close_actor_system_timeout_is_read_back_from_a_setup() {
  let settings = CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(Duration::from_millis(250));
  let setup = ActorSystemSetup::empty().with_setup(settings);

  assert_eq!(
    setup.get::<CoordinatedShutdownSettings>().map(CoordinatedShutdownSettings::close_actor_system_timeout),
    Some(Duration::from_millis(250))
  );
}

#[test]
fn defaults_are_the_validated_default_config() {
  assert_eq!(
    CoordinatedShutdownSettings::try_from(CoordinatedShutdownConfig::default()),
    Ok(CoordinatedShutdownSettings::defaults())
  );
}

#[test]
fn a_reason_override_replaces_only_the_values_it_names() {
  let mut config = CoordinatedShutdownConfig { exit_process: true, ..CoordinatedShutdownConfig::default() };
  config.reason_overrides.insert(
    TypeId::of::<LeavingReason>(),
    ShutdownReasonOverride {
      terminate_actor_system: Some(false),
      exit_code: Some(3),
      ..ShutdownReasonOverride::default()
    },
  );
  let settings = CoordinatedShutdownSettings::try_from(config).expect("valid settings");

  assert!(!settings.terminate_actor_system(Some(&LeavingReason)));
  assert!(settings.exit_process(Some(&LeavingReason)));
  assert_eq!(settings.exit_code(Some(&LeavingReason)), 3);
  assert!(settings.terminate_actor_system(None));
  assert_eq!(settings.exit_code(Some(&ClusterJoinUnsuccessfulReason)), -1);
  assert!(settings.terminate_actor_system(Some(&ClusterDowningReason)));
}

#[test]
fn a_phase_timeout_is_read_in_whole_milliseconds() {
  let config = CoordinatedShutdownConfig {
    phases: BTreeMap::from([(
      String::from("a"),
      ShutdownPhaseConfig { timeout: Some(Duration::from_micros(1_500)), ..ShutdownPhaseConfig::default() },
    )]),
    ..CoordinatedShutdownConfig::default()
  };
  let settings = CoordinatedShutdownSettings::try_from(config).expect("valid settings");

  assert_eq!(settings.phases()["a"].timeout(), Duration::from_millis(1));
}
