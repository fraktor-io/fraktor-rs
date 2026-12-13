// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The input of the coordinated shutdown settings.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  string::{String, ToString},
  vec::Vec,
};
use core::{any::TypeId, time::Duration};

use crate::kernel::actor::actor_system::coordinated_shutdown::{
  ClusterDowningReason, ClusterJoinUnsuccessfulReason, ShutdownPhaseConfig, ShutdownReasonOverride,
};

/// The phases of `reference.conf` in their order: the name, the phase it
/// depends on, and the timeout when it is not the default one.
const REFERENCE_PHASES: [(&str, Option<&str>, Option<Duration>); 12] = [
  ("before-service-unbind", None, None),
  ("service-unbind", Some("before-service-unbind"), None),
  ("service-requests-done", Some("service-unbind"), None),
  ("service-stop", Some("service-requests-done"), None),
  ("before-cluster-shutdown", Some("service-stop"), None),
  ("cluster-sharding-shutdown-region", Some("before-cluster-shutdown"), Some(Duration::from_secs(10))),
  ("cluster-leave", Some("cluster-sharding-shutdown-region"), None),
  ("cluster-exiting", Some("cluster-leave"), Some(Duration::from_secs(10))),
  ("cluster-exiting-done", Some("cluster-exiting"), None),
  ("cluster-shutdown", Some("cluster-exiting-done"), None),
  ("before-actor-system-terminate", Some("cluster-shutdown"), None),
  ("actor-system-terminate", Some("before-actor-system-terminate"), Some(Duration::from_secs(10))),
];

/// The input of `pekko.coordinated-shutdown`, before it is validated.
///
/// Mirrors the `pekko.coordinated-shutdown` section of `reference.conf`
/// (`actor/src/main/resources/reference.conf:1297-1451`), which
/// [`default`](Self::default) reproduces. The port has no configuration
/// layer, so the values are written as fields and converted into
/// [`CoordinatedShutdownSettings`](super::CoordinatedShutdownSettings) with
/// `TryFrom`, which applies the defaults, orders the phases and rejects the
/// combinations the original rejects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoordinatedShutdownConfig {
  /// The timeout of a phase that names none (`default-phase-timeout`).
  pub default_phase_timeout: Duration,
  /// Whether the last phase terminates the actor system
  /// (`terminate-actor-system`).
  pub terminate_actor_system: bool,
  /// How long `ActorSystem::close` waits for the system to end
  /// (`close-actor-system-timeout`).
  pub close_actor_system_timeout: Duration,
  /// Whether the process exits after the shutdown (`exit-jvm`).
  pub exit_process: bool,
  /// The exit code of the process when it exits (`exit-code`).
  pub exit_code: i32,
  /// Whether a shutdown hook of the process runs the coordinated shutdown
  /// (`run-by-jvm-shutdown-hook`).
  pub run_by_shutdown_hook: bool,
  /// Whether terminating the actor system runs the coordinated shutdown
  /// (`run-by-actor-system-terminate`).
  pub run_by_actor_system_terminate: bool,
  /// The overrides for each reason, keyed by the reason's type
  /// (`reason-overrides`).
  pub reason_overrides: BTreeMap<TypeId, ShutdownReasonOverride>,
  /// The phases by name (`phases`).
  pub phases: BTreeMap<String, ShutdownPhaseConfig>,
}

impl CoordinatedShutdownConfig {
  /// Returns the phase names of `reference.conf` in their dependency order.
  pub(super) fn reference_ordered_phase_names() -> Vec<String> {
    REFERENCE_PHASES.iter().map(|&(name, _, _)| String::from(name)).collect()
  }
}

impl Default for CoordinatedShutdownConfig {
  fn default() -> Self {
    let downing_exit = ShutdownReasonOverride { exit_code: Some(-1), ..ShutdownReasonOverride::default() };
    Self {
      default_phase_timeout: Duration::from_secs(5),
      terminate_actor_system: true,
      close_actor_system_timeout: Duration::from_secs(60),
      exit_process: false,
      exit_code: 0,
      run_by_shutdown_hook: true,
      run_by_actor_system_terminate: true,
      reason_overrides: BTreeMap::from([
        (TypeId::of::<ClusterDowningReason>(), downing_exit),
        (TypeId::of::<ClusterJoinUnsuccessfulReason>(), downing_exit),
      ]),
      phases: REFERENCE_PHASES
        .iter()
        .map(|&(name, depends_on, timeout)| {
          let phase = ShutdownPhaseConfig {
            depends_on: depends_on.into_iter().map(ToString::to_string).collect::<BTreeSet<_>>(),
            timeout,
            ..ShutdownPhaseConfig::default()
          };
          (name.to_string(), phase)
        })
        .collect(),
    }
  }
}
