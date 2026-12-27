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

//! Remote watch settings from `pekko.remote.watch-failure-detector`.

use core::time::Duration;

/// Timing and provider configuration for a local remote watcher.
#[derive(Debug, Clone, Copy)]
pub struct RemoteWatcherSettings {
  /// Delay between probes, including the delay before the first probe.
  pub heartbeat_interval: Duration,
  /// Delay between failure detector scans.
  pub unreachable_reaper_interval: Duration,
  /// Grace period before an unanswered probe starts failure detection.
  pub heartbeat_expected_response_after: Duration,
  /// Whether the provider explicitly permits unsafe watches outside a cluster.
  pub use_unsafe_remote_features_outside_cluster: bool,
  /// Whether the provider participates in a cluster.
  pub has_cluster: bool,
}

impl Default for RemoteWatcherSettings {
  fn default() -> Self {
    Self {
      heartbeat_interval: Duration::from_secs(1),
      unreachable_reaper_interval: Duration::from_secs(1),
      heartbeat_expected_response_after: Duration::from_secs(1),
      use_unsafe_remote_features_outside_cluster: false,
      has_cluster: false,
    }
  }
}
