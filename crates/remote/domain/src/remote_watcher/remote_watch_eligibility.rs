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

//! Provider policy for remote watch registration and removal.

/// Whether a remote watch operation can use the provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteWatchEligibility {
  /// Cluster membership or explicit permission enables remote death watch.
  Allowed,
  /// The provider must warn and leave the watch table alone.
  DeniedOutsideCluster,
}

impl RemoteWatchEligibility {
  /// Applies the provider policy in `RemoteActorRefProvider.scala:176-177,315-316`.
  #[must_use]
  pub const fn decide(has_cluster: bool, allow_unsafe_outside_cluster: bool) -> Self {
    if has_cluster || allow_unsafe_outside_cluster {
      Self::Allowed
    } else {
      Self::DeniedOutsideCluster
    }
  }
}
