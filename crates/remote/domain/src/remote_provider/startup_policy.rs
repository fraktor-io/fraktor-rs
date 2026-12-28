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

//! What the provider does at its start, and what it logs later.

use super::{TransportSecurity, UnsafeUseNotice};

/// What the settings of remoting lead to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartupPolicy {
  /// Whether the remote watchers start (`hasClusterOrUseUnsafe`, `RemoteActorRefProvider.scala:176-177, 281-282`).
  pub starts_watchers: bool,
  /// Whether a remote watch or deployment that is dropped is a warning, and not only a debug line
  /// (`warnOnUnsafeRemote`, `:179-182, 397-399`).
  pub warns_of_dropped_use: bool,
  /// Whether the start warns of the direct use of the provider (`:341-347`).
  pub warns_of_direct_use: bool,
  /// What the start says about the features that need a cluster.
  pub unsafe_use: UnsafeUseNotice,
  /// Whether the start warns that messages are not encrypted (`:362-383`).
  pub warns_of_plain_text: bool,
}

impl StartupPolicy {
  /// Reads the settings: `has_cluster` is `settings.HasCluster`, `uses_unsafe` is
  /// `use-unsafe-remote-features-outside-cluster`, `warns_of_unsafe_watch` is `warn-unsafe-watch-outside-cluster`,
  /// and `warns_of_direct_use` is `warn-about-direct-use`.
  #[must_use]
  pub const fn decide(
    has_cluster: bool,
    uses_unsafe: bool,
    warns_of_unsafe_watch: bool,
    warns_of_direct_use: bool,
    security: TransportSecurity,
  ) -> Self {
    Self {
      starts_watchers: has_cluster || uses_unsafe,
      warns_of_dropped_use: !has_cluster && !uses_unsafe && warns_of_unsafe_watch,
      warns_of_direct_use,
      unsafe_use: if has_cluster {
        UnsafeUseNotice::Silent
      } else if uses_unsafe {
        UnsafeUseNotice::EnabledAnyway
      } else {
        UnsafeUseNotice::ClusterRecommended
      },
      warns_of_plain_text: match security {
        | TransportSecurity::Tls => false,
        | TransportSecurity::PlainTcp | TransportSecurity::PlainUdp => true,
      },
    }
  }
}
