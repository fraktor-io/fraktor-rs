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

//! What the provider reads of `pekko.remote` (`RemoteSettings.scala`).

use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_remote_kernel_domain::remote_provider::{StartupPolicy, TransportSecurity};

use crate::kernel::artery::artery_settings::{ArterySettings, ArteryTransport};

/// The settings of a remote provider. [`Default`] has the values of Pekko's `reference.conf`.
#[derive(Clone, Debug)]
pub struct RemoteSettings {
  /// The settings of the transport (`pekko.remote.artery`). Their dispatcher runs the actors of remoting
  /// as well, so the system must have it.
  pub artery: ArterySettings,
  /// Whether the start warns that a cluster is the better choice (`warn-about-direct-use`).
  pub warn_about_direct_use: bool,
  /// Whether remote watch and deployment work without a cluster
  /// (`use-unsafe-remote-features-outside-cluster`).
  pub use_unsafe_remote_features_outside_cluster: bool,
  /// Whether a remote watch that is dropped is a warning (`warn-unsafe-watch-outside-cluster`).
  pub warn_unsafe_watch_outside_cluster: bool,
  /// Whether the system is part of a cluster (`ActorSystem.Settings.HasCluster`).
  pub has_cluster: bool,
}

impl Default for RemoteSettings {
  fn default() -> Self {
    Self {
      artery: ArterySettings::default(),
      warn_about_direct_use: true,
      use_unsafe_remote_features_outside_cluster: false,
      warn_unsafe_watch_outside_cluster: true,
      has_cluster: false,
    }
  }
}

impl RemoteSettings {
  /// Puts an actor of remoting on the dispatcher of these settings (`RemoteSettings.scala:82-87`). An empty
  /// name leaves the default one.
  #[must_use]
  pub fn configure_dispatcher(&self, props: Props) -> Props {
    let dispatcher = &self.artery.advanced().values().dispatcher;
    if dispatcher.is_empty() {
      return props;
    }
    props.with_dispatcher(dispatcher)
  }

  pub(super) fn startup_policy(&self) -> StartupPolicy {
    StartupPolicy::decide(
      self.has_cluster,
      self.use_unsafe_remote_features_outside_cluster,
      self.warn_unsafe_watch_outside_cluster,
      self.warn_about_direct_use,
      match self.artery.values().transport {
        | ArteryTransport::TlsTcp => TransportSecurity::Tls,
        | ArteryTransport::Tcp => TransportSecurity::PlainTcp,
        | ArteryTransport::AeronUdp => TransportSecurity::PlainUdp,
      },
    )
  }
}
