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

//! What a provider starts with its system (`RemoteActorRefProvider.scala:235-383`).

use alloc::{
  format,
  string::{String, ToString},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_ref_provider::ActorRefProvider,
    actor_system::ActorSystem,
    address::AddressDisplay,
    error::ConfigurationError,
    logging::{marker::LogMarkerAdapter, LogClass, LogLevel, LogMarker},
    Props,
  },
  sync::Arc as SharedArc,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::remote_provider::UnsafeUseNotice;

use super::{
  daemon_placeholder::DaemonPlaceholder,
  provider_internals::ProviderInternals,
  transport::{RemoteTransport, TransportShutdown},
  RemoteActorRefProviderFactory,
};
use crate::kernel::{
  artery::artery_settings::ArteryTransport,
  shutdown::{RemotingTerminator, RemotingTerminatorInternals},
  sync::Arc,
};

/// What is known once the transport listens.
pub(super) struct ProviderStart {
  pub(super) default_address: Address,
  /// `addressString`, which is asked for often (`:696-704`).
  pub(super) address_string: String,
  /// The actor that watches on behalf of all others. `None` when remote watches are off.
  pub(super) remote_watcher: Option<ActorRef>,
}

impl ProviderStart {
  /// Starts the terminator, the daemon, the transport and the watcher, in the order of Pekko's `init`.
  pub(super) fn run(
    provider: &ProviderInternals,
    factory: &RemoteActorRefProviderFactory,
    system: &ActorSystem,
  ) -> Result<(), ConfigurationError> {
    let weak = provider.system.call_once(|| system.downgrade());
    let start_actor = |props: Props, name: &str| {
      weak
        .system_actor_of(provider.settings.configure_dispatcher(props), name)
        .map_err(|error| ConfigurationError::new(format!("cannot start /system/{name}: {error}")))
    };
    let terminator = start_actor(RemotingTerminator::props(provider.local.system_guardian()), "remoting-terminator")?;
    let daemon = DaemonPlaceholder::new(provider.local.clone(), weak.clone(), terminator.clone());
    let daemon = provider
      .local
      .register_extra_name(DaemonPlaceholder::NAME, move |sender, message| daemon.receive(sender, &message))?;
    let transport: &Arc<dyn RemoteTransport> = {
      let made = factory.make_transport(weak.clone()).map_err(|error| failure("make", &error))?;
      provider.transport.call_once(|| made)
    };
    let shutdown = SharedArc::new(TransportShutdown::new(Arc::clone(transport)));
    terminator.tell(RemotingTerminatorInternals::new(shutdown, daemon), terminator.no_sender());

    Self::warn(provider, system);
    transport.start().map_err(|error| failure("start", &error))?;

    let default_address = transport.default_address().unwrap_or_else(|| provider.local.default_address()).clone();
    let address_string = AddressDisplay::new(&default_address).to_string();
    let remote_watcher = if provider.policy.starts_watchers {
      let props = factory.remote_watcher_props().ok_or_else(|| {
        ConfigurationError::new(String::from("remote watches are on, and the provider has no remote watcher"))
      })?;
      Some(start_actor(props, "remote-watcher")?)
    } else {
      None
    };
    provider.start.call_once(|| Self { default_address, address_string, remote_watcher });
    Ok(())
  }

  /// `warnIfDirectUse`, `warnIfUseUnsafeWithoutCluster` and `warnIfNoTls` (`:341-383`).
  fn warn(provider: &ProviderInternals, system: &ActorSystem) {
    let Some(log) = provider.log() else {
      return;
    };
    let line = |level, text| log.log::<&str>(level, text, &[]);
    if provider.policy.warns_of_direct_use {
      line(
        LogLevel::Warning,
        "Using the 'remote' ActorRefProvider directly, which is a low-level layer. For most use cases, the 'cluster' \
         abstraction on top of remoting is more suitable instead.",
      );
    }
    match provider.policy.unsafe_use {
      | UnsafeUseNotice::Silent => {},
      | UnsafeUseNotice::EnabledAnyway => line(
        LogLevel::Info,
        "Pekko Cluster not in use - enabling unsafe features anyway because \
         `pekko.remote.use-unsafe-remote-features-outside-cluster` has been enabled.",
      ),
      | UnsafeUseNotice::ClusterRecommended => line(
        LogLevel::Warning,
        "Pekko Cluster not in use - Using Pekko Cluster is recommended if you need remote watch and deploy.",
      ),
    }
    if provider.policy.warns_of_plain_text {
      let (name, advice) = match provider.settings.artery.values().transport {
        | ArteryTransport::AeronUdp => ("aeron-udp", "Use 'tls-tcp' transport if encryption is required."),
        | ArteryTransport::Tcp | ArteryTransport::TlsTcp => ("tcp", "Use 'tls-tcp' transport to enable TLS."),
      };
      LogMarkerAdapter::new(system.event_stream(), "RemoteActorRefProvider", LogClass::new(0)).log_with_marker(
        LogMarker::security(),
        LogLevel::Warning,
        "Artery remote is configured without TLS (transport = {}), messages are not encrypted in transit. {} See \
         https://pekko.apache.org/docs/pekko/current/remoting-artery.html#configuring-ssl-tls-for-artery",
        &[name, advice],
      );
    }
  }
}

fn failure(what: &str, error: &super::transport::RemoteTransportError) -> ConfigurationError {
  ConfigurationError::new(format!("cannot {what} the remote transport: {error}"))
}
