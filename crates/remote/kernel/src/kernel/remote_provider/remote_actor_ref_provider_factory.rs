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

//! What makes the remote provider of a system.

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref_provider::{ActorRefProvider, ActorRefProviderFactory, LocalActorRefProvider},
    actor_system::WeakActorSystem,
    error::ConfigurationError,
    Props,
  },
  sync::Arc,
};

use super::{
  transport::{RemoteTransport, RemoteTransportError},
  RemoteActorRefProvider, RemoteSettings,
};

type MakeTransport = dyn Fn(WeakActorSystem) -> Result<Arc<dyn RemoteTransport>, RemoteTransportError> + Send + Sync;

/// Makes a [`RemoteActorRefProvider`] for each system that is given this factory with
/// `BootstrapSetup::with_actor_ref_provider_factory`.
///
/// Pekko's provider names the classes of its transports itself (`RemoteActorRefProvider.scala:262-268`).
/// The kernel has no sockets, so the caller gives what makes the transport.
#[derive(Clone)]
pub struct RemoteActorRefProviderFactory {
  settings: RemoteSettings,
  transport: Arc<MakeTransport>,
  remote_watcher: Option<Props>,
}

impl RemoteActorRefProviderFactory {
  /// A factory for `settings`, whose transports `transport` makes while a system starts.
  ///
  /// `transport` gets the system that the transport belongs to, which a transport must not keep alive.
  #[must_use]
  pub fn new<F>(settings: RemoteSettings, transport: F) -> Self
  where
    F: Fn(WeakActorSystem) -> Result<Arc<dyn RemoteTransport>, RemoteTransportError> + Send + Sync + 'static,
  {
    Self { settings, transport: Arc::from(Box::new(transport) as Box<MakeTransport>), remote_watcher: None }
  }

  /// Names the actor that takes `WatchRemote` and `UnwatchRemote` for all others (`createRemoteWatcher`,
  /// `RemoteActorRefProvider.scala:318-323`).
  ///
  /// The settings decide whether it starts. A system whose settings turn remote watches on does not start
  /// without it.
  #[must_use]
  pub fn with_remote_watcher(mut self, props: Props) -> Self {
    self.remote_watcher = Some(props);
    self
  }

  pub(super) fn make_transport(
    &self,
    system: WeakActorSystem,
  ) -> Result<Arc<dyn RemoteTransport>, RemoteTransportError> {
    (self.transport)(system)
  }

  pub(super) fn remote_watcher_props(&self) -> Option<Props> {
    self.remote_watcher.clone()
  }
}

impl ActorRefProviderFactory for RemoteActorRefProviderFactory {
  fn create(&self, local: LocalActorRefProvider) -> Result<Arc<dyn ActorRefProvider>, ConfigurationError> {
    let provider = RemoteActorRefProvider::new(local, self.settings.clone(), self.clone());
    Ok(Arc::from(Box::new(provider) as Box<dyn ActorRefProvider>))
  }
}
