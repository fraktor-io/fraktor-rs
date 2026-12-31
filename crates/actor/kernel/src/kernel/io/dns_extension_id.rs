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

//! The id of the DNS extension.

use super::dns::SimpleDnsCache;
use super::DnsExt;
use crate::kernel::{
  actor::{
    actor_system::{ActorSystem, WeakActorSystem},
    extension::{ExtensionError, ExtensionId},
    Props,
  },
  dispatch::INTERNAL_DISPATCHER_ID,
  sync::Arc,
};

/// The id of the DNS extension, with the cache and the recipe of the manager.
///
/// Mirrors the object `Dns`, where a `DnsProvider` names both. The first lookup in a system starts the
/// extension, and a later one gets the same extension whatever id it uses.
#[derive(Clone)]
pub struct DnsExtensionId {
  cache: Arc<SimpleDnsCache>,
  resolver: Props,
}

impl DnsExtensionId {
  /// DNS with the answers of `cache`. `resolver` makes the actor that answers a
  /// [`Resolve`](super::dns::dns_protocol::Resolve) and puts the answer into the cache, such as
  /// [`AsyncDnsResolver`](super::dns::resolver::AsyncDnsResolver).
  ///
  /// The manager runs on the internal dispatcher unless its recipe names another, as `pekko.io.dns.dispatcher`
  /// does by default.
  #[must_use]
  pub fn new(cache: Arc<SimpleDnsCache>, resolver: Props) -> Self {
    let resolver =
      if resolver.dispatcher().is_some() { resolver } else { resolver.with_dispatcher(INTERNAL_DISPATCHER_ID) };
    Self { cache, resolver }
  }

  /// The extension, for an actor of `system`. The first request creates it.
  pub(super) fn get_from_actor(&self, system: &WeakActorSystem) -> Result<Arc<DnsExt>, ExtensionError> {
    system.register_extension_with(self, |system| {
      DnsExt::start(Arc::clone(&self.cache), self.resolver.clone(), |props, name| system.system_actor_of(props, name))
    })
  }
}

impl ExtensionId for DnsExtensionId {
  type Ext = DnsExt;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<DnsExt, ExtensionError> {
    DnsExt::start(Arc::clone(&self.cache), self.resolver.clone(), |props, name| system.system_actor_of(props, name))
  }
}
