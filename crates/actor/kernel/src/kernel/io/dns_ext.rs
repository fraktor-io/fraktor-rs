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

//! The DNS extension of an actor system.

use alloc::string::ToString;

use super::dns::{
  dns_protocol::{Resolve, Resolved},
  SimpleDnsCache,
};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    error::ActorCreationError,
    extension::{Extension, ExtensionError},
    Props,
  },
  io::IoExtension,
  sync::Arc,
};

/// The DNS extension of an actor system. Mirrors `DnsExt`.
pub struct DnsExt {
  cache: Arc<SimpleDnsCache>,
  resolver: ActorRef,
}

impl DnsExt {
  /// Has `spawn` start the manager as `/system/IO-DNS`.
  pub(super) fn start(
    cache: Arc<SimpleDnsCache>,
    props: Props,
    spawn: impl FnOnce(Props, &'static str) -> Result<ActorRef, ActorCreationError>,
  ) -> Result<Self, ExtensionError> {
    let resolver =
      spawn(props, "IO-DNS").map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
    Ok(Self { cache, resolver })
  }

  /// Returns the answer to `request` that the cache has. Mirrors `Dns.cached`.
  #[must_use]
  pub fn cached(&self, request: &Resolve) -> Option<Arc<Resolved>> {
    self.cache.cached(request)
  }

  /// Returns the answer to `request` that the cache has, or has the manager answer `asker`.
  ///
  /// Mirrors `Dns.resolve`. `asker` gets a [`Resolved`], or a
  /// [`Status`](crate::kernel::actor::Status) with a failure.
  #[must_use]
  pub fn resolve(&self, request: Resolve, asker: &ActorRef) -> Option<Arc<Resolved>> {
    let cached = self.cached(&request);
    if cached.is_none() {
      self.resolver.tell(request, asker.clone());
    }
    cached
  }
}

impl Extension for DnsExt {}

impl IoExtension for DnsExt {
  fn manager_ref(&self) -> ActorRef {
    self.resolver.clone()
  }
}
