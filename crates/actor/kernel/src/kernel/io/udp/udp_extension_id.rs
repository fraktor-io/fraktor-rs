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

//! The id of the UDP extension.

use alloc::boxed::Box;

use fraktor_actor_port::io::udp::UdpTransport;

use super::{UdpExt, UdpSettings};
use crate::kernel::{
  actor::{
    actor_system::ActorSystem,
    extension::{ExtensionError, ExtensionId},
  },
  io::{dns::DnsExtensionId, udp_shared::UdpShared},
  sync::Arc,
};

/// The id of the UDP extension, with the settings and the transport of the host.
///
/// Mirrors the object `Udp`. The first lookup in a system starts the extension, and a later one gets the
/// same extension whatever id it uses.
pub struct UdpExtensionId {
  settings: UdpSettings,
  transport: Arc<dyn UdpTransport>,
  dns: Option<DnsExtensionId>,
}

impl UdpExtensionId {
  /// UDP with `settings` on `transport`. It finds no address for a
  /// [name](super::protocol::UdpEndpoint::Named) without [`with_dns`](Self::with_dns).
  #[must_use]
  pub fn new(settings: UdpSettings, transport: Box<dyn UdpTransport>) -> Self {
    Self { settings, transport: Arc::from(transport), dns: None }
  }

  /// Sets the DNS extension that looks names up. The first name starts it, when the system has none yet.
  #[must_use]
  pub fn with_dns(mut self, dns: DnsExtensionId) -> Self {
    self.dns = Some(dns);
    self
  }
}

impl ExtensionId for UdpExtensionId {
  type Ext = UdpExt;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<UdpExt, ExtensionError> {
    let shared = UdpShared::new(self.settings.clone(), Arc::clone(&self.transport), self.dns.clone(), system.locks());
    UdpExt::start(system, shared)
  }
}
