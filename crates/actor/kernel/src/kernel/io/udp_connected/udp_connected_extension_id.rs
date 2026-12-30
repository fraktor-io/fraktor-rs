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

//! The id of the extension for UDP with one peer.

use alloc::boxed::Box;

use fraktor_actor_port::io::udp::UdpTransport;

use super::{UdpConnectedExt, UdpConnectedSettings};
use crate::kernel::{
  actor::{
    actor_system::ActorSystem,
    extension::{ExtensionError, ExtensionId},
  },
  io::{dns::DnsExtensionId, udp_shared::UdpShared},
  sync::Arc,
};

/// The id of the extension for UDP with one peer, with the settings and the transport of the host.
///
/// Mirrors the object `UdpConnected`. The first lookup in a system starts the extension, and a later one gets
/// the same extension whatever id it uses.
pub struct UdpConnectedExtensionId {
  settings: UdpConnectedSettings,
  transport: Arc<dyn UdpTransport>,
  dns: Option<DnsExtensionId>,
}

impl UdpConnectedExtensionId {
  /// Connected UDP with `settings` on `transport`.
  #[must_use]
  pub fn new(settings: UdpConnectedSettings, transport: Box<dyn UdpTransport>) -> Self {
    Self { settings, transport: Arc::from(transport), dns: None }
  }

  /// Sets the DNS extension that looks names up. The first name starts it, when the system has none yet.
  #[must_use]
  pub fn with_dns(mut self, dns: DnsExtensionId) -> Self {
    self.dns = Some(dns);
    self
  }
}

impl ExtensionId for UdpConnectedExtensionId {
  type Ext = UdpConnectedExt;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<UdpConnectedExt, ExtensionError> {
    let shared = UdpShared::new(self.settings.clone(), Arc::clone(&self.transport), self.dns.clone(), system.locks());
    UdpConnectedExt::start(system, shared)
  }
}
