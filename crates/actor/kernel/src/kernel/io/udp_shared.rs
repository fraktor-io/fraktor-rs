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

//! What the actors of a UDP extension share.

use alloc::boxed::Box;
use core::num::NonZeroU32;

use fraktor_actor_domain::io::udp::UdpLimits;
use fraktor_actor_port::io::udp::UdpTransport;
use fraktor_actor_port::sync::LockFactory;

use super::dns::dns_protocol::{Resolve, Resolved};
use super::dns::DnsExtensionId;
use super::selection_handler::{SelectionHandler, SelectionHandlerSettings};
use super::udp::UdpSettings;
use super::BufferPool;
use crate::kernel::{
  actor::{supervision::ActorError, ActorContext, Props},
  sync::Arc,
};

/// What the actors of a UDP extension share. Mirrors the fields of `UdpExt` and of `UdpConnectedExt`.
pub(super) struct UdpShared {
  pub(super) settings: UdpSettings,
  pub(super) transport: Arc<dyn UdpTransport>,
  pub(super) buffers: BufferPool,
  dns: Option<DnsExtensionId>,
  locks: Arc<dyn LockFactory>,
}

impl UdpShared {
  pub(super) fn new(
    settings: UdpSettings,
    transport: Arc<dyn UdpTransport>,
    dns: Option<DnsExtensionId>,
    locks: Arc<dyn LockFactory>,
  ) -> Self {
    let limits = settings.limits();
    let size = usize::try_from(limits.direct_buffer().bytes()).unwrap_or(usize::MAX);
    let pooled = usize::try_from(limits.direct_buffer_pool_limit()).unwrap_or(usize::MAX);
    Self { buffers: BufferPool::new(size, pooled, &*locks), settings, transport, dns, locks }
  }

  pub(super) const fn limits(&self) -> UdpLimits {
    self.settings.limits()
  }

  /// The recipe of the pool of selection handlers, as `SelectorBasedManager.selectorPool`.
  pub(super) fn selector_pool(&self) -> Result<Props, ActorError> {
    let (limits, transport) = (self.limits(), Arc::clone(&self.transport));
    let open_selector = Box::new(move |id, sink| transport.open_selector(id, sink));
    let selection = SelectionHandlerSettings::sharing(open_selector, Arc::clone(&self.locks))
      .with_max_channels_per_selector(limits.max_channels_per_selector().and_then(NonZeroU32::new))
      .with_selector_association_retries(limits.selector_association_retries())
      .with_worker_dispatcher(self.settings.worker_dispatcher())
      .with_trace_logging(self.settings.trace_logging());
    let selectors = usize::try_from(limits.nr_of_selectors()).map_err(ActorError::from)?;
    Ok(SelectionHandler::pool_props(selection, selectors, self.settings.management_dispatcher()))
  }

  /// Whether [`resolve`](Self::resolve) can look anything up.
  pub(super) const fn has_dns(&self) -> bool {
    self.dns.is_some()
  }

  /// Looks `host` up. Without an answer in the cache, the actor gets one as a message, when the extension has
  /// DNS. Mirrors `Dns.resolve`, which starts DNS too.
  pub(super) fn resolve(&self, context: &ActorContext<'_>, host: &str) -> Result<Option<Arc<Resolved>>, ActorError> {
    let Some(dns) = &self.dns else {
      return Ok(None);
    };
    let dns = dns.get_from_actor(&context.system()).map_err(ActorError::from)?;
    Ok(dns.resolve(Resolve::new(host), &context.self_ref()))
  }

  pub(super) fn trace(&self, context: &ActorContext<'_>, line: &str) {
    if self.settings.trace_logging() {
      context.log_debug(line);
    }
  }
}
