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

//! The settings of the selection handlers of an I/O extension.

use alloc::boxed::Box;
use core::num::NonZeroU32;

use fraktor_actor_domain::io::SelectorCapacity;
use fraktor_actor_port::io::errors::IoError;
use fraktor_actor_port::io::ids::SelectorId;
use fraktor_actor_port::io::{IoEventSink, IoSelector, TcpTransport};
use fraktor_actor_port::sync::LockFactory;
use portable_atomic::Ordering;

use super::ChannelRegistry;
use crate::kernel::{
  dispatch::INTERNAL_DISPATCHER_ID,
  sync::{Arc, SharedU64},
};

/// Opens a selector of the transport that the extension uses.
pub(in super::super) type OpenSelector =
  dyn Fn(SelectorId, Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError> + Send + Sync;

/// What the handlers of one extension share.
struct Host {
  open_selector: Box<OpenSelector>,
  locks: Arc<dyn LockFactory>,
  opened: SharedU64,
}

/// The settings of the selection handlers of an I/O extension.
///
/// Mirrors `SelectionHandlerSettings`. The host runs the selectors, so there is no `selector-dispatcher`.
/// Handlers of one transport must have clones of the same settings, which number their selectors.
#[derive(Clone)]
pub struct SelectionHandlerSettings {
  host: Arc<Host>,
  max_channels: Option<NonZeroU32>,
  association_retries: u32,
  worker_dispatcher: Arc<str>,
  trace_logging: bool,
}

impl SelectionHandlerSettings {
  /// Settings with the defaults of `pekko.io.tcp`, but without a limit of the channels.
  #[must_use]
  pub fn new(transport: Box<dyn TcpTransport>, locks: Arc<dyn LockFactory>) -> Self {
    Self::sharing(Box::new(move |id, sink| transport.open_selector(id, sink)), locks)
  }

  /// Settings as of [`new`](Self::new) for a transport of any protocol, which others may have too.
  pub(in super::super) fn sharing(open_selector: Box<OpenSelector>, locks: Arc<dyn LockFactory>) -> Self {
    Self {
      host: Arc::new(Host { open_selector, locks, opened: SharedU64::new(0) }),
      max_channels: None,
      association_retries: 10,
      worker_dispatcher: Arc::from(INTERNAL_DISPATCHER_ID),
      trace_logging: false,
    }
  }

  /// Sets how many channels one selector has at most. Mirrors `MaxChannelsPerSelector`, where no limit is
  /// -1.
  #[must_use]
  pub fn with_max_channels_per_selector(mut self, limit: Option<NonZeroU32>) -> Self {
    self.max_channels = limit;
    self
  }

  /// Sets `selector-association-retries`: how often a full selector gives a command back.
  #[must_use]
  pub fn with_selector_association_retries(mut self, retries: u32) -> Self {
    self.association_retries = retries;
    self
  }

  /// Sets `worker-dispatcher`, on which the workers run.
  #[must_use]
  pub fn with_worker_dispatcher(mut self, dispatcher: &str) -> Self {
    self.worker_dispatcher = Arc::from(dispatcher);
    self
  }

  /// Sets `trace-logging`, which logs every command at the debug level.
  #[must_use]
  pub fn with_trace_logging(mut self, enabled: bool) -> Self {
    self.trace_logging = enabled;
    self
  }

  pub(super) fn open_registry(&self) -> Result<ChannelRegistry, IoError> {
    let id = SelectorId::new(self.host.opened.fetch_add(1, Ordering::Relaxed));
    ChannelRegistry::open(id, self.host.open_selector.as_ref(), self.host.locks.as_ref())
  }

  pub(super) fn capacity(&self) -> SelectorCapacity {
    SelectorCapacity::new(self.max_channels.map(NonZeroU32::get))
  }

  pub(super) const fn association_retries(&self) -> u32 {
    self.association_retries
  }

  pub(super) fn worker_dispatcher(&self) -> &str {
    &self.worker_dispatcher
  }

  pub(super) const fn trace_logging(&self) -> bool {
    self.trace_logging
  }
}
