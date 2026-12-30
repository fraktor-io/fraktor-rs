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

//! The settings of TCP.

use alloc::string::String;
use core::num::NonZeroU32;
use core::time::Duration;

use super::TcpSettingsError;
use crate::kernel::dispatch::INTERNAL_DISPATCHER_ID;

#[cfg(test)]
#[path = "tcp_settings_test.rs"]
mod tests;

/// The size that `unlimited` stands for, and that no other setting reaches.
const UNLIMITED: u32 = i32::MAX.unsigned_abs();

/// The settings of `pekko.io.tcp`, with the defaults of Pekko.
///
/// Mirrors `TcpExt.Settings`. A size of 0 is allowed as in Pekko, and a connection then never gets on with
/// what it reads or writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TcpSettings {
  pub(super) nr_of_selectors: NonZeroU32,
  pub(super) max_channels: Option<NonZeroU32>,
  pub(super) selector_association_retries: u32,
  pub(super) batch_accept_limit: NonZeroU32,
  pub(super) direct_buffer_size: u32,
  pub(super) direct_buffer_pool_limit: usize,
  pub(super) register_timeout: Option<Duration>,
  pub(super) max_received_message_size: u32,
  pub(super) trace_logging: bool,
  pub(super) worker_dispatcher: String,
  pub(super) management_dispatcher: String,
  pub(super) finish_connect_retries: NonZeroU32,
}

impl TcpSettings {
  /// The settings of the `reference.conf` of Pekko.
  #[must_use]
  pub fn new() -> Self {
    Self {
      nr_of_selectors: NonZeroU32::MIN,
      max_channels: NonZeroU32::new(256_000),
      selector_association_retries: 10,
      batch_accept_limit: NonZeroU32::MIN.saturating_add(9),
      direct_buffer_size: 128 * 1024,
      direct_buffer_pool_limit: 1000,
      register_timeout: Some(Duration::from_secs(5)),
      max_received_message_size: UNLIMITED,
      trace_logging: false,
      worker_dispatcher: String::from(INTERNAL_DISPATCHER_ID),
      management_dispatcher: String::from(INTERNAL_DISPATCHER_ID),
      finish_connect_retries: NonZeroU32::MIN.saturating_add(4),
    }
  }

  /// Sets `nr-of-selectors`.
  #[must_use]
  pub const fn with_nr_of_selectors(mut self, selectors: NonZeroU32) -> Self {
    self.nr_of_selectors = selectors;
    self
  }

  /// Sets `max-channels`, and `None` for `unlimited`. The selectors share the channels evenly.
  #[must_use]
  pub const fn with_max_channels(mut self, channels: Option<NonZeroU32>) -> Self {
    self.max_channels = channels;
    self
  }

  /// Sets `selector-association-retries`.
  #[must_use]
  pub const fn with_selector_association_retries(mut self, retries: u32) -> Self {
    self.selector_association_retries = retries;
    self
  }

  /// Sets `batch-accept-limit`.
  #[must_use]
  pub const fn with_batch_accept_limit(mut self, limit: NonZeroU32) -> Self {
    self.batch_accept_limit = limit;
    self
  }

  /// Sets `direct-buffer-size`.
  ///
  /// # Errors
  ///
  /// Returns [`TcpSettingsError`] for 2 GiB and more.
  pub fn with_direct_buffer_size(mut self, bytes: u32) -> Result<Self, TcpSettingsError> {
    self.direct_buffer_size = below_limit("direct-buffer-size", bytes)?;
    Ok(self)
  }

  /// Sets `direct-buffer-pool-limit`.
  #[must_use]
  pub const fn with_direct_buffer_pool_limit(mut self, buffers: usize) -> Self {
    self.direct_buffer_pool_limit = buffers;
    self
  }

  /// Sets `register-timeout`, and `None` for `infinite`.
  #[must_use]
  pub const fn with_register_timeout(mut self, timeout: Option<Duration>) -> Self {
    self.register_timeout = timeout;
    self
  }

  /// Sets `max-received-message-size`, and `None` for `unlimited`.
  ///
  /// # Errors
  ///
  /// Returns [`TcpSettingsError`] for 2 GiB and more.
  pub fn with_max_received_message_size(mut self, bytes: Option<u32>) -> Result<Self, TcpSettingsError> {
    self.max_received_message_size = match bytes {
      | Some(bytes) => below_limit("max-received-message-size", bytes)?,
      | None => UNLIMITED,
    };
    Ok(self)
  }

  /// Sets `trace-logging`.
  #[must_use]
  pub const fn with_trace_logging(mut self, enabled: bool) -> Self {
    self.trace_logging = enabled;
    self
  }

  /// Sets `worker-dispatcher`, on which the listeners and the connections run.
  #[must_use]
  pub fn with_worker_dispatcher(mut self, dispatcher: &str) -> Self {
    self.worker_dispatcher = String::from(dispatcher);
    self
  }

  /// Sets `management-dispatcher`, on which the manager and the selection handlers run.
  #[must_use]
  pub fn with_management_dispatcher(mut self, dispatcher: &str) -> Self {
    self.management_dispatcher = String::from(dispatcher);
    self
  }

  /// Sets `finish-connect-retries`.
  #[must_use]
  pub const fn with_finish_connect_retries(mut self, retries: NonZeroU32) -> Self {
    self.finish_connect_retries = retries;
    self
  }

  /// Mirrors `MaxChannelsPerSelector`.
  pub(super) fn max_channels_per_selector(&self) -> Option<NonZeroU32> {
    let channels = self.max_channels?.get() / self.nr_of_selectors;
    Some(NonZeroU32::new(channels).unwrap_or(NonZeroU32::MIN))
  }
}

impl Default for TcpSettings {
  fn default() -> Self {
    Self::new()
  }
}

const fn below_limit(key: &'static str, bytes: u32) -> Result<u32, TcpSettingsError> {
  if bytes < UNLIMITED {
    Ok(bytes)
  } else {
    Err(TcpSettingsError::new(key))
  }
}
