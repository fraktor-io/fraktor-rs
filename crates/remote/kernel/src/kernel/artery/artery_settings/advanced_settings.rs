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

//! Validated `pekko.remote.artery.advanced` settings (`ArterySettings.scala:117-296`).

use alloc::{string::ToString, vec, vec::Vec};
use core::time::Duration;

use fraktor_remote_kernel_domain::{framing::TcpMagic, settings::SettingBound};
use fraktor_stream_kernel::kernel::attributes::Attributes;

use super::{AdvancedValues, InvalidArterySetting};
use crate::kernel::{handshake::HandshakeTransportSettings, shutdown::IdleShutdownSettings};

/// Frame sizes end at `Int.MaxValue` (`ArterySettings.scala:233-243`).
const LARGEST_FRAME_SIZE: usize = i32::MAX as usize;
/// The least frame size: 32 KiB.
const SMALLEST_FRAME_SIZE: u128 = 32 * 1024;

/// A value, what it may be, and the text of the refusal.
type Check = (u128, SettingBound, &'static str);

/// Validated advanced settings for Artery (`ArterySettings.Advanced`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvancedSettings {
  values: AdvancedValues,
  tcp_magic_values: Vec<TcpMagic>,
}

impl AdvancedSettings {
  /// Checks `values` (`ArterySettings.scala:121-245,283-287`). A frame size above `Int.MaxValue`
  /// becomes `Int.MaxValue`. The `aeron` section has its checks in
  /// [`ArterySettings::from_values`](super::ArterySettings::from_values), because no other
  /// transport than `aeron-udp` reads it to start. The sizes of the compression tables are checked
  /// here too, while Pekko refuses them when it creates the tables (`TopHeavyHitters.scala:37-40`).
  ///
  /// # Errors
  ///
  /// Returns the first refusal, with the text of Pekko.
  pub fn new(mut values: AdvancedValues) -> Result<Self, InvalidArterySetting> {
    let tcp_magic_values = tcp_magics(&values)?;
    values.maximum_frame_size = values.maximum_frame_size.min(LARGEST_FRAME_SIZE);
    values.maximum_large_frame_size = values.maximum_large_frame_size.min(LARGEST_FRAME_SIZE);
    first_refusal(&size_checks(&values))?;
    first_refusal(&time_checks(&values))?;
    first_refusal(&frame_checks(&values))?;
    first_refusal(&[above_zero(values.tcp.connection_timeout, "connection-timeout must be more than zero")])?;
    values.compression.actor_refs.capacity()?;
    values.compression.manifests.capacity()?;
    Ok(Self { values, tcp_magic_values })
  }

  /// Parses `tcp-magic` strings in configuration order, truncating each to 4 UTF-8 bytes and
  /// removing duplicates while keeping the first occurrence (`ArterySettings.scala:122-143`).
  /// Every other setting has its default.
  ///
  /// # Errors
  ///
  /// Returns an error when `values` is empty or when any entry has fewer than 4 UTF-8 bytes, as
  /// the upstream `require` checks do (`ArterySettings.scala:124,130-131,139-140`).
  pub fn from_tcp_magic_strings(values: &[&str]) -> Result<Self, InvalidArterySetting> {
    let tcp_magic = values.iter().map(ToString::to_string).collect();
    Self::new(AdvancedValues { tcp_magic, ..AdvancedValues::default() })
  }

  /// Checks the `aeron` section for the `aeron-udp` transport (`ArterySettings.scala:247-281`).
  pub(super) fn check_aeron(&self) -> Result<(), InvalidArterySetting> {
    first_refusal(&aeron_checks(&self.values))
  }

  pub(super) const fn with_disabled_compression(mut self) -> Self {
    self.values.compression.actor_refs.max = None;
    self.values.compression.manifests.max = None;
    self
  }

  /// The checked values.
  #[must_use]
  pub const fn values(&self) -> &AdvancedValues {
    &self.values
  }

  /// Outbound 4-byte TCP magic (the first configured entry).
  #[must_use]
  pub fn tcp_magic(&self) -> TcpMagic {
    self.tcp_magic_values[0]
  }

  /// Accepted inbound 4-byte TCP magics in configuration order with duplicates removed.
  #[must_use]
  pub fn tcp_magic_values(&self) -> &[TcpMagic] {
    &self.tcp_magic_values
  }

  /// The default attributes of the materializer for the ordinary and large streams: `use-dispatcher`
  /// (`MaterializerSettings`, `ArterySettings.scala:147-148`).
  #[must_use]
  pub fn materializer_attributes(&self) -> Attributes {
    Attributes::dispatcher(self.values.dispatcher.as_str())
  }

  /// The default attributes of the materializer for the control streams: `use-control-stream-dispatcher`
  /// (`ControlStreamMaterializerSettings`, `ArterySettings.scala:149-151`).
  #[must_use]
  pub fn control_stream_materializer_attributes(&self) -> Attributes {
    Attributes::dispatcher(self.values.control_stream_dispatcher.as_str())
  }

  /// `InboundHubBufferSize`: half of `buffer-pool-size` (`ArterySettings.scala:239`).
  #[must_use]
  pub const fn inbound_hub_buffer_size(&self) -> usize {
    self.values.buffer_pool_size / 2
  }

  /// The settings that the handshake stages take.
  #[must_use]
  pub const fn handshake(&self) -> HandshakeTransportSettings {
    HandshakeTransportSettings {
      handshake_timeout: self.values.handshake_timeout,
      handshake_retry_interval: self.values.handshake_retry_interval,
      inject_handshake_interval: self.values.inject_handshake_interval,
      quarantine_idle_outbound_after: self.values.quarantine_idle_outbound_after,
    }
  }

  /// The settings that the shutdown of idle outbound streams takes.
  #[must_use]
  pub const fn idle_shutdown(&self) -> IdleShutdownSettings {
    IdleShutdownSettings::from_advanced(self)
  }
}

impl Default for AdvancedSettings {
  /// The defaults of `reference.conf`, with `tcp-magic = ["PEKK", "AKKA"]` (`reference.conf:921`).
  fn default() -> Self {
    Self { values: AdvancedValues::default(), tcp_magic_values: vec![TcpMagic::DEFAULT, TcpMagic::LEGACY] }
  }
}

fn tcp_magics(values: &AdvancedValues) -> Result<Vec<TcpMagic>, InvalidArterySetting> {
  if values.tcp_magic.is_empty() {
    return Err(InvalidArterySetting::new("tcp-magic must not be empty"));
  }
  let mut magics = Vec::with_capacity(values.tcp_magic.len());
  for value in &values.tcp_magic {
    let magic = TcpMagic::from_setting(value.as_bytes());
    magics.push(magic.ok_or_else(|| InvalidArterySetting::short_tcp_magic(value))?);
  }
  Ok(
    (0..magics.len())
      .filter(|index| TcpMagic::is_first_occurrence(&magics, *index))
      .map(|index| magics[index])
      .collect(),
  )
}

pub(super) fn first_refusal(checks: &[Check]) -> Result<(), InvalidArterySetting> {
  match checks.iter().find(|(value, bound, _)| !bound.admits(*value)) {
    | Some((_, _, reason)) => Err(InvalidArterySetting::new(reason)),
    | None => Ok(()),
  }
}

pub(super) const fn above_zero(value: Duration, reason: &'static str) -> Check {
  (value.as_nanos(), SettingBound::MoreThan(0), reason)
}

const fn some(count: usize, reason: &'static str) -> Check {
  (count as u128, SettingBound::MoreThan(0), reason)
}

const fn size_checks(values: &AdvancedValues) -> [Check; 6] {
  [
    some(values.outbound_lanes, "outbound-lanes must be greater than zero"),
    some(values.inbound_lanes, "inbound-lanes must be greater than zero"),
    some(values.system_message_buffer_size, "system-message-buffer-size must be more than zero"),
    some(values.outbound_message_queue_size, "outbound-message-queue-size must be more than zero"),
    some(values.outbound_control_queue_size, "outbound-control-queue-size must be more than zero"),
    some(values.outbound_large_message_queue_size, "outbound-large-message-queue-size must be more than zero"),
  ]
}

fn time_checks(values: &AdvancedValues) -> [Check; 15] {
  // `off` passes the check of its setting.
  let death_watch = values.death_watch_notification_flush_timeout.unwrap_or(Duration::MAX);
  [
    above_zero(values.system_message_resend_interval, "system-message-resend-interval must be more than zero"),
    above_zero(values.handshake_timeout, "handshake-timeout must be more than zero"),
    above_zero(values.handshake_retry_interval, "handshake-retry-interval must be more than zero"),
    above_zero(values.inject_handshake_interval, "inject-handshake-interval must be more than zero"),
    above_zero(values.give_up_system_message_after, "give-up-system-message-after must be more than zero"),
    above_zero(values.stop_idle_outbound_after, "stop-idle-outbound-after must be more than zero"),
    (
      values.quarantine_idle_outbound_after.as_nanos(),
      SettingBound::MoreThan(values.stop_idle_outbound_after.as_nanos()),
      "quarantine-idle-outbound-after must be greater than stop-idle-outbound-after",
    ),
    above_zero(values.stop_quarantined_after_idle, "stop-quarantined-after-idle must be more than zero"),
    above_zero(
      values.remove_quarantined_association_after,
      "remove-quarantined-association-after must be more than zero",
    ),
    above_zero(values.shutdown_flush_timeout, "shutdown-flush-timeout must be more than zero"),
    above_zero(values.shutdown_streams_timeout, "shutdown-streams-timeout must be more than zero"),
    above_zero(death_watch, "death-watch-notification-flush-timeout must be more than zero, or off"),
    above_zero(values.inbound_restart_timeout, "inbound-restart-timeout must be more than zero"),
    above_zero(values.outbound_restart_backoff, "outbound-restart-backoff must be more than zero"),
    above_zero(values.outbound_restart_timeout, "outbound-restart-timeout must be more than zero"),
  ]
}

const fn frame_checks(values: &AdvancedValues) -> [Check; 4] {
  [
    (
      values.maximum_frame_size as u128,
      SettingBound::AtLeast(SMALLEST_FRAME_SIZE),
      "maximum-frame-size must be greater than or equal to 32 KiB",
    ),
    some(values.buffer_pool_size, "buffer-pool-size must be greater than 0"),
    (
      values.maximum_large_frame_size as u128,
      SettingBound::AtLeast(SMALLEST_FRAME_SIZE),
      "maximum-large-frame-size must be greater than or equal to 32 KiB",
    ),
    some(values.large_buffer_pool_size, "large-buffer-pool-size must be greater than 0"),
  ]
}

fn aeron_checks(values: &AdvancedValues) -> [Check; 8] {
  let aeron = &values.aeron;
  let has_a_directory = aeron.embedded_media_driver || !aeron.aeron_directory.is_empty();
  [
    some(usize::from(has_a_directory), "aeron-dir must be defined when using external media driver"),
    (u128::from(aeron.idle_cpu_level), SettingBound::Within(1, 10), "idle-cpu-level must be between 1 and 10"),
    above_zero(aeron.give_up_message_after, "give-up-message-after must be more than zero"),
    above_zero(aeron.client_liveness_timeout, "client-liveness-timeout must be more than zero"),
    above_zero(aeron.publication_unblock_timeout, "publication-unblock-timeout must be greater than zero"),
    above_zero(aeron.image_liveness_timeout, "image-liveness-timeout must be more than zero"),
    (
      aeron.image_liveness_timeout.as_nanos(),
      SettingBound::LessThan(values.handshake_timeout.as_nanos()),
      "image-liveness-timeout must be less than handshake-timeout",
    ),
    above_zero(aeron.driver_timeout, "driver-timeout must be more than zero"),
  ]
}
