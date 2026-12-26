// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `pekko.remote.artery.advanced` before its checks (`ArterySettings.scala:117-296`).

use alloc::{
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::time::Duration;

use fraktor_stream_kernel::kernel::materializer::MaterializerSettings;

use super::{AeronValues, CompressionValues, TcpValues};

/// The values of the `advanced` section, with the defaults of `reference.conf`.
///
/// [`AdvancedSettings::new`](super::AdvancedSettings::new) checks them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvancedValues {
  /// `test-mode`.
  pub test_mode: bool,
  /// `tcp-magic`.
  pub tcp_magic: Vec<String>,
  /// `materializer`.
  pub materializer: MaterializerSettings,
  /// `use-dispatcher`.
  pub dispatcher: String,
  /// `use-control-stream-dispatcher`.
  pub control_stream_dispatcher: String,
  /// `outbound-lanes`.
  pub outbound_lanes: usize,
  /// `inbound-lanes`.
  pub inbound_lanes: usize,
  /// `system-message-buffer-size`.
  pub system_message_buffer_size: usize,
  /// `outbound-message-queue-size`.
  pub outbound_message_queue_size: usize,
  /// `outbound-control-queue-size`.
  pub outbound_control_queue_size: usize,
  /// `outbound-large-message-queue-size`.
  pub outbound_large_message_queue_size: usize,
  /// `system-message-resend-interval`.
  pub system_message_resend_interval: Duration,
  /// `handshake-timeout`.
  pub handshake_timeout: Duration,
  /// `handshake-retry-interval`.
  pub handshake_retry_interval: Duration,
  /// `inject-handshake-interval`.
  pub inject_handshake_interval: Duration,
  /// `give-up-system-message-after`.
  pub give_up_system_message_after: Duration,
  /// `stop-idle-outbound-after`.
  pub stop_idle_outbound_after: Duration,
  /// `quarantine-idle-outbound-after`, more than `stop-idle-outbound-after`.
  pub quarantine_idle_outbound_after: Duration,
  /// `stop-quarantined-after-idle`.
  pub stop_quarantined_after_idle: Duration,
  /// `remove-quarantined-association-after`.
  pub remove_quarantined_association_after: Duration,
  /// `shutdown-flush-timeout`.
  pub shutdown_flush_timeout: Duration,
  /// `shutdown-streams-timeout`.
  pub shutdown_streams_timeout: Duration,
  /// `death-watch-notification-flush-timeout`. `None` is `off`.
  pub death_watch_notification_flush_timeout: Option<Duration>,
  /// `inbound-restart-timeout`.
  pub inbound_restart_timeout: Duration,
  /// `inbound-max-restarts`.
  pub inbound_max_restarts: u32,
  /// `outbound-restart-backoff`.
  pub outbound_restart_backoff: Duration,
  /// `outbound-restart-timeout`.
  pub outbound_restart_timeout: Duration,
  /// `outbound-max-restarts`.
  pub outbound_max_restarts: u32,
  /// `compression`.
  pub compression: CompressionValues,
  /// `maximum-frame-size` in bytes.
  pub maximum_frame_size: usize,
  /// `buffer-pool-size`.
  pub buffer_pool_size: usize,
  /// `maximum-large-frame-size` in bytes.
  pub maximum_large_frame_size: usize,
  /// `large-buffer-pool-size`.
  pub large_buffer_pool_size: usize,
  /// `aeron`.
  pub aeron: AeronValues,
  /// `tcp`.
  pub tcp: TcpValues,
}

impl Default for AdvancedValues {
  fn default() -> Self {
    Self {
      test_mode: false,
      tcp_magic: vec!["PEKK".to_string(), "AKKA".to_string()],
      materializer: MaterializerSettings::defaults(),
      dispatcher: "pekko.remote.default-remote-dispatcher".to_string(),
      control_stream_dispatcher: "pekko.actor.internal-dispatcher".to_string(),
      outbound_lanes: 1,
      inbound_lanes: 4,
      system_message_buffer_size: 20_000,
      outbound_message_queue_size: 3_072,
      outbound_control_queue_size: 20_000,
      outbound_large_message_queue_size: 256,
      system_message_resend_interval: Duration::from_secs(1),
      handshake_timeout: Duration::from_secs(20),
      handshake_retry_interval: Duration::from_secs(1),
      inject_handshake_interval: Duration::from_secs(1),
      give_up_system_message_after: Duration::from_secs(6 * 60 * 60),
      stop_idle_outbound_after: Duration::from_secs(5 * 60),
      quarantine_idle_outbound_after: Duration::from_secs(6 * 60 * 60),
      stop_quarantined_after_idle: Duration::from_secs(3),
      remove_quarantined_association_after: Duration::from_secs(60 * 60),
      shutdown_flush_timeout: Duration::from_secs(1),
      shutdown_streams_timeout: Duration::from_secs(10),
      death_watch_notification_flush_timeout: Some(Duration::from_secs(3)),
      inbound_restart_timeout: Duration::from_secs(5),
      inbound_max_restarts: 5,
      outbound_restart_backoff: Duration::from_secs(1),
      outbound_restart_timeout: Duration::from_secs(5),
      outbound_max_restarts: 5,
      compression: CompressionValues::default(),
      maximum_frame_size: 256 * 1024,
      buffer_pool_size: 128,
      maximum_large_frame_size: 2 * 1024 * 1024,
      large_buffer_pool_size: 32,
      aeron: AeronValues::default(),
      tcp: TcpValues::default(),
    }
  }
}
