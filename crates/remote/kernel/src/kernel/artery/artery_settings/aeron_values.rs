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

//! `pekko.remote.artery.advanced.aeron` (`ArterySettings.scala:247-281`).

use alloc::string::String;
use core::time::Duration;

/// The settings of the `aeron-udp` transport, with the defaults of `reference.conf`. The other
/// transports start without a look at them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AeronValues {
  /// `log-aeron-counters`.
  pub log_aeron_counters: bool,
  /// `embedded-media-driver`.
  pub embedded_media_driver: bool,
  /// `aeron-dir`. An external media driver needs one.
  pub aeron_directory: String,
  /// `delete-aeron-dir`.
  pub delete_aeron_directory: bool,
  /// `idle-cpu-level`, from 1 to 10.
  pub idle_cpu_level: u32,
  /// `give-up-message-after`.
  pub give_up_message_after: Duration,
  /// `client-liveness-timeout`.
  pub client_liveness_timeout: Duration,
  /// `publication-unblock-timeout`.
  pub publication_unblock_timeout: Duration,
  /// `image-liveness-timeout`. It must be below `handshake-timeout`.
  pub image_liveness_timeout: Duration,
  /// `driver-timeout`.
  pub driver_timeout: Duration,
}

impl Default for AeronValues {
  fn default() -> Self {
    Self {
      log_aeron_counters: false,
      embedded_media_driver: true,
      aeron_directory: String::new(),
      delete_aeron_directory: true,
      idle_cpu_level: 5,
      give_up_message_after: Duration::from_secs(60),
      client_liveness_timeout: Duration::from_secs(20),
      publication_unblock_timeout: Duration::from_secs(40),
      image_liveness_timeout: Duration::from_secs(10),
      driver_timeout: Duration::from_secs(20),
    }
  }
}
