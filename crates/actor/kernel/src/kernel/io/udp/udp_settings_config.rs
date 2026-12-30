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

//! The settings of UDP before a check.

use alloc::string::String;

use fraktor_actor_domain::io::udp::UdpLimitsConfig;

use crate::kernel::dispatch::INTERNAL_DISPATCHER_ID;

/// The settings of `pekko.io.udp` or `pekko.io.udp-connected` before a check.
///
/// The default has the values of the `reference.conf` of Pekko, which are the same for both. There is no
/// `selector-dispatcher`, because the host runs the selectors, and no `select-timeout`, which Pekko never
/// reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UdpSettingsConfig {
  /// The numbers.
  pub limits: UdpLimitsConfig,
  /// `trace-logging`.
  pub trace_logging: bool,
  /// `worker-dispatcher`, on which the listeners, the senders and the connections run.
  pub worker_dispatcher: String,
  /// `management-dispatcher`, on which the manager and the selection handlers run.
  pub management_dispatcher: String,
}

impl Default for UdpSettingsConfig {
  fn default() -> Self {
    Self {
      limits: UdpLimitsConfig {
        max_channels: Some(4096),
        selector_association_retries: 10,
        nr_of_selectors: 1,
        direct_buffer_size: 128 * 1024,
        direct_buffer_pool_limit: 1000,
        receive_throughput: 3,
      },
      trace_logging: false,
      worker_dispatcher: String::from(INTERNAL_DISPATCHER_ID),
      management_dispatcher: String::from(INTERNAL_DISPATCHER_ID),
    }
  }
}
