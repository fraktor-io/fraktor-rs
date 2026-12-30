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

//! Unit tests for [`UdpSettings`](super::UdpSettings).

use alloc::string::{String, ToString};

use fraktor_actor_domain::io::udp::{ReceiveBudget, UdpLimitsConfig};

use super::{UdpSettings, UdpSettingsConfig};
use crate::kernel::io::udp_connected::UdpConnectedSettings;

fn refusal(change: impl FnOnce(&mut UdpLimitsConfig)) -> Option<(&'static str, String)> {
  let mut config = UdpSettingsConfig::default();
  change(&mut config.limits);
  UdpSettings::try_from(config).err().map(|error| (error.key(), error.to_string()))
}

/// `reference.conf:1080-1134` and `:1136-1190`.
#[test]
fn the_default_is_the_reference_of_pekko() {
  let settings = UdpSettings::try_from(UdpSettingsConfig::default()).expect("the reference is in range");
  let limits = settings.limits();
  assert_eq!((limits.nr_of_selectors(), limits.max_channels_per_selector()), (1, Some(4096)));
  assert_eq!(limits.selector_association_retries(), 10);
  assert_eq!((limits.direct_buffer().bytes(), limits.direct_buffer_pool_limit()), (131_072, 1000));
  assert_eq!(limits.listener_budget(), ReceiveBudget::Listener { reads_left: 3 });
  assert!(!settings.trace_logging());
  assert_eq!(settings.worker_dispatcher(), "pekko.actor.internal-dispatcher");
  assert_eq!(settings.management_dispatcher(), "pekko.actor.internal-dispatcher");
  assert_eq!(UdpConnectedSettings::try_from(UdpSettingsConfig::default()), Ok(settings));
}

/// `SelectionHandler.scala:42-47`, `Udp.scala:215,226`, and the pool of `Udp.scala:252-253`.
#[test]
fn a_number_out_of_range_names_its_key() {
  let refusals = [
    refusal(|limits| limits.max_channels = Some(0)),
    refusal(|limits| limits.selector_association_retries = -1),
    refusal(|limits| limits.nr_of_selectors = 0),
    refusal(|limits| limits.direct_buffer_size = 2_147_483_647),
    refusal(|limits| limits.direct_buffer_pool_limit = -1),
  ];
  let expected = [
    ("max-channels", "max-channels must be > 0 or 'unlimited'"),
    ("selector-association-retries", "selector-association-retries must be >= 0"),
    ("nr-of-selectors", "nr-of-selectors must be > 0"),
    ("direct-buffer-size", "direct-buffer-size must be < 2 GiB"),
    ("direct-buffer-pool-limit", "direct-buffer-pool-limit must be >= 0"),
  ];
  assert_eq!(refusals, expected.map(|(key, message)| Some((key, message.to_string()))));
}

/// Pekko accepts every `receive-throughput`, a buffer of 0 bytes and a pool of 0 buffers.
#[test]
fn a_number_at_the_edge_of_its_range_is_accepted() {
  let edges = [
    refusal(|limits| limits.max_channels = None),
    refusal(|limits| limits.max_channels = Some(1)),
    refusal(|limits| limits.selector_association_retries = 0),
    refusal(|limits| limits.direct_buffer_size = 2_147_483_646),
    refusal(|limits| limits.direct_buffer_size = 0),
    refusal(|limits| limits.direct_buffer_pool_limit = 0),
    refusal(|limits| limits.receive_throughput = i32::MIN),
  ];
  assert_eq!(edges, [const { None }; 7]);
}

#[test]
fn the_other_settings_are_kept() {
  let config = UdpSettingsConfig {
    trace_logging: true,
    worker_dispatcher: String::from("workers"),
    management_dispatcher: String::from("managers"),
    ..UdpSettingsConfig::default()
  };
  let settings = UdpSettings::try_from(config).expect("the reference is in range");
  assert!(settings.trace_logging());
  assert_eq!((settings.worker_dispatcher(), settings.management_dispatcher()), ("workers", "managers"));
}
