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

//! Unit tests for [`UdpLimits`](super::UdpLimits).

use crate::io::udp::{ReceiveBudget, UdpLimits, UdpLimitsConfig, UdpSetting};

/// `reference.conf:1080-1190`.
const REFERENCE: UdpLimitsConfig = UdpLimitsConfig {
  max_channels: Some(4096),
  selector_association_retries: 10,
  nr_of_selectors: 1,
  direct_buffer_size: 128 * 1024,
  direct_buffer_pool_limit: 1000,
  receive_throughput: 3,
};

/// Each setting at the last value that is refused, and at the first one that is accepted.
#[test]
fn each_range_ends_where_pekko_ends_it() {
  let limit = 2_147_483_647;
  let refused = |config| UdpLimits::new(config).err();
  let channels = |max_channels| refused(UdpLimitsConfig { max_channels, ..REFERENCE });
  assert_eq!(
    [Some(-1), Some(0), Some(1), None].map(channels),
    [Some(UdpSetting::MaxChannels), Some(UdpSetting::MaxChannels), None, None]
  );
  let retries = |selector_association_retries| refused(UdpLimitsConfig { selector_association_retries, ..REFERENCE });
  assert_eq!([-1, 0].map(retries), [Some(UdpSetting::SelectorAssociationRetries), None]);
  let selectors = |nr_of_selectors| refused(UdpLimitsConfig { nr_of_selectors, ..REFERENCE });
  assert_eq!([0, 1].map(selectors), [Some(UdpSetting::NrOfSelectors), None]);
  let size = |direct_buffer_size| refused(UdpLimitsConfig { direct_buffer_size, ..REFERENCE });
  assert_eq!([limit, limit - 1, 0].map(size), [Some(UdpSetting::DirectBufferSize), None, None]);
  let pool = |direct_buffer_pool_limit| refused(UdpLimitsConfig { direct_buffer_pool_limit, ..REFERENCE });
  assert_eq!([-1, 0].map(pool), [Some(UdpSetting::DirectBufferPoolLimit), None]);
  let throughput = |receive_throughput| refused(UdpLimitsConfig { receive_throughput, ..REFERENCE });
  assert_eq!([i32::MIN, 0, i32::MAX].map(throughput), [None; 3]);
}

/// `SelectionHandler.scala:42-47`, then `Udp.scala:215-216`, then `Udp.scala:252-253`.
#[test]
fn the_first_setting_out_of_range_is_named() {
  let mut config = UdpLimitsConfig {
    max_channels: Some(0),
    selector_association_retries: -1,
    nr_of_selectors: 0,
    direct_buffer_size: u64::MAX,
    direct_buffer_pool_limit: -1,
    receive_throughput: -1,
  };
  assert_eq!(UdpLimits::new(config), Err(UdpSetting::MaxChannels));
  config.max_channels = None;
  assert_eq!(UdpLimits::new(config), Err(UdpSetting::SelectorAssociationRetries));
  config.selector_association_retries = 0;
  assert_eq!(UdpLimits::new(config), Err(UdpSetting::NrOfSelectors));
  config.nr_of_selectors = 1;
  assert_eq!(UdpLimits::new(config), Err(UdpSetting::DirectBufferSize));
  config.direct_buffer_size = 0;
  assert_eq!(UdpLimits::new(config), Err(UdpSetting::DirectBufferPoolLimit));
  config.direct_buffer_pool_limit = 0;
  assert!(UdpLimits::new(config).is_ok());
}

/// `Udp.scala:222`.
#[test]
fn the_selectors_share_the_channels() {
  let share = |(max_channels, nr_of_selectors)| {
    let limits = UdpLimits::new(UdpLimitsConfig { max_channels, nr_of_selectors, ..REFERENCE });
    limits.expect("the settings are in range").max_channels_per_selector()
  };
  let shares = [(Some(4096), 1), (Some(7), 2), (Some(1), 3), (Some(i32::MAX), i32::MAX), (None, 2)].map(share);
  assert_eq!(shares, [Some(4096), Some(3), Some(1), Some(1), None]);
}

#[test]
fn the_limits_keep_the_numbers_of_the_configuration() {
  let limits = UdpLimits::new(REFERENCE).expect("the reference is in range");
  assert_eq!((limits.nr_of_selectors(), limits.selector_association_retries()), (1, 10));
  assert_eq!((limits.direct_buffer().bytes(), limits.direct_buffer_pool_limit()), (131_072, 1000));
  assert_eq!(limits.listener_budget(), ReceiveBudget::Listener { reads_left: 3 });
  assert_eq!(limits.connection_budget(), ReceiveBudget::Connection);
}
