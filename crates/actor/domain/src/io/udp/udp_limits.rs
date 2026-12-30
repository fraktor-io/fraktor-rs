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

//! The limits that a UDP extension works with.

use super::{DatagramBuffer, ReceiveBudget, UdpLimitsConfig, UdpSetting};

#[cfg(test)]
#[path = "udp_limits_test.rs"]
mod tests;

/// The limits that a UDP extension works with. Each number is in its range.
///
/// Mirrors the numbers of `Udp.UdpSettings` and `SelectionHandlerSettings`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UdpLimits {
  nr_of_selectors: u32,
  max_channels_per_selector: Option<u32>,
  selector_association_retries: u32,
  direct_buffer: DatagramBuffer,
  direct_buffer_pool_limit: u32,
  receive_throughput: i32,
}

impl UdpLimits {
  /// Checks a configuration.
  ///
  /// The selectors share the channels evenly, and each gets one at least.
  ///
  /// # Errors
  ///
  /// Returns the first setting that is out of its range, in the order in which Pekko reads them. Pekko
  /// finds a negative limit of the pool when it makes the pool, after all others.
  pub const fn new(config: UdpLimitsConfig) -> Result<Self, UdpSetting> {
    if let Some(channels) = config.max_channels {
      if channels <= 0 {
        return Err(UdpSetting::MaxChannels);
      }
    }
    if config.selector_association_retries < 0 {
      return Err(UdpSetting::SelectorAssociationRetries);
    }
    if config.nr_of_selectors <= 0 {
      return Err(UdpSetting::NrOfSelectors);
    }
    let Some(direct_buffer) = DatagramBuffer::new(config.direct_buffer_size) else {
      return Err(UdpSetting::DirectBufferSize);
    };
    if config.direct_buffer_pool_limit < 0 {
      return Err(UdpSetting::DirectBufferPoolLimit);
    }
    let nr_of_selectors = config.nr_of_selectors as u32;
    let max_channels_per_selector = match config.max_channels {
      | Some(channels) => {
        let share = channels as u32 / nr_of_selectors;
        Some(if share > 1 { share } else { 1 })
      },
      | None => None,
    };
    Ok(Self {
      nr_of_selectors,
      max_channels_per_selector,
      selector_association_retries: config.selector_association_retries as u32,
      direct_buffer,
      direct_buffer_pool_limit: config.direct_buffer_pool_limit as u32,
      receive_throughput: config.receive_throughput,
    })
  }

  /// `nr-of-selectors`. Not 0.
  #[must_use]
  pub const fn nr_of_selectors(self) -> u32 {
    self.nr_of_selectors
  }

  /// How many channels one selector has at most, and `None` without a limit. Not 0.
  #[must_use]
  pub const fn max_channels_per_selector(self) -> Option<u32> {
    self.max_channels_per_selector
  }

  /// `selector-association-retries`.
  #[must_use]
  pub const fn selector_association_retries(self) -> u32 {
    self.selector_association_retries
  }

  /// `direct-buffer-size`.
  #[must_use]
  pub const fn direct_buffer(self) -> DatagramBuffer {
    self.direct_buffer
  }

  /// `direct-buffer-pool-limit`. 0 keeps no buffer.
  #[must_use]
  pub const fn direct_buffer_pool_limit(self) -> u32 {
    self.direct_buffer_pool_limit
  }

  /// The reads that follow the first one in a batch of a listener, which are `receive-throughput`.
  #[must_use]
  pub const fn listener_budget(self) -> ReceiveBudget {
    ReceiveBudget::Listener { reads_left: self.receive_throughput }
  }

  /// The reads that follow the first one in a batch of a connection, which `receive-throughput` does not
  /// limit.
  #[must_use]
  pub const fn connection_budget(self) -> ReceiveBudget {
    ReceiveBudget::Connection
  }
}
