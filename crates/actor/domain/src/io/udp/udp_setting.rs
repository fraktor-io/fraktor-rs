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

//! The settings of UDP that have a range.

use core::fmt;

/// The settings of UDP that have a range, in the order in which Pekko reads them.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum UdpSetting {
  /// `max-channels`, which is positive or unlimited.
  MaxChannels,
  /// `selector-association-retries`, which is not negative.
  SelectorAssociationRetries,
  /// `nr-of-selectors`, which is positive.
  NrOfSelectors,
  /// `direct-buffer-size`, which is below 2 GiB.
  DirectBufferSize,
  /// `direct-buffer-pool-limit`, which is not negative.
  DirectBufferPoolLimit,
}

impl fmt::Debug for UdpSetting {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::MaxChannels => f.write_str("MaxChannels"),
      | Self::SelectorAssociationRetries => f.write_str("SelectorAssociationRetries"),
      | Self::NrOfSelectors => f.write_str("NrOfSelectors"),
      | Self::DirectBufferSize => f.write_str("DirectBufferSize"),
      | Self::DirectBufferPoolLimit => f.write_str("DirectBufferPoolLimit"),
    }
  }
}
