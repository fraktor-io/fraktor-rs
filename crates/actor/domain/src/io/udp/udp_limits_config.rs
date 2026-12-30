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

//! The numbers of a UDP configuration before a check.

/// The numbers of a UDP configuration before a check.
///
/// The types are those that the configuration gives: a signed 32-bit integer, and a size in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UdpLimitsConfig {
  /// `max-channels`, and `None` for `unlimited`.
  pub max_channels: Option<i32>,
  /// `selector-association-retries`.
  pub selector_association_retries: i32,
  /// `nr-of-selectors`.
  pub nr_of_selectors: i32,
  /// `direct-buffer-size`.
  pub direct_buffer_size: u64,
  /// `direct-buffer-pool-limit`.
  pub direct_buffer_pool_limit: i32,
  /// `receive-throughput`, which may be any number.
  pub receive_throughput: i32,
}
