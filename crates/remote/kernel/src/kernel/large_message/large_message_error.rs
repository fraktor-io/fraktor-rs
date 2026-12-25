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

//! Errors returned by [`LargeMessageRouter`](super::LargeMessageRouter).

use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::collections::wildcard_index::WildcardIndexError;

/// Validation or budget error raised by large-message stream routing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LargeMessageError {
  /// Configured frame size is below Artery's 32 KiB minimum (`ArterySettings.scala:236,243`).
  FrameSizeTooSmall {
    /// Setting name.
    setting: &'static str,
    /// Provided size in bytes.
    size: usize,
    /// Minimum size in bytes.
    min_size: usize,
  },
  /// Outbound lane count must be at least 1.
  InvalidLaneCount {
    /// Provided lane count.
    outbound_lanes: usize,
  },
  /// A destination pattern is not a valid wildcard path (`WildcardIndex.scala:30-39`).
  InvalidDestination(WildcardIndexError),
  /// Payload exceeds the configured frame budget of its routed stream.
  FrameExceedsBudget {
    /// Artery stream identifier (`2` ordinary, `3` large).
    stream_id: u8,
    /// Payload size in bytes.
    payload_len: usize,
    /// Maximum frame size in bytes.
    max_frame_size: usize,
  },
}

impl fmt::Display for LargeMessageError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::FrameSizeTooSmall { setting, size, min_size } => write!(f, "{setting} ({size}) < {min_size}"),
      | Self::InvalidLaneCount { outbound_lanes } => write!(f, "outbound_lanes ({outbound_lanes}) < 1"),
      | Self::InvalidDestination(error) => write!(f, "invalid destination pattern: {error}"),
      | Self::FrameExceedsBudget { stream_id, payload_len, max_frame_size } => {
        write!(f, "stream {stream_id}: {payload_len} > {max_frame_size}")
      },
    }
  }
}

impl Error for LargeMessageError {}
