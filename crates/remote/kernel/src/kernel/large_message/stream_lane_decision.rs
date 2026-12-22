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

//! Routing decision produced by [`LargeMessageRouter`](super::LargeMessageRouter).

/// Selected Artery stream, send-queue index, and frame budget for an outbound destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamLaneDecision {
  stream_id: u8,
  queue_index: usize,
  max_frame_size: usize,
}

impl StreamLaneDecision {
  /// Constructs a stream lane decision.
  #[must_use]
  pub const fn new(stream_id: u8, queue_index: usize, max_frame_size: usize) -> Self {
    Self { stream_id, queue_index, max_frame_size }
  }

  /// Artery stream identifier (`1` control, `2` ordinary, `3` large).
  #[must_use]
  pub const fn stream_id(self) -> u8 {
    self.stream_id
  }

  /// Association send-queue index (`0` control, `1` large, `>= 2` ordinary).
  #[must_use]
  pub const fn queue_index(self) -> usize {
    self.queue_index
  }

  /// Maximum frame size in bytes permitted on this stream.
  #[must_use]
  pub const fn max_frame_size(self) -> usize {
    self.max_frame_size
  }
}
