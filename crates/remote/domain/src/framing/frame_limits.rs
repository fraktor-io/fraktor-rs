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

//! Maximum frame sizes per stream (`TcpFraming.scala:79-82,105-109`, `reference.conf:886-893`).

use super::StreamId;

/// The `maximum-frame-size` and `maximum-large-frame-size` settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameLimits {
  maximum_frame_size: u32,
  maximum_large_frame_size: u32,
}

impl FrameLimits {
  /// `256 KiB` and `2 MiB`, the defaults of `reference.conf`.
  pub const DEFAULT: Self = Self { maximum_frame_size: 262_144, maximum_large_frame_size: 2_097_152 };

  /// Limits for the control and ordinary streams and for the large-message stream.
  #[must_use]
  pub const fn new(maximum_frame_size: u32, maximum_large_frame_size: u32) -> Self {
    Self { maximum_frame_size, maximum_large_frame_size }
  }

  /// The limit of a connection carrying `stream`: only the large-message stream gets the large limit.
  #[must_use]
  pub const fn limit_for(self, stream: StreamId) -> u32 {
    match stream {
      | StreamId::Large => self.maximum_large_frame_size,
      | StreamId::Control | StreamId::Ordinary => self.maximum_frame_size,
    }
  }

  /// Remaining envelope bytes after a write. A rejected envelope stays rejected for all later
  /// chunks.
  #[must_use]
  pub const fn remaining_after(remaining: Option<usize>, bytes: usize) -> Option<usize> {
    match remaining {
      | Some(room) if bytes <= room => Some(room - bytes),
      | _ => None,
    }
  }
}
