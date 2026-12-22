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

//! Decision on a decoded length-field header (`Framing.scala:430-441`).

/// What a length-field framing stage does with a decoded frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LengthFieldDecision {
  /// The frame size is within bounds; the stage waits for or pushes the frame.
  Accept,
  /// The frame size is larger than `maximumFrameLength`.
  FrameTooLarge,
  /// The decoded length is negative and no `computeFrameSize` was given.
  NegativeLength,
  /// The frame size is smaller than `lengthFieldOffset + lengthFieldLength`.
  BelowMinimumChunk,
}

impl LengthFieldDecision {
  /// Decides on a header whose length field decoded to `parsed_length` and whose frame is
  /// `frame_size` bytes long; `computed` is `true` when a `computeFrameSize` function produced
  /// `frame_size` (`Framing.scala:430-441`).
  #[must_use]
  pub const fn decide(
    parsed_length: i32,
    frame_size: i32,
    minimum_chunk_size: i32,
    maximum_frame_length: i32,
    computed: bool,
  ) -> Self {
    if frame_size > maximum_frame_length {
      Self::FrameTooLarge
    } else if !computed && parsed_length < 0 {
      Self::NegativeLength
    } else if frame_size < minimum_chunk_size {
      Self::BelowMinimumChunk
    } else {
      Self::Accept
    }
  }
}
