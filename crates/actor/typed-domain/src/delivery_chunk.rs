// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One piece of a serialized message that a producer controller splits.

/// The byte range of one chunk, and its place in the message
/// (`ProducerControllerImpl.scala:351-374`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeliveryChunk {
  /// Offset of the first byte.
  pub start: usize,
  /// Offset behind the last byte.
  pub end: usize,
  /// The message begins with this chunk.
  pub first: bool,
  /// The message ends with this chunk.
  pub last: bool,
}

impl DeliveryChunk {
  /// Cuts the chunk that begins at `start` out of a message of `len` bytes.
  /// Every chunk but the last one has `size` bytes. A message that fits in one
  /// chunk, also an empty one, is a single chunk, and a `size` of zero does not
  /// split.
  #[must_use]
  pub const fn cut(len: usize, size: usize, start: usize) -> Self {
    let rest = len.saturating_sub(start);
    if size == 0 || rest <= size {
      Self { start, end: len, first: start == 0, last: true }
    } else {
      Self { start, end: start + size, first: start == 0, last: false }
    }
  }
}
