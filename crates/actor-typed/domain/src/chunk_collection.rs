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

//! What a consumer controller does with the chunks that it has collected.

/// Decision for one chunk that is next in the sequence
/// (`ConsumerControllerImpl.scala:498-533`). A message that is not chunked is
/// its own first and last chunk (`ConsumerController.scala:186-200`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChunkCollection {
  /// A new message begins. Earlier chunks are dropped, and this one waits for
  /// the rest.
  Begin,
  /// The chunk joins the earlier ones and waits for the rest.
  Append,
  /// The chunk completes the message together with the earlier ones.
  Complete,
  /// The chunk is a whole message. Earlier chunks are dropped.
  Whole,
}

impl ChunkCollection {
  /// Decides from the place of the chunk in its message.
  #[must_use]
  pub const fn decide(first: bool, last: bool) -> Self {
    match (first, last) {
      | (true, false) => Self::Begin,
      | (false, false) => Self::Append,
      | (false, true) => Self::Complete,
      | (true, true) => Self::Whole,
    }
  }
}
