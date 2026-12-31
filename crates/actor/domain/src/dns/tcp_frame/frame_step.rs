// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a DNS client does with the bytes that it has.

use super::LengthPrefix;

#[cfg(test)]
#[path = "frame_step_test.rs"]
mod tests;

/// What the bytes that came so far allow.
///
/// Mirrors the branches of `TcpDnsClient.ready` for `Tcp.Received`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameStep {
  /// The first message is not complete, so all bytes are kept.
  WaitForMore,
  /// The first message is complete and nothing follows it.
  Answer,
  /// The first message is complete, and what follows it begins at this offset.
  AnswerAndGoOn(usize),
}

impl FrameStep {
  /// Judges `buffered` bytes that begin with `prefix`. There is no prefix as long as there are fewer than
  /// [`LengthPrefix::SIZE`] bytes.
  #[must_use]
  pub const fn after(buffered: usize, prefix: Option<LengthPrefix>) -> Self {
    let Some(prefix) = prefix else {
      return Self::WaitForMore;
    };
    let end = LengthPrefix::SIZE + prefix.length();
    if buffered < end {
      Self::WaitForMore
    } else if buffered == end {
      Self::Answer
    } else {
      Self::AnswerAndGoOn(end)
    }
  }
}
