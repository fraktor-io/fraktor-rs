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

//! Errors returned by [`super::SendQueue`] lifecycle operations (`SendQueue.scala:133-147`).

use core::{error::Error, fmt};

/// Errors produced when offering to or injecting into a [`super::SendQueue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendQueueError {
  /// The backing queue is at capacity.
  Full,
  /// `offer` was called before a backing queue was injected.
  NotInjected,
  /// `inject` was called more than once on the same send queue.
  AlreadyInjected,
  /// Operation attempted after the send queue has been stopped.
  Stopped,
}

impl fmt::Display for SendQueueError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Full => f.write_str("send queue is full"),
      | Self::NotInjected => f.write_str("offer not allowed before injecting the queue"),
      | Self::AlreadyInjected => f.write_str("send queue has already been injected"),
      | Self::Stopped => f.write_str("send queue is stopped"),
    }
  }
}

impl Error for SendQueueError {}
