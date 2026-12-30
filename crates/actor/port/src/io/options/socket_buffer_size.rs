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

//! The size of a socket buffer.

use fraktor_actor_domain::io::socket_buffer_size;

#[cfg(test)]
#[path = "socket_buffer_size_test.rs"]
mod tests;

/// The size of a socket buffer in bytes, which is positive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SocketBufferSize(i32);

impl SocketBufferSize {
  /// Takes `bytes` as a size, or returns `None` when it is not positive.
  ///
  /// `ReceiveBufferSize` and `SendBufferSize` of Pekko throw an `IllegalArgumentException` then.
  #[must_use]
  pub const fn new(bytes: i32) -> Option<Self> {
    match socket_buffer_size(bytes) {
      | Some(size) => Some(Self(size)),
      | None => None,
    }
  }

  /// The size in bytes.
  #[must_use]
  pub const fn bytes(self) -> i32 {
    self.0
  }
}
