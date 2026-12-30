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

//! What follows a try to send a datagram.

use core::fmt;

/// What follows a try to send a datagram.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SendAttempt {
  /// The host has the datagram.
  Done,
  /// The host had no room. The datagram waits until the socket can be written.
  TryLater,
  /// The host had no room, and the datagram is given up.
  Fail,
}

impl fmt::Debug for SendAttempt {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Done => f.write_str("Done"),
      | Self::TryLater => f.write_str("TryLater"),
      | Self::Fail => f.write_str("Fail"),
    }
  }
}
