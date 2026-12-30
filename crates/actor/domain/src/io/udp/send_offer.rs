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

//! What a socket does with a datagram that somebody wants to send.

use core::fmt;

/// What a socket does with a datagram that somebody wants to send.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SendOffer {
  /// Takes it.
  Take,
  /// Acknowledges it without sending anything, because it is empty.
  Acknowledge,
  /// Turns it down, because an earlier one is not sent yet.
  Refuse,
}

impl fmt::Debug for SendOffer {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Take => f.write_str("Take"),
      | Self::Acknowledge => f.write_str("Acknowledge"),
      | Self::Refuse => f.write_str("Refuse"),
    }
  }
}
