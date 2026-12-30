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

//! What the host was doing when a request failed.

use core::fmt;

/// What the host was doing when a request failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IoPhase {
  /// Opening a selector or a file.
  Open,
  /// Applying a socket option.
  Configure,
  /// Binding a socket or listening on it.
  Bind,
  /// Connecting to a peer.
  Connect,
  /// Accepting a connection.
  Accept,
  /// Registering a socket at a selector or changing what it waits for.
  Register,
  /// Reading.
  Read,
  /// Writing, or ending the outgoing half of a connection.
  Write,
}

impl fmt::Display for IoPhase {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(match self {
      | Self::Open => "open",
      | Self::Configure => "configure",
      | Self::Bind => "bind",
      | Self::Connect => "connect",
      | Self::Accept => "accept",
      | Self::Register => "register",
      | Self::Read => "read",
      | Self::Write => "write",
    })
  }
}
