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

//! The kinds of failures that the kernel tells apart.

use core::fmt;

/// The kinds of failures that the kernel tells apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IoErrorKind {
  /// Nothing can be done now. Waiting for an [`Interest`](crate::io::requests::Interest) helps.
  WouldBlock,
  /// The host cannot do this at all.
  Unsupported,
  /// The registration, the selector or the socket is closed.
  Closed,
  /// The address is in use.
  AddressInUse,
  /// The address does not belong to the host.
  AddressNotAvailable,
  /// The peer refused the connection.
  ConnectionRefused,
  /// The peer reset the connection.
  ConnectionReset,
  /// The connection broke while bytes were written.
  BrokenPipe,
  /// A write of some bytes took none of them.
  WriteZero,
  /// The peer did not answer in time.
  TimedOut,
  /// The user may not do this.
  PermissionDenied,
  /// The file does not exist.
  NotFound,
  /// Every other failure.
  Other,
}

impl fmt::Display for IoErrorKind {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(match self {
      | Self::WouldBlock => "operation would block",
      | Self::Unsupported => "unsupported",
      | Self::Closed => "closed",
      | Self::AddressInUse => "address in use",
      | Self::AddressNotAvailable => "address not available",
      | Self::ConnectionRefused => "connection refused",
      | Self::ConnectionReset => "connection reset",
      | Self::BrokenPipe => "broken pipe",
      | Self::WriteZero => "write took no bytes",
      | Self::TimedOut => "timed out",
      | Self::PermissionDenied => "permission denied",
      | Self::NotFound => "not found",
      | Self::Other => "other error",
    })
  }
}
