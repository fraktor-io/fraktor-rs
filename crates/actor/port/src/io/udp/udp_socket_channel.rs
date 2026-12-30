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

//! A datagram socket.

use core::net::SocketAddr;

use super::outcomes::{UdpRecvOutcome, UdpSendOutcome};
use crate::io::errors::IoError;

/// A datagram socket. Its selector owns the socket, so a drop of the handle closes nothing.
///
/// No method blocks, and each is about one datagram. That nothing can be done now is an outcome and no
/// failure.
pub trait UdpSocketChannel: Send + Sync {
  /// Writes `datagram` to `target`, from a socket without a peer.
  ///
  /// The host really tries, also when no readiness for a write was reported before.
  ///
  /// # Errors
  ///
  /// Returns why the host refused the datagram, for example because it is too long.
  fn try_send_to(&mut self, datagram: &[u8], target: SocketAddr) -> Result<UdpSendOutcome, IoError>;

  /// Writes `datagram` to the peer of a connected socket.
  ///
  /// # Errors
  ///
  /// Returns why the host refused the datagram.
  fn try_send(&mut self, datagram: &[u8]) -> Result<UdpSendOutcome, IoError>;

  /// Reads the next datagram into `buffer`, from the peer only when the socket is connected.
  ///
  /// # Errors
  ///
  /// Returns why nothing was read.
  fn try_recv(&mut self, buffer: &mut [u8]) -> Result<UdpRecvOutcome, IoError>;
}
