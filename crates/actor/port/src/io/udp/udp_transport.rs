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

//! The UDP capabilities of a host.

use alloc::boxed::Box;

use super::{UdpOpenRequest, UdpSocketChannel};
use crate::io::errors::IoError;
use crate::io::ids::{ChannelKey, OperationId, SelectorId};
use crate::io::{IoEventSink, IoSelector};

/// The UDP capabilities of a host. Mirrors `SelectorProvider` and `DatagramChannel.open`.
pub trait UdpTransport: Send + Sync {
  /// Opens the selector `id`, which posts its events to `sink`.
  ///
  /// The selector drops `sink` when it has shut down. It waits for the sockets that [`open`](Self::open)
  /// makes, and closes them, as for a TCP socket. The mode of a close says nothing about them. A selector
  /// of a host without TCP refuses the requests of TCP as
  /// [`Unsupported`](crate::io::errors::IoErrorKind::Unsupported).
  ///
  /// # Errors
  ///
  /// Returns why the host could not open a selector.
  fn open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError>;

  /// Opens a socket as `key`, at the selector of this transport that `key` names.
  ///
  /// Applies the options, and then binds and connects. The registration of the socket ends with `Bound`
  /// or `BindFailed`, and that of a [`Connect`](UdpOpenRequest::Connect) with `Connected` or
  /// `ConnectFailed`. A failure event after a successful `open` means that an option for a bound or a
  /// connected socket could not be applied. The address of a [`SimpleSender`](UdpOpenRequest::SimpleSender) may have the port 0,
  /// because it gets one with its first datagram. The socket waits for nothing until
  /// [`set_interest`](IoSelector::set_interest).
  ///
  /// # Errors
  ///
  /// Returns why the socket was not opened, with the [`phase`](IoError::phase) that failed. It is closed
  /// then, no event is posted for the request, and nothing of `key` is left behind.
  fn open(
    &self,
    key: ChannelKey,
    op: OperationId,
    request: UdpOpenRequest,
  ) -> Result<Box<dyn UdpSocketChannel>, IoError>;
}
