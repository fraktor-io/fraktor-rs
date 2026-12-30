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

//! The owner of a group of sockets, which waits for all of them.

use alloc::boxed::Box;

use super::errors::IoError;
use super::ids::{AcceptedId, ChannelKey, OperationId};
use super::requests::{CloseMode, ConnectRequest, Interest, ListenRequest};
use super::{AcceptedTcpStream, TcpListenerChannel, TcpStreamChannel};
use crate::io::options::SocketOptions;

/// The owner of a group of sockets, which waits for all of them. Mirrors `java.nio.channels.Selector`.
///
/// No method blocks. A method that returns an error has closed what it had opened, posts no event for the
/// request, and leaves nothing of `key` behind.
pub trait IoSelector: Send + Sync {
  /// Opens a listening socket as `key`. Ends with `Bound` or `BindFailed`.
  ///
  /// # Errors
  ///
  /// Returns why the request was not accepted.
  fn bind(
    &self,
    key: ChannelKey,
    op: OperationId,
    request: ListenRequest,
  ) -> Result<Box<dyn TcpListenerChannel>, IoError>;

  /// Connects to a peer as `key`. Ends with `Connected`, `ConnectFailed` or `ConnectPending`.
  ///
  /// # Errors
  ///
  /// Returns why the request was not accepted.
  fn connect(
    &self,
    key: ChannelKey,
    op: OperationId,
    request: ConnectRequest,
  ) -> Result<Box<dyn TcpStreamChannel>, IoError>;

  /// Looks again whether the connect of `key` is finished, after a `ConnectPending`. Ends like
  /// [`connect`](Self::connect).
  ///
  /// # Errors
  ///
  /// Returns why the request was not accepted.
  fn finish_connect(&self, key: ChannelKey, op: OperationId) -> Result<(), IoError>;

  /// Hands out an accepted socket. Only the first call for `id` gets it, and none after its listener has
  /// closed.
  fn take_accepted(&self, id: AcceptedId) -> Option<Box<dyn AcceptedTcpStream>>;

  /// Registers a socket that a selector of the same transport accepted, as `key`. Ends with `Connected`
  /// or `ConnectFailed`.
  ///
  /// # Errors
  ///
  /// Returns why the request was not accepted. The socket is closed then.
  fn adopt(
    &self,
    key: ChannelKey,
    op: OperationId,
    stream: Box<dyn AcceptedTcpStream>,
    options: SocketOptions,
  ) -> Result<Box<dyn TcpStreamChannel>, IoError>;

  /// Waits once for `interest` with `Some(op)`, which ends with `Ready`, and stops waiting with `None`.
  ///
  /// A readiness that was posted before a `None` still arrives. When reading and writing are ready at the
  /// same time, writing is posted first.
  ///
  /// # Errors
  ///
  /// Returns why the request was not accepted.
  fn set_interest(&self, key: ChannelKey, interest: Interest, op: Option<OperationId>) -> Result<(), IoError>;

  /// Ends the requests of `key`, closes its socket and then posts `Closed`. A second call for `key` does
  /// nothing.
  fn cancel_and_close(&self, key: ChannelKey, mode: CloseMode);

  /// Closes every socket, posts `Closed` for each registration, and releases the sink. A second call does
  /// nothing.
  fn shutdown(&self);
}
