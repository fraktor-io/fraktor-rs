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

//! A listening socket.

use super::errors::IoError;
use super::ids::OperationId;
use super::requests::AcceptMode;

/// A listening socket. Its selector owns the socket, so a drop of the handle closes nothing.
pub trait TcpListenerChannel: Send + Sync {
  /// Accepts one connection. Ends with `Accepted`, `AcceptWouldBlock`, `AcceptFailed` or `AcceptCancelled`.
  ///
  /// # Errors
  ///
  /// Returns why the request was not accepted.
  fn accept(&self, op: OperationId, mode: AcceptMode) -> Result<(), IoError>;

  /// Cancels the accept `op`, unless it has ended.
  fn cancel_accept(&self, op: OperationId);
}
