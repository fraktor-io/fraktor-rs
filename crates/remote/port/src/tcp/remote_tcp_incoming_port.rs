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

//! An accepted connection without a stream (`TcpConnection.waitingForRegistration`).

use alloc::boxed::Box;

use super::RemoteTcpObserver;

/// A connection that a listener has accepted. Dropping it closes the socket.
pub trait RemoteTcpIncomingPort: Send {
  /// Hands the connection to `observer` (`Tcp.Register`), which gets
  /// [`connected`](RemoteTcpObserver::connected) or [`connect_failed`](RemoteTcpObserver::connect_failed),
  /// exactly once.
  fn register(self: Box<Self>, observer: Box<dyn RemoteTcpObserver>);
}
