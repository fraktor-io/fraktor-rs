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

//! Who is told about a connection (the stage actor in `TcpStages.scala:290-334`).

use alloc::{boxed::Box, string::String};

use super::RemoteTcpConnectionPort;

/// The stream behind a connection. Every method returns without waiting, on whatever thread it is called.
pub trait RemoteTcpObserver: Send + Sync {
  /// The connection is established (`Tcp.Connected`). It reads nothing yet.
  fn connected(&self, connection: Box<dyn RemoteTcpConnectionPort>);

  /// There will be no connection, because of `reason` (`Tcp.CommandFailed`).
  fn connect_failed(&self, reason: String);

  /// The connection has events to [poll](RemoteTcpConnectionPort::poll_event).
  fn events_ready(&self);
}
