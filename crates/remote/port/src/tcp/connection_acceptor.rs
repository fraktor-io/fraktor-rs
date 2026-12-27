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

//! Who gets the connections of a listener (`ArteryTcpTransport.scala:272-275`).

use alloc::boxed::Box;

use super::RemoteTcpIncomingPort;

/// Takes the connections of a [`RemoteTcpListenerPort`](super::RemoteTcpListenerPort).
pub trait ConnectionAcceptor: Send + Sync {
  /// Takes a connection that a peer has opened. The listener accepts the next one after this call.
  fn accepted(&self, connection: Box<dyn RemoteTcpIncomingPort>);
}
