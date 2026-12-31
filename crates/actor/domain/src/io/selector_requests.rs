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

//! The requests of a socket at its selector that have not ended.

use super::{ConnectWait, Readiness, ReadyAnswer};

#[cfg(test)]
#[path = "selector_requests_test.rs"]
mod tests;

/// The requests of a socket at its selector that have not ended, as the `interestOps` of a `SelectionKey` tell them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SelectorRequests {
  /// Whether the socket connects. No other request is waited for until that has ended.
  pub connect: ConnectWait,
  /// The next connection of a listener.
  pub accept: bool,
  /// Bytes, or a datagram.
  pub read: bool,
  /// Room for bytes, or for a datagram.
  pub write: bool,
}

impl SelectorRequests {
  /// What the host is asked to wait for.
  ///
  /// The end of a connect shows as room for a write, and a connection that waits for its accept as bytes for a read.
  /// Pekko enables nothing but `OP_CONNECT` before the connect has ended (`TcpOutgoingConnection.scala:108-128`).
  #[must_use]
  pub const fn waits(self) -> Readiness {
    match self.connect {
      | ConnectWait::NoConnect => Readiness { read: self.accept || self.read, write: self.write },
      | ConnectWait::Unasked => Readiness { read: false, write: false },
      | ConnectWait::Asked => Readiness { read: false, write: true },
    }
  }

  /// What the selector does when the socket is `ready`, in the order of `SelectionHandler.scala:172-180`.
  ///
  /// A connect is looked at for any readiness. Nothing else is waited for then, so the host means its end.
  #[must_use]
  pub const fn answered(self, ready: Readiness) -> ReadyAnswer {
    match self.connect {
      | ConnectWait::NoConnect if self.accept && ready.read => ReadyAnswer::Accept,
      | ConnectWait::NoConnect => {
        ReadyAnswer::Transfer(Readiness { read: self.read && ready.read, write: self.write && ready.write })
      },
      | ConnectWait::Unasked | ConnectWait::Asked if ready.is_any() => ReadyAnswer::Connect,
      | ConnectWait::Unasked | ConnectWait::Asked => ReadyAnswer::Transfer(Readiness { read: false, write: false }),
    }
  }
}
