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

//! What the shutdown of an actor system needs of its remote transport (`RemoteTransport.scala`).

use core::{error::Error, future::Future};

use fraktor_actor_kernel::kernel::Done;

/// A remote transport that the [`RemotingTerminator`](super::RemotingTerminator) shuts down.
///
/// Mirrors `RemoteTransport.shutdown(): Future[Done]`, the one part of the transport that
/// `RemotingTerminator` uses (`RemoteActorRefProvider.scala:92`).
///
/// The actor owns the transport until it stops. An implementation that refers to its actor system
/// must do so weakly, or neither of them is ever dropped.
pub trait RemoteShutdownHandle: Send + Sync + 'static {
  /// Why a shutdown ended as a failure.
  type Error: Error + Send + Sync + 'static;

  /// Flushes the associations and shuts the transport down.
  ///
  /// The future completes when the transport is down, whether that worked or not. The system does
  /// not end before. A later call completes at once.
  fn shutdown(&self) -> impl Future<Output = Result<Done, Self::Error>> + Send + 'static;
}
