// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What the flush needs of an association (`FlushOnShutdown.scala:52-60`).

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, supervision::ActorError};

use crate::kernel::control::UniqueAddress;

/// An association that the transport flushes before it shuts down.
pub trait FlushedAssociation: Send + Sync {
  /// Sends [`ActorSystemTerminating`](crate::kernel::serialization::artery::ActorSystemTerminating) to
  /// every queue of the association, with `reply_to` as the sender, and returns the number of
  /// acknowledgements to wait for (`Association.scala:523-526`).
  ///
  /// # Errors
  ///
  /// Whatever keeps the hint from being sent. It ends the flush as a failure.
  fn send_termination_hint(&self, reply_to: &ActorRef) -> Result<u32, ActorError>;

  /// The address of the peer, or `None` before its handshake has completed.
  fn unique_remote_address(&self) -> Option<UniqueAddress>;
}
