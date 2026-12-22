// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The uid an actor system draws at startup.

use crate::kernel::execution_host;

#[cfg(test)]
#[path = "system_uid_test.rs"]
mod tests;

/// The random uid of one actor system.
///
/// Mirrors `LocalActorRefProvider.systemUid`
/// (`ActorRefProvider.scala:800-801`), a `Long` drawn with
/// `ThreadLocalRandom.current.nextLong()` when the system starts, which
/// `ActorSystem.uid` returns (`ActorSystem.scala:807-810, 862-873`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SystemUid(i64);

impl SystemUid {
  /// Draws a uid from the host's source of randomness
  /// ([`ExecutionHost::random_u64`](fraktor_actor_port::ExecutionHost::random_u64)).
  pub(crate) fn draw() -> Self {
    Self(i64::from_ne_bytes(execution_host::random_u64().to_ne_bytes()))
  }

  /// Returns the uid as Pekko's `Long`.
  pub(crate) fn value(self) -> i64 {
    self.0
  }
}
