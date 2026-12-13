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

//! Trait for messages that supply their own consistent hash key.

use crate::kernel::routing::ConsistentHashKey;

/// Messages that define their own consistent hash key.
///
/// Mirrors `org.apache.pekko.routing.ConsistentHashingRouter.ConsistentHashable`
/// (`ConsistentHashing.scala:51-53`). Send such messages via
/// [`Message::from_hashable`](crate::kernel::message::Message::from_hashable)
/// so the router can read the key without a `ConsistentHashMapping` or
/// [`ConsistentHashableEnvelope`](super::ConsistentHashableEnvelope).
pub trait ConsistentHashable: Send + Sync {
  /// Returns the key data to be hashed for routee selection.
  fn consistent_hash_key(&self) -> ConsistentHashKey;
}
