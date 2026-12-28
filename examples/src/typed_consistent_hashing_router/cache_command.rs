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

//! Commands of the typed cache.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::Cached;

/// Protocol of the cache routees and of the pool in front of them.
#[derive(Clone)]
pub enum CacheCommand {
  /// Stores `value` under `key`.
  Entry {
    /// Cache key.
    key: String,
    /// Value stored under the key.
    value: String,
  },
  /// Asks for the value stored under `key`.
  Get {
    /// Cache key.
    key: String,
    /// Receives the answer.
    reply_to: ActorRef<Cached>,
  },
  /// Removes the value stored under `key`.
  Evict {
    /// Cache key.
    key: String,
  },
}

impl CacheCommand {
  /// Returns the key that chooses the routee.
  ///
  /// The match covers every command, so a command without a hash key does not compile.
  #[must_use]
  pub fn hash_key(&self) -> String {
    match self {
      | Self::Entry { key, .. } | Self::Get { key, .. } | Self::Evict { key } => key.clone(),
    }
  }
}
