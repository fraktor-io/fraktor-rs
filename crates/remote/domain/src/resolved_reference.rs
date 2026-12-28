// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a serialized path was resolved to, and whether to keep it (`ActorRefResolveCache.scala:109-115`).

/// The kinds of reference that the resolve cache tells apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedReference {
  /// No actor lives at the path (`EmptyLocalActorRef`), or the path is none (dead letters).
  EmptyLocal,
  /// An actor of this system. An ask gets its reply at one (`PromiseActorRef`).
  Local {
    /// Whether the reference receives the reply to an ask.
    is_ask_reply: bool,
  },
  /// An actor of another system.
  Remote {
    /// Whether the first element of its path is `temp`.
    is_below_temp: bool,
  },
}

impl ResolvedReference {
  /// Whether the reference serves one request and its reply only
  /// (`InternalActorRef.isTemporaryRef`, `ActorRef.scala:222-229`).
  #[must_use]
  pub const fn is_temporary(self) -> bool {
    match self {
      | Self::EmptyLocal => false,
      | Self::Local { is_ask_reply } => is_ask_reply,
      | Self::Remote { is_below_temp } => is_below_temp,
    }
  }

  /// Whether the cache keeps the reference (`ActorRefResolveCache.scala:109-115`).
  #[must_use]
  pub const fn is_cacheable(self) -> bool {
    match self {
      | Self::EmptyLocal => false,
      | Self::Local { .. } | Self::Remote { .. } => !self.is_temporary(),
    }
  }
}
