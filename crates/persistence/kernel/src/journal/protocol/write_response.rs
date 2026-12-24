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

//! The responses to a write.

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message, sync::Arc};

use crate::adapter::PersistentRepr;

/// What a journal answers to [`WriteMessages`](super::WriteMessages): first one of
/// the first two, then one response for each event and each message that was only
/// passed through (`JournalProtocol.scala:135-198`).
#[derive(Clone)]
pub enum WriteResponse {
  /// The journal has handled the request. Single writes can still be rejected.
  WriteMessagesSuccessful,
  /// The request failed, and nobody knows what was stored.
  WriteMessagesFailed {
    /// Why it failed.
    cause: ActorError,
    /// The number of atomic writes in the request.
    write_count: usize,
  },
  /// The event is stored.
  WriteMessageSuccess {
    /// The event as the actor sent it.
    persistent: Arc<PersistentRepr>,
    /// The incarnation that sent the request.
    actor_instance_id: i32,
  },
  /// The event is not stored, for example because it cannot be serialized.
  WriteMessageRejected {
    /// The event as the actor sent it.
    message: Arc<PersistentRepr>,
    /// Why it was rejected.
    cause: ActorError,
    /// The incarnation that sent the request.
    actor_instance_id: i32,
  },
  /// The request with this event failed.
  WriteMessageFailure {
    /// The event as the actor sent it.
    message: Arc<PersistentRepr>,
    /// Why the request failed.
    cause: ActorError,
    /// The incarnation that sent the request.
    actor_instance_id: i32,
  },
  /// A message that was only passed through, also when the request failed.
  LoopMessageSuccess {
    /// The message.
    message: Message,
    /// The incarnation that sent the request.
    actor_instance_id: i32,
  },
}
