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

//! What a producer controller asks of its durable queue.

use super::{ConfirmationQualifier, MessageSent, State, StoreMessageSentAck};
use crate::actor_ref::ActorRef;

/// The commands that a durable queue handles (`DurableProducerQueue.scala:43-71`).
///
/// The two store commands may be repeated. A queue has to recognize a sequence number that it has
/// handled already.
#[derive(Clone, Debug)]
pub enum Command<T> {
  /// Asks at startup for the unconfirmed messages and the current sequence number.
  LoadState {
    /// Receives the state.
    reply_to: ActorRef<State<T>>,
  },
  /// Stores the fact that a message is to be sent.
  StoreMessageSent {
    /// The message.
    sent: MessageSent<T>,
    /// Receives the acknowledgement when the message is stored.
    reply_to: ActorRef<StoreMessageSentAck>,
  },
  /// Stores the fact that a message was delivered and processed. It has no reply.
  StoreMessageConfirmed {
    /// Every message up to this one is confirmed.
    seq_nr: u64,
    /// Qualifier of the confirmed messages.
    confirmation_qualifier: ConfirmationQualifier,
    /// Milliseconds since the Unix epoch, or 0 on a host without a wall clock.
    timestamp_millis: i64,
  },
}
