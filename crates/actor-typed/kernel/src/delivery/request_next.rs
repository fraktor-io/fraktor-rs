// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Demand signalled to a producer.

use alloc::string::String;

use super::MessageWithConfirmation;
use crate::actor_ref::ActorRef;

/// Permission to send exactly one message to the producer controller.
///
/// Another message for the same request may arrive when no demand is left, and then fails the
/// producer controller.
#[derive(Clone, Debug)]
pub struct RequestNext<T> {
  /// Stable identifier of the producer.
  pub producer_id: String,
  /// Sequence number that will be assigned to the next message.
  pub current_seq_nr: u64,
  /// Highest sequence number confirmed by the consumer.
  ///
  /// When a request of the consumer caused this demand, this is the confirmation in that request.
  /// It is 0 when a new consumer has not confirmed anything yet, even if an earlier consumer has.
  pub confirmed_seq_nr: u64,
  /// Destination for one payload.
  pub send_next_to: ActorRef<T>,
  /// Destination for one payload whose sender wants a reply after durable storage
  /// or, without a durable queue, after consumer confirmation.
  pub ask_next_to: ActorRef<MessageWithConfirmation<T>>,
}
