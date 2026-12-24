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

//! Local point-to-point delivery with producer demand and explicit confirmation.
//!
//! A producer that sends through [`RequestNext::ask_next_to`] is told each
//! message's sequence number once the consumer confirms it.
//!
//! A registered consumer that stops can be replaced; the producer resends the
//! messages the consumer has not confirmed yet. A producer controller can be
//! replaced too: the consumer controller switches when the first message of the
//! new one arrives. Recovery after transport loss and durable queues are outside
//! this protocol.

use alloc::string::String;

use crate::actor_ref::ActorRef;

mod confirmed;
mod consumer;
mod consumer_command;
mod consumer_controller;
mod message_with_confirmation;
mod not_local_exception;
mod producer;
mod producer_command;
mod producer_connection;
mod producer_controller;
mod request_next;
mod sequenced_message;

pub use confirmed::Confirmed;
use consumer::Consumer;
use consumer_command::ConsumerCommand;
pub use consumer_controller::ConsumerController;
pub use message_with_confirmation::MessageWithConfirmation;
pub use not_local_exception::NotLocalException;
use producer::Producer;
use producer_command::ProducerCommand;
use producer_connection::ProducerConnection;
pub use producer_controller::ProducerController;
pub use request_next::RequestNext;
use sequenced_message::SequencedMessage;

/// A single message awaiting confirmation. Send exactly one [`Confirmed`]
/// to [`Self::confirm_to`] before processing the next delivery.
#[derive(Clone, Debug)]
pub struct Delivery<T> {
  /// Stable identifier of the producer.
  pub producer_id: String,
  /// Sequence number assigned by the producer controller, starting at one.
  pub seq_nr: u64,
  /// Payload supplied by the producer.
  pub message: T,
  /// Address for the consumer's acknowledgement.
  pub confirm_to: ActorRef<Confirmed>,
}
