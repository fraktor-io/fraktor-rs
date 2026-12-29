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

//! Point-to-point reliable delivery with producer demand, gap detection,
//! timer-driven retries, bounded consumer stashing, and explicit confirmation.
//!
//! A producer that sends through [`RequestNext::ask_next_to`] receives the message's
//! sequence number after the consumer confirms it. With a durable queue, the reply
//! follows successful storage and can precede delivery to the consumer.
//!
//! A registered consumer that stops can be replaced; the producer sends only
//! the first unconfirmed message until that confirmation arrives, then resends
//! the rest. A producer controller can be replaced too: the consumer controller
//! switches when the first message of the new one arrives.
//!
//! Large messages can be sent in chunks
//! ([`ProducerControllerSettings::chunk_large_messages_bytes`]).
//!
//! A producer controller can keep its messages in a [`durable_producer_queue`],
//! which gives back the unconfirmed ones after a crash.
//!
//! A [`work_pulling_producer_controller`] spreads the messages of one producer over several
//! consumer controllers.

use alloc::{format, string::String};

use crate::actor_ref::ActorRef;

mod chunked_message;
mod collected_chunks;
mod confirmed;
mod consumer;
mod consumer_command;
mod consumer_controller;
mod consumer_controller_settings;
mod delivery_argument_error;
mod delivery_state_error;
pub mod durable_producer_queue;
mod message_or_chunk;
mod message_with_confirmation;
mod producer;
mod producer_command;
mod producer_connection;
mod producer_controller;
mod producer_controller_settings;
mod remaining_chunks;
mod request_next;
mod sequenced_message;
pub mod work_pulling_producer_controller;

use chunked_message::serialization;
pub use chunked_message::ChunkedMessage;
use collected_chunks::CollectedChunks;
pub use confirmed::Confirmed;
use consumer::Consumer;
use consumer_command::ConsumerCommand;
pub use consumer_controller::ConsumerController;
pub use consumer_controller_settings::ConsumerControllerSettings;
pub use delivery_argument_error::DeliveryArgumentError;
pub use delivery_state_error::DeliveryStateError;
pub use message_or_chunk::MessageOrChunk;
pub use message_with_confirmation::MessageWithConfirmation;
use producer::Producer;
use producer_command::ProducerCommand;
use producer_connection::ProducerConnection;
pub use producer_controller::ProducerController;
pub use producer_controller_settings::ProducerControllerSettings;
use remaining_chunks::RemainingChunks;
pub use request_next::RequestNext;
use sequenced_message::SequencedMessage;

/// Fails with [`DeliveryArgumentError::NotLocal`] when the address of `actor` has a
/// host. The text says `Consumer` for a producer too, matching
/// `ConsumerControllerImpl.scala:228-231` and
/// `ProducerControllerImpl.scala:346-349`.
pub(super) fn enforce_local<T>(actor: &ActorRef<T>) -> Result<(), DeliveryArgumentError> {
  if actor.path().root().address().has_global_scope() {
    Err(DeliveryArgumentError::NotLocal { actor: format!("{actor:?}") })
  } else {
    Ok(())
  }
}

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
