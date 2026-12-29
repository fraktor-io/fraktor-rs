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

//! The protocol between a producer controller and the actor that stores its messages.
//!
//! A [`ProducerController`](super::ProducerController) with a durable queue asks it for the
//! unconfirmed messages when it starts ([`Command::LoadState`]), stores every message before it
//! sends it ([`Command::StoreMessageSent`]), and stores every confirmation
//! ([`Command::StoreMessageConfirmed`]). Messages that were not confirmed before a crash are sent
//! again after it.
//!
//! Mirrors `DurableProducerQueue.scala` of Pekko v2.0.0. A queue is any behavior that takes a
//! [`Command`]. [`State`] has the state changes that it needs.

use alloc::string::String;

mod command;
mod message_sent;
mod state;
mod store_message_sent_ack;

pub use command::Command;
pub use message_sent::MessageSent;
pub use state::State;
pub use store_message_sent_ack::StoreMessageSentAck;

/// Separates the confirmations of several consumers. A confirmation reaches only the messages with
/// its own qualifier.
pub type ConfirmationQualifier = String;

/// The qualifier of messages for a single consumer.
pub const NO_QUALIFIER: &str = "";
