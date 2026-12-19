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
//! messages the consumer has not confirmed yet. Recovery after transport loss
//! and durable queues are outside this protocol.

mod confirmed;
mod consumer;
mod consumer_command;
mod consumer_controller;
mod delivery_value;
mod message_with_confirmation;
mod producer;
mod producer_command;
mod producer_controller;
mod request_next;

pub use confirmed::Confirmed;
use consumer::Consumer;
use consumer_command::ConsumerCommand;
pub use consumer_controller::ConsumerController;
pub use delivery_value::Delivery;
pub use message_with_confirmation::MessageWithConfirmation;
use producer::Producer;
use producer_command::ProducerCommand;
pub use producer_controller::ProducerController;
pub use request_next::RequestNext;
