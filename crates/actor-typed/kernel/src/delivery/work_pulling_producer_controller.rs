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

//! Work pulling: several workers take messages at their own pace from one producer.
//!
//! A [`WorkPullingProducerController`] finds its workers with a
//! [`ServiceKey`](crate::receptionist::ServiceKey). Each worker is a
//! [`ConsumerController`](super::ConsumerController) that registers itself with that key
//! ([`ConsumerController::with_service_key`](super::ConsumerController::with_service_key)). It can come and go at any
//! time.
//!
//! The order of the messages must not matter, because each message goes to a random worker with
//! demand. The producer gets a [`RequestNext`] while a worker has demand, and may then send one
//! message. A message that no worker can take waits in the controller, up to
//! [`buffer_size`](Settings::buffer_size) messages.
//!
//! What a worker has not confirmed when it stops goes to another worker, so a message can be
//! processed more than once. With a [durable queue](super::durable_producer_queue) the unconfirmed
//! messages also survive the controller.
//!
//! Mirrors `WorkPullingProducerController.scala` of Pekko v2.0.0. The producer and the controller
//! have to run on the same node.

mod command;
mod controller;
mod hand_over;
mod job;
mod message_with_confirmation;
mod origin;
mod request_next;
mod settings;
mod storing;
mod unconfirmed;
mod waiting;
mod work;
mod worker;
mod worker_stats;

use command::Command;
pub use controller::WorkPullingProducerController;
use hand_over::HandOver;
use job::Job;
pub use message_with_confirmation::MessageWithConfirmation;
use origin::Origin;
pub use request_next::RequestNext;
pub use settings::Settings;
use storing::Storing;
use unconfirmed::Unconfirmed;
use waiting::Waiting;
use work::Work;
use worker::Worker;
pub use worker_stats::WorkerStats;
