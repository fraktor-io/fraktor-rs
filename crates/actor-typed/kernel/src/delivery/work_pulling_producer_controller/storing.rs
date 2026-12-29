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

//! A message that the durable queue is storing.

use alloc::string::String;

use fraktor_actor_kernel::kernel::Done;

use super::HandOver;
use crate::{
  actor_ref::ActorRef,
  delivery::durable_producer_queue::{ConfirmationQualifier, MessageSent},
};

/// What the controller keeps until the queue has acknowledged a message: `PreselectedWorker`,
/// `replyAfterStore` and `handOver` of Pekko (`WorkPullingProducerControllerImpl.scala:99-111`).
pub(super) struct Storing<T> {
  pub(super) message: T,
  /// The worker is chosen before the storage, because its qualifier is stored with the message.
  pub(super) out_key: String,
  pub(super) qualifier: ConfirmationQualifier,
  pub(super) reply_to: Option<ActorRef<Done>>,
  pub(super) hand_over: Option<HandOver>,
  pub(super) timestamp_millis: i64,
}

impl<T: Clone> Storing<T> {
  pub(super) fn message_sent(&self, seq_nr: u64) -> MessageSent<T> {
    let ack = self.reply_to.is_some();
    MessageSent::new(seq_nr, self.message.clone(), ack, self.qualifier.clone(), self.timestamp_millis)
  }
}
