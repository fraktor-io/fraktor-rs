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

//! One message on its way from a producer controller to a consumer controller.

use alloc::string::String;

use super::{MessageOrChunk, ProducerController};
use crate::actor_ref::ActorRef;

/// `M` is the message once the consumer controller has all of it.
#[derive(Clone, Debug)]
pub(super) struct SequencedMessage<T, M = MessageOrChunk<T>> {
  pub(super) producer_id: String,
  pub(super) seq_nr: u64,
  pub(super) message: M,
  /// The consumer controller associates with `producer_controller` on this message.
  pub(super) first: bool,
  /// The producer controller wants an `Ack` for this message.
  pub(super) ack: bool,
  pub(super) registration_id: u64,
  pub(super) producer_controller: ActorRef<ProducerController<T>>,
}

impl<T, M> SequencedMessage<T, M> {
  /// Takes the payload out.
  pub(super) fn split(self) -> (M, SequencedMessage<T, ()>) {
    let envelope = SequencedMessage {
      producer_id: self.producer_id,
      seq_nr: self.seq_nr,
      message: (),
      first: self.first,
      ack: self.ack,
      registration_id: self.registration_id,
      producer_controller: self.producer_controller,
    };
    (self.message, envelope)
  }
}

impl<T> SequencedMessage<T, ()> {
  /// Puts a payload in.
  pub(super) fn with_message<N>(self, message: N) -> SequencedMessage<T, N> {
    SequencedMessage {
      producer_id: self.producer_id,
      seq_nr: self.seq_nr,
      message,
      first: self.first,
      ack: self.ack,
      registration_id: self.registration_id,
      producer_controller: self.producer_controller,
    }
  }
}
