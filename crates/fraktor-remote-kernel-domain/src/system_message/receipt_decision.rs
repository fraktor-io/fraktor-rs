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

//! Pure inbound ordering judgment for `SystemMessageAcker` (`SystemMessageDelivery.scala:351-412`).

use super::{ReplyKind, SeqNo};

/// Outcome of evaluating one inbound system-message sequence number for a single sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReceiptDecision {
  delivered: bool,
  reply_kind: ReplyKind,
  reply_seq: SeqNo,
  next_last_received: SeqNo,
}

impl ReceiptDecision {
  /// Evaluates `incoming` against the sender's `last_received` sequence number.
  ///
  /// - `incoming == last_received + 1`: deliver once, emit `Ack(incoming)`, advance
  ///   `last_received`.
  /// - `incoming > last_received + 1`: suppress delivery, emit `Nack(last_received)`, keep
  ///   `last_received`.
  /// - `incoming <= last_received`: suppress duplicate, emit `Ack(last_received)`, keep
  ///   `last_received`.
  ///
  /// Returns `None` only when `last_received` is `u64::MAX` and has no representable successor.
  #[must_use]
  pub const fn evaluate(last_received: SeqNo, incoming: SeqNo) -> Option<Self> {
    let Some(expected) = last_received.next() else {
      return None;
    };
    if incoming.raw() == expected.raw() {
      Some(Self { delivered: true, reply_kind: ReplyKind::Ack, reply_seq: incoming, next_last_received: incoming })
    } else if incoming.raw() > expected.raw() {
      Some(Self {
        delivered: false,
        reply_kind: ReplyKind::Nack,
        reply_seq: last_received,
        next_last_received: last_received,
      })
    } else {
      Some(Self {
        delivered: false,
        reply_kind: ReplyKind::Ack,
        reply_seq: last_received,
        next_last_received: last_received,
      })
    }
  }

  /// Whether the inbound system message should be delivered downstream.
  #[must_use]
  pub const fn delivered(&self) -> bool {
    self.delivered
  }

  /// Kind of control reply (`Ack` or `Nack`) to send back to the origin.
  #[must_use]
  pub const fn reply_kind(&self) -> ReplyKind {
    self.reply_kind
  }

  /// Sequence number carried in the control reply.
  #[must_use]
  pub const fn reply_seq(&self) -> SeqNo {
    self.reply_seq
  }

  /// Updated `last_received` sequence number for this sender.
  #[must_use]
  pub const fn next_last_received(&self) -> SeqNo {
    self.next_last_received
  }
}
