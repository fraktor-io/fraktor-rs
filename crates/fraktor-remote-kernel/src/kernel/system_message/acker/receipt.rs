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

//! Inbound receipt record produced by `SystemMessageAcker`.

use fraktor_remote_kernel_domain::system_message::{ReceiptDecision, ReplyKind, SeqNo};

/// Result of evaluating one inbound system message in [`super::SystemMessageAcker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SystemMessageReceipt {
  origin_uid: u64,
  seq_no: SeqNo,
  before: SeqNo,
  decision: ReceiptDecision,
}

impl SystemMessageReceipt {
  /// Constructs a receipt record from the sender UID, incoming sequence, prior high-water mark, and decision.
  #[must_use]
  pub const fn new(origin_uid: u64, seq_no: SeqNo, before: SeqNo, decision: ReceiptDecision) -> Self {
    Self { origin_uid, seq_no, before, decision }
  }

  /// Sender origin UID that produced this system message.
  #[must_use]
  pub const fn origin_uid(&self) -> u64 {
    self.origin_uid
  }

  /// Sequence number of the inbound system message.
  #[must_use]
  pub const fn seq_no(&self) -> SeqNo {
    self.seq_no
  }

  /// Sender's `last_received` sequence number immediately before this receipt.
  #[must_use]
  pub const fn before(&self) -> SeqNo {
    self.before
  }

  /// Pure domain [`ReceiptDecision`] computed for this receipt.
  #[must_use]
  pub const fn decision(&self) -> ReceiptDecision {
    self.decision
  }

  /// Whether the inbound system message must be delivered downstream.
  #[must_use]
  pub const fn delivered(&self) -> bool {
    self.decision.delivered()
  }

  /// Control reply kind (`Ack` or `Nack`) to emit back to the sender.
  #[must_use]
  pub const fn reply_kind(&self) -> ReplyKind {
    self.decision.reply_kind()
  }

  /// Sequence number carried in the reply (`Ack` or `Nack`).
  #[must_use]
  pub const fn reply_seq(&self) -> SeqNo {
    self.decision.reply_seq()
  }
}
