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

//! Sans-IO inbound system-message sequencing and ACK/NACK stage (`SystemMessageAcker`)
//! (`SystemMessageDelivery.scala:351-412`).

use alloc::collections::BTreeMap;

use fraktor_remote_kernel_domain::system_message::{ReceiptDecision, SeqNo};

use super::SystemMessageReceipt;

/// Tracks per-sender sequence numbers, delivers in-order system messages once, and emits
/// cumulative `Ack` / `Nack` receipts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SystemMessageAcker {
  last_received: BTreeMap<u64, SeqNo>,
  last_receipt: Option<SystemMessageReceipt>,
}

impl SystemMessageAcker {
  /// Creates an empty `SystemMessageAcker` with no recorded senders.
  #[must_use]
  pub const fn new() -> Self {
    Self { last_received: BTreeMap::new(), last_receipt: None }
  }

  /// Highest in-order sequence number delivered for `origin_uid`, or [`SeqNo::ZERO`] if unseen.
  #[must_use]
  pub fn last_received(&self, origin_uid: u64) -> SeqNo {
    self.last_received.get(&origin_uid).copied().unwrap_or(SeqNo::ZERO)
  }

  /// Most recent receipt evaluated by this acker, if any.
  #[must_use]
  pub const fn last_receipt(&self) -> Option<SystemMessageReceipt> {
    self.last_receipt
  }

  /// Evaluates one inbound system message from `origin_uid` with sequence number `seq_no`.
  ///
  /// Delivers only when `seq_no == last_received + 1`, suppresses duplicates with `Ack(last_received)`,
  /// and suppresses gaps with `Nack(last_received)`.
  pub fn receive(&mut self, origin_uid: u64, seq_no: SeqNo) -> Option<SystemMessageReceipt> {
    let before = self.last_received(origin_uid);
    let decision = ReceiptDecision::evaluate(before, seq_no)?;
    if decision.delivered() {
      self.last_received.insert(origin_uid, decision.next_last_received());
    }
    let receipt = SystemMessageReceipt::new(origin_uid, seq_no, before, decision);
    self.last_receipt = Some(receipt);
    Some(receipt)
  }

  /// Clears all per-sender sequence tracking and the last receipt record.
  pub fn reset(&mut self) {
    self.last_received.clear();
    self.last_receipt = None;
  }
}
