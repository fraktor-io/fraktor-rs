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

//! Resend buffer tracking unacknowledged and negatively acknowledged system messages
//! (`AckedDelivery.scala:109-156`).

use alloc::{boxed::Box, vec::Vec};

use super::DeliveryAck;
use crate::kernel::reliable_delivery::reliable_delivery_supervisor::{DeliverySend, HopelessAssociationError};

/// Bounded resend buffer for sequenced system messages awaiting acknowledgement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AckedSendBuffer {
  /// Maximum number of unacknowledged messages retained.
  pub capacity: usize,
  /// Buffered messages not yet cumulatively acknowledged.
  pub non_acked: Vec<DeliverySend>,
  /// Buffered messages explicitly negatively acknowledged.
  pub nacked: Vec<DeliverySend>,
  /// Highest sequence number stored in this buffer, if any.
  pub max_seq: Option<u64>,
}

impl AckedSendBuffer {
  /// Creates an empty resend buffer with the given capacity.
  #[must_use]
  pub const fn new(capacity: usize) -> Self {
    Self { capacity, non_acked: Vec::new(), nacked: Vec::new(), max_seq: None }
  }

  /// Returns `true` when neither `non_acked` nor `nacked` contains any messages.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.non_acked.is_empty() && self.nacked.is_empty()
  }

  /// Clears all buffered messages and resets `max_seq`.
  pub fn clear(&mut self) {
    self.non_acked.clear();
    self.nacked.clear();
    self.max_seq = None;
  }

  /// Stores a sequenced message in the buffer, enforcing monotonicity and capacity.
  ///
  /// # Errors
  /// Returns `NonMonotonicSeq` or `ResendBufferCapacityReached` on violation.
  pub fn buffer(&mut self, msg: DeliverySend) -> Result<(), Box<HopelessAssociationError>> {
    let Some(seq) = msg.seq else {
      return Err(Box::new(HopelessAssociationError::NonMonotonicSeq(0, self.max_seq)));
    };
    if self.max_seq.is_some_and(|max| seq <= max) {
      return Err(Box::new(HopelessAssociationError::NonMonotonicSeq(seq, self.max_seq)));
    }
    if self.non_acked.len() >= self.capacity {
      return Err(Box::new(HopelessAssociationError::ResendBufferCapacityReached(self.capacity)));
    }
    self.non_acked.push(msg);
    self.max_seq = Some(seq);
    Ok(())
  }

  /// Applies an incoming acknowledgement, pruning acknowledged entries and updating `nacked`.
  ///
  /// # Errors
  /// Returns `ResendUnfulfillable` if a selective NACK is no longer buffered.
  pub fn acknowledge(&mut self, ack: &DeliveryAck) -> Result<(), Box<HopelessAssociationError>> {
    if self.max_seq.is_none_or(|max| ack.cumulative_ack > max) {
      return Ok(());
    }
    if !ack.nacks.iter().all(|seq| self.nacked.iter().chain(self.non_acked.iter()).any(|m| m.seq == Some(*seq))) {
      return Err(Box::new(HopelessAssociationError::ResendUnfulfillable));
    }
    let new_nacked: Vec<DeliverySend> = self
      .nacked
      .iter()
      .chain(self.non_acked.iter())
      .copied()
      .filter(|msg| msg.seq.is_some_and(|seq| ack.nacks.contains(&seq)))
      .collect();
    self.non_acked.retain(|msg| msg.seq.is_some_and(|seq| seq > ack.cumulative_ack));
    self.nacked = new_nacked;
    Ok(())
  }
}
