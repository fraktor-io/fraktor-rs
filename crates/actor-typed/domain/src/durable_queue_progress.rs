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

//! How far a durable producer queue has stored and confirmed messages.

use super::DeliveryDemand;

/// The two sequences of `DurableProducerQueue.State` (`DurableProducerQueue.scala:76-81`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DurableQueueProgress {
  /// Sequence that the next message gets.
  pub current: u64,
  /// Highest sequence that was confirmed under any qualifier.
  pub highest_confirmed: u64,
}

impl DurableQueueProgress {
  /// Nothing was stored (`DurableProducerQueue.scala:73-75`).
  pub const EMPTY: Self = Self { current: 1, highest_confirmed: 0 };

  /// Goes on after a message was stored (`DurableProducerQueue.scala:83-85`). A message that is
  /// stored again goes back to its sequence.
  #[must_use]
  pub const fn store(self, seq_nr: u64) -> Self {
    Self { current: seq_nr.saturating_add(1), ..self }
  }

  /// Takes a confirmation. A late one never lowers the highest one
  /// (`DurableProducerQueue.scala:94-95`).
  #[must_use]
  pub const fn confirm(self, seq_nr: u64) -> Self {
    if seq_nr > self.highest_confirmed {
      Self { highest_confirmed: seq_nr, ..self }
    } else {
      self
    }
  }

  /// Whether a stored message stays after a confirmation, which reaches only the messages with
  /// its own qualifier (`DurableProducerQueue.scala:91-93`).
  #[must_use]
  pub const fn keeps(stored: u64, confirmed: u64, same_qualifier: bool) -> bool {
    !same_qualifier || stored > confirmed
  }

  /// The sequence to go on from before any complete message is found, when a queue drops
  /// incomplete ones (`DurableProducerQueue.scala:113`).
  #[must_use]
  pub const fn without_messages(self) -> Self {
    Self { current: self.highest_confirmed.saturating_add(1), ..self }
  }

  /// The demand of a producer controller that starts with this progress
  /// (`ProducerControllerImpl.scala:249-256, 330-341`). The producer is asked for a message at
  /// once only when nothing is unconfirmed. Otherwise a request of the consumer opens the demand.
  #[must_use]
  pub const fn demand(self, all_confirmed: bool) -> DeliveryDemand {
    DeliveryDemand {
      sent: self.current.saturating_sub(1),
      through: self.current,
      confirmed: self.highest_confirmed,
      requested: all_confirmed,
    }
  }
}
