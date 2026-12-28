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

//! How far a replay in batches has come (`AsyncWriteJournal.scala:155-224,378-418`).

/// The events that a persistent actor still waits for in a replay in batches.
///
/// A batch is a range of sequence numbers. The next one starts when the actor has
/// acknowledged the last one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplaySession {
  next: u64,
  to: u64,
  remaining: u64,
  awaiting_ack: bool,
}

impl ReplaySession {
  /// Constructs the session for a request of at most `max` events between `from` and `to`, once
  /// the `highest` sequence number is known. Returns `None` when there is nothing to replay.
  #[must_use]
  pub const fn new(from: u64, to: u64, max: u64, highest: u64) -> Option<Self> {
    let to = if to < highest { to } else { highest };
    if to == 0 || from > to || max == 0 {
      None
    } else {
      Some(Self { next: from, to, remaining: max, awaiting_ack: false })
    }
  }

  /// Returns the first sequence number of the current batch.
  #[must_use]
  pub const fn next(self) -> u64 {
    self.next
  }

  /// Returns how many more events the request allows.
  #[must_use]
  pub const fn remaining(self) -> u64 {
    self.remaining
  }

  /// Returns the last sequence number of the current batch, which covers `batch_size` numbers at
  /// most. A `batch_size` of 0 counts as 1.
  #[must_use]
  pub const fn batch_end(self, batch_size: u64) -> u64 {
    let end = self.next.saturating_add(batch_size.saturating_sub(1));
    if end < self.to {
      end
    } else {
      self.to
    }
  }

  /// Ends the batch up to `batch_end`, in which `replayed` events were read. Returns `None` when
  /// the replay is complete, and a session that waits for the acknowledgement otherwise.
  #[must_use]
  pub const fn complete_batch(self, batch_end: u64, replayed: u64) -> Option<Self> {
    let remaining = self.remaining.saturating_sub(replayed);
    if remaining == 0 || batch_end >= self.to {
      return None;
    }
    match batch_end.checked_add(1) {
      | Some(next) => Some(Self { next, to: self.to, remaining, awaiting_ack: true }),
      | None => None,
    }
  }

  /// Takes the acknowledgement of the last batch. Returns `None` when none is awaited.
  #[must_use]
  pub const fn acknowledge(self) -> Option<Self> {
    if self.awaiting_ack {
      Some(Self { awaiting_ack: false, ..self })
    } else {
      None
    }
  }
}
