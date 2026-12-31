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

//! What a durable queue has stored.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  vec::Vec,
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_typed_domain::{ChunkCollection, DurableQueueProgress};

use super::{ConfirmationQualifier, MessageSent};

/// The sequence numbers and the unconfirmed messages of a durable queue
/// (`DurableProducerQueue.scala:73-134`).
#[derive(Clone, Debug, PartialEq)]
pub struct State<T> {
  /// Sequence number that the next message gets.
  pub current_seq_nr: u64,
  /// Highest sequence number that was confirmed under any qualifier.
  pub highest_confirmed_seq_nr: u64,
  /// Sequence number and timestamp of the last confirmation of each qualifier.
  pub confirmed_seq_nr: BTreeMap<ConfirmationQualifier, (u64, i64)>,
  /// The messages that are not confirmed, in the order in which they were stored. The state drops
  /// each of them by itself, because a second `Drop` that panics during an unwind ends the process.
  pub unconfirmed: DropOneByOne<Vec<MessageSent<T>>>,
}

impl<T> State<T> {
  /// The state of a queue that has stored nothing.
  #[must_use]
  pub const fn empty() -> Self {
    let DurableQueueProgress { current, highest_confirmed } = DurableQueueProgress::EMPTY;
    Self {
      current_seq_nr: current,
      highest_confirmed_seq_nr: highest_confirmed,
      confirmed_seq_nr: BTreeMap::new(),
      unconfirmed: DropOneByOne(Vec::new()),
    }
  }

  /// Adds a message that is to be sent.
  #[must_use]
  pub fn add_message_sent(mut self, sent: MessageSent<T>) -> Self {
    let progress = self.progress().store(sent.seq_nr);
    self.unconfirmed.push(sent);
    self.with_progress(progress)
  }

  /// Removes the messages with `confirmation_qualifier` up to `seq_nr`, and remembers the
  /// confirmation.
  #[must_use]
  pub fn confirmed(
    mut self,
    seq_nr: u64,
    confirmation_qualifier: impl Into<ConfirmationQualifier>,
    timestamp_millis: i64,
  ) -> Self {
    let qualifier = confirmation_qualifier.into();
    let progress = self.progress().confirm(seq_nr);
    let is_confirmed = |sent: &mut MessageSent<T>| {
      !DurableQueueProgress::keeps(sent.seq_nr, seq_nr, sent.confirmation_qualifier == qualifier)
    };
    drop(DropOneByOne(self.unconfirmed.extract_if(.., is_confirmed).collect::<Vec<_>>()));
    self.confirmed_seq_nr.insert(qualifier, (seq_nr, timestamp_millis));
    self.with_progress(progress)
  }

  /// Forgets the last confirmations of qualifiers that are not in use any more.
  #[must_use]
  pub fn cleanup(mut self, confirmation_qualifiers: &BTreeSet<ConfirmationQualifier>) -> Self {
    self.confirmed_seq_nr.retain(|qualifier, _| !confirmation_qualifiers.contains(qualifier));
    self
  }

  /// Drops the chunks of a message that was not stored completely before a crash. A queue calls it
  /// when it starts, because such chunks must not be sent again.
  #[must_use]
  pub fn cleanup_partial_chunked_messages(mut self) -> Self {
    if self.unconfirmed.iter().all(|sent| sent.is_first_chunk() && sent.is_last_chunk()) {
      return self;
    }
    let mut progress = self.progress().without_messages();
    let mut waiting = DropOneByOne(Vec::new());
    let mut complete = DropOneByOne(Vec::with_capacity(self.unconfirmed.len()));
    for sent in self.unconfirmed {
      let place = ChunkCollection::decide(sent.is_first_chunk(), sent.is_last_chunk());
      if matches!(place, ChunkCollection::Begin | ChunkCollection::Whole) {
        waiting.clear();
      }
      if matches!(place, ChunkCollection::Begin | ChunkCollection::Append) {
        waiting.push(sent);
      } else {
        progress = progress.store(sent.seq_nr);
        complete.append(&mut waiting);
        complete.push(sent);
      }
    }
    self.unconfirmed = complete;
    self.with_progress(progress)
  }

  pub(in crate::delivery) const fn progress(&self) -> DurableQueueProgress {
    DurableQueueProgress { current: self.current_seq_nr, highest_confirmed: self.highest_confirmed_seq_nr }
  }

  fn with_progress(self, progress: DurableQueueProgress) -> Self {
    Self { current_seq_nr: progress.current, highest_confirmed_seq_nr: progress.highest_confirmed, ..self }
  }
}
