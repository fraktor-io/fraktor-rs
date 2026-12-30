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

//! The contract of a journal that takes events as the actors persist them.

use alloc::{boxed::Box, vec::Vec};
use core::pin::Pin;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_persistence_port::PortFuture;

use super::protocol::AtomicWrite;
use crate::adapter::PersistentRepr;

/// An operation that borrows its journal.
pub type EventJournalFuture<'a, T> = Pin<Box<dyn PortFuture<Output = Result<T, ActorError>> + 'a>>;

/// Takes the events of a replay, one at a time (`AsyncRecovery.scala:52-53`). An error means that the
/// caller wants no more events.
pub type EventRecoveryCallback = Box<dyn FnMut(PersistentRepr) -> Result<(), ActorError> + Send>;

/// A journal plugin that gets each event as an object and decides itself whether it needs bytes.
///
/// These are the methods that a Pekko journal implements (`AsyncWriteJournal.scala:445-527`,
/// `AsyncRecovery.scala:26-73`). There, too, an event reaches the plugin as the object that an event
/// adapter returned, and only the plugin calls the serialization. A plugin that stores bytes
/// implements [`JournalPort`](fraktor_persistence_port::journal::JournalPort) instead, which has the
/// kernel serialize for it. Everything that [`JournalPort`](fraktor_persistence_port::journal::JournalPort)
/// asks of a plugin about calls that overlap or are dropped holds here as well.
pub trait EventJournal: Send + Sync + 'static {
  /// Stores atomic writes. The result has one entry for each of them in their order, or none at all when
  /// all are stored (`AsyncWriteJournal.scala:462-482`):
  ///
  /// - `Err` for a write rejects it. None of its events may be stored then. The persistent actor
  ///   continues.
  /// - A failure of the whole call says nothing about what is stored. The persistent actor stops.
  /// - Any other number of entries fails the call.
  fn write_messages(&self, writes: Vec<AtomicWrite>) -> EventJournalFuture<'_, Vec<Result<(), ActorError>>>;

  /// Hands the stored events of `persistence_id` between the two numbers to `recovery_callback`, in the
  /// order of their numbers and `max` at most (`AsyncRecovery.scala:26-56`). When the callback returns an
  /// error, the replay ends with that error.
  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: EventRecoveryCallback,
  ) -> EventJournalFuture<'a, ()>;

  /// Deletes the events of `persistence_id` up to and including `to_sequence_nr`
  /// (`AsyncWriteJournal.scala:510-514`).
  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> EventJournalFuture<'a, ()>;

  /// Reads the highest number ever stored for `persistence_id`, or 0. `from_sequence_nr` is a hint where to
  /// start the search and no lower bound of the result (`AsyncRecovery.scala:58-73`).
  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> EventJournalFuture<'a, u64>;
}
