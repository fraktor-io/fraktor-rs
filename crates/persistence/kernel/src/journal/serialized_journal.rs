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

//! The journal around a plugin that stores bytes.

use alloc::{boxed::Box, string::ToString, vec::Vec};
use core::cell::RefCell;

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError,
  message::Message,
  serialization::{Serialization, SerializerId},
  sync::{Arc, LendCell},
};
use fraktor_persistence_port::journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch};

use super::{protocol::AtomicWrite, EventJournal, EventJournalFuture, EventRecoveryCallback};
use crate::{adapter::PersistentRepr, catch_panic::catch_panic};

/// Turns events into bytes for a [`JournalPort`] and back.
///
/// In Pekko such a plugin serializes the events itself and rejects an atomic write that fails or
/// throws (`AsyncWriteJournal.scala:474-484`). Here all of them share this step.
pub(super) struct SerializedJournal<J> {
  journal: J,
  serialization: Arc<Serialization>,
}

impl<J: JournalPort> SerializedJournal<J> {
  pub(super) const fn new(journal: J, serialization: Arc<Serialization>) -> Self {
    Self { journal, serialization }
  }

  pub(super) const fn plugin(&self) -> &J {
    &self.journal
  }

  /// A serializer that panics rejects its atomic write only, so the others go on and the circuit breaker
  /// counts no failure.
  fn serialize(&self, write: &AtomicWrite) -> Result<JournalWriteBatch, ActorError> {
    catch_panic(|| {
      let events = write.payload();
      let records = events.iter().map(|repr| repr.to_journal_record(&self.serialization)).collect::<Result<_, _>>()?;
      Ok(JournalWriteBatch::new(Arc::clone(&events[0].persistence_id), records)?)
    })
  }
}

impl<J: JournalPort> EventJournal for SerializedJournal<J> {
  fn write_messages(&self, writes: Vec<AtomicWrite>) -> EventJournalFuture<'_, Vec<Result<(), ActorError>>> {
    Box::pin(async move {
      let mut batches = Vec::with_capacity(writes.len());
      let serialized: Vec<_> =
        writes.iter().map(|write| self.serialize(write).map(|batch| batches.push(batch))).collect();
      let decisions = if batches.is_empty() { Vec::new() } else { self.journal.write_messages(batches).await? };
      if decisions.is_empty() {
        return Ok(serialized);
      }
      let mut decisions = decisions.into_iter().map(|decision| decision.map_err(ActorError::from));
      let mut results: Vec<_> = serialized
        .into_iter()
        .filter_map(|result| match result {
          | Ok(()) => decisions.next(),
          | Err(cause) => Some(Err(cause)),
        })
        .collect();
      // A plugin with a wrong number of decisions gets a wrong number of results.
      results.extend(decisions);
      Ok(results)
    })
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    mut recovery_callback: EventRecoveryCallback,
  ) -> EventJournalFuture<'a, ()> {
    let failure = Arc::new(LendCell::new(RefCell::new(None)));
    let (serialization, failed) = (Arc::clone(&self.serialization), Arc::clone(&failure));
    let callback = Box::new(move |record| {
      deserialize(record, &serialization).and_then(&mut recovery_callback).map_err(|cause| {
        let stop = JournalError::Serialization(cause.to_string().into());
        if let Some(failed) = failed.lend() {
          failed.replace(Some(cause));
        }
        stop
      })
    });
    Box::pin(async move {
      let ended = self.journal.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, callback).await;
      // The failure of the callback is the cause, and not that the plugin has stopped for it.
      ended.map_err(|cause| failure.lend().and_then(|failure| failure.take()).unwrap_or_else(|| cause.into()))
    })
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> EventJournalFuture<'a, ()> {
    Box::pin(async move { Ok(self.journal.delete_messages_to(persistence_id, to_sequence_nr).await?) })
  }

  fn read_highest_sequence_nr<'a>(&'a self, persistence_id: &'a str, from: u64) -> EventJournalFuture<'a, u64> {
    Box::pin(async move { Ok(self.journal.read_highest_sequence_nr(persistence_id, from).await?) })
  }
}

/// Makes the event of `record`. Nobody reads the payload of a deleted one, so its bytes may be unreadable
/// (`AsyncWriteJournal.scala:358-359`).
fn deserialize(record: JournalRecord, serialization: &Serialization) -> Result<PersistentRepr, ActorError> {
  let payload = if record.deleted {
    Message::new(())
  } else {
    let serializer_id = SerializerId::new(record.serializer_id);
    catch_panic(|| Ok(serialization.deserialize(&record.payload, serializer_id, &record.manifest)?))?
  };
  Ok(PersistentRepr {
    persistence_id: record.persistence_id,
    sequence_nr: record.sequence_nr,
    writer_uuid: record.writer_uuid,
    timestamp_millis: record.timestamp_millis,
    manifest: record.adapter_manifest,
    tags: record.tags,
    deleted: record.deleted,
    payload,
    sender: None,
  })
}
