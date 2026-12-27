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

//! Reads events from a journal plugin and sends them to who replays them.

use alloc::{boxed::Box, string::String, string::ToString};
use core::{iter::from_fn, mem};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  serialization::{Serialization, SerializerId},
  sync::Arc,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord},
  registry::ErasedJournal,
  PortFuture,
};

use super::recovered::Recovered;
use crate::{
  adapter::{EventAdapters, PersistentRepr},
  catch_panic::catch_panic,
  journal::protocol::{ReplayMessages, ReplayResponse},
};

/// The events of one persistence id between two sequence numbers, `max` at most.
pub(super) struct EventRange {
  pub(super) persistence_id: String,
  pub(super) from: u64,
  pub(super) to: u64,
  pub(super) max: u64,
}

impl EventRange {
  pub(super) fn of(request: &ReplayMessages) -> Self {
    let ReplayMessages { from_sequence_nr: from, to_sequence_nr: to, max, .. } = *request;
    Self { persistence_id: request.persistence_id.clone(), from, to, max }
  }
}

/// The part of a journal that reads.
#[derive(Clone)]
pub(in crate::journal) struct EventReader {
  journal: Arc<dyn ErasedJournal>,
  adapters: Arc<EventAdapters>,
  serialization: Arc<Serialization>,
}

impl EventReader {
  pub(in crate::journal) const fn new(
    journal: Arc<dyn ErasedJournal>,
    adapters: Arc<EventAdapters>,
    serialization: Arc<Serialization>,
  ) -> Self {
    Self { journal, adapters, serialization }
  }

  pub(super) fn highest_sequence_nr(
    &self,
    request: &ReplayMessages,
  ) -> impl PortFuture<Output = Result<u64, ActorError>> + 'static {
    let (journal, persistence_id) = (Arc::clone(&self.journal), request.persistence_id.clone());
    let from = request.from_sequence_nr.saturating_sub(1);
    async move { Ok(journal.read_highest_sequence_nr_erased(&persistence_id, from).await?) }
  }

  /// Sends the events of `range` to `receiver` as the plugin hands them over, and
  /// returns how many the plugin has handed over, deleted ones included.
  pub(super) fn replay(
    &self,
    range: EventRange,
    receiver: ActorRef,
    sender: ActorRef,
  ) -> impl PortFuture<Output = Result<u64, ActorError>> + 'static {
    let (reader, recovered) = (self.clone(), Arc::new(Recovered::new()));
    let (journal, seen) = (Arc::clone(&self.journal), Arc::clone(&recovered));
    let callback = Box::new(move |record: JournalRecord| {
      seen.count_event();
      if record.deleted {
        return Ok(());
      }
      let events = reader.adapt(record).map_err(|cause| {
        let stop = JournalError::Serialization(cause.to_string().into());
        seen.fail(cause);
        stop
      })?;
      for event in events {
        receiver.tell(ReplayResponse::ReplayedMessage(Arc::new(event)), sender.clone());
      }
      Ok(())
    });
    async move {
      let EventRange { persistence_id, from, to, max } = range;
      let ended = journal.replay_messages_erased(&persistence_id, from, to, max, callback).await;
      // The failure of an adapter is the cause, and not that the plugin has stopped for it.
      ended.map_err(|cause| recovered.take_failure().unwrap_or_else(|| cause.into()))?;
      Ok(recovered.events())
    }
  }

  /// Makes the events that the actor gets for `record`, turning panics into
  /// failures (`WriteJournalBase.scala:35-38`, `AsyncWriteJournal.scala:358-363`).
  fn adapt(&self, mut record: JournalRecord) -> Result<impl Iterator<Item = PersistentRepr>, ActorError> {
    catch_panic(|| {
      let payload =
        self.serialization.deserialize(&record.payload, SerializerId::new(record.serializer_id), &record.manifest)?;
      let mut payloads = self.adapters.for_event(&payload).read_owned(payload, &record.adapter_manifest)?.peekable();
      // Finish adaptation before sending any event. Build envelopes lazily so a single
      // pass-through needs no temporary vector, and fan-out copies metadata only N-1 times.
      Ok(from_fn(move || {
        let payload = payloads.next()?;
        let last = payloads.peek().is_none();
        Some(PersistentRepr {
          persistence_id: replay_field(&mut record.persistence_id, last),
          sequence_nr: record.sequence_nr,
          writer_uuid: replay_field(&mut record.writer_uuid, last),
          timestamp_millis: record.timestamp_millis,
          manifest: replay_field(&mut record.adapter_manifest, last),
          tags: replay_field(&mut record.tags, last),
          deleted: record.deleted,
          payload,
          sender: None,
        })
      }))
    })
  }
}

/// Each envelope needs its own metadata. The last one takes the original allocation.
fn replay_field<T: Clone + Default>(field: &mut T, last: bool) -> T {
  if last {
    mem::take(field)
  } else {
    field.clone()
  }
}
