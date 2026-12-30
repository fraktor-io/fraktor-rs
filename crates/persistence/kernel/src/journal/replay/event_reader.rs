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

use alloc::{boxed::Box, string::String};
use core::{iter::from_fn, mem, sync::atomic::Ordering};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  sync::{Arc, SharedU64},
};
use fraktor_persistence_port::PortFuture;

use crate::{
  adapter::{EventAdapters, PersistentRepr},
  catch_panic::catch_panic,
  journal::{
    protocol::{ReplayMessages, ReplayResponse},
    EventJournal,
  },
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
  journal: Arc<dyn EventJournal>,
  adapters: Arc<EventAdapters>,
}

impl EventReader {
  pub(in crate::journal) const fn new(journal: Arc<dyn EventJournal>, adapters: Arc<EventAdapters>) -> Self {
    Self { journal, adapters }
  }

  pub(super) fn highest_sequence_nr(
    &self,
    request: &ReplayMessages,
  ) -> impl PortFuture<Output = Result<u64, ActorError>> + 'static {
    let (journal, persistence_id) = (Arc::clone(&self.journal), request.persistence_id.clone());
    let from = request.from_sequence_nr.saturating_sub(1);
    async move { journal.read_highest_sequence_nr(&persistence_id, from).await }
  }

  /// Sends the events of `range` to `receiver` as the plugin hands them over, and
  /// returns how many the plugin has handed over, deleted ones included.
  pub(super) fn replay(
    &self,
    range: EventRange,
    receiver: ActorRef,
    sender: ActorRef,
  ) -> impl PortFuture<Output = Result<u64, ActorError>> + 'static {
    let (reader, events) = (self.clone(), Arc::new(SharedU64::new(0)));
    let (journal, handed_over) = (Arc::clone(&self.journal), Arc::clone(&events));
    let callback = Box::new(move |stored: PersistentRepr| {
      handed_over.fetch_add(1, Ordering::Relaxed);
      if stored.deleted {
        return Ok(());
      }
      for event in reader.adapt(stored)? {
        receiver.tell(ReplayResponse::ReplayedMessage(Arc::new(event)), sender.clone());
      }
      Ok(())
    });
    async move {
      let EventRange { persistence_id, from, to, max } = range;
      journal.replay_messages(&persistence_id, from, to, max, callback).await?;
      Ok(events.load(Ordering::Acquire))
    }
  }

  /// Makes the events that the actor gets for `stored`, turning panics into
  /// failures (`WriteJournalBase.scala:35-38`, `AsyncWriteJournal.scala:358-363`).
  fn adapt(&self, mut stored: PersistentRepr) -> Result<impl Iterator<Item = PersistentRepr>, ActorError> {
    catch_panic(|| {
      let payload = stored.payload;
      let mut payloads = self.adapters.for_event(&payload).read_owned(payload, &stored.manifest)?.peekable();
      // Finish adaptation before sending any event. Build envelopes lazily so a single
      // pass-through needs no temporary vector. Only earlier events need a copy of the tags.
      Ok(from_fn(move || {
        let payload = payloads.next()?;
        let last = payloads.peek().is_none();
        Some(PersistentRepr {
          persistence_id: Arc::clone(&stored.persistence_id),
          sequence_nr: stored.sequence_nr,
          writer_uuid: Arc::clone(&stored.writer_uuid),
          timestamp_millis: stored.timestamp_millis,
          manifest: Arc::clone(&stored.manifest),
          tags: if last { mem::take(&mut stored.tags) } else { stored.tags.clone() },
          deleted: stored.deleted,
          payload,
          sender: None,
        })
      }))
    })
  }
}
