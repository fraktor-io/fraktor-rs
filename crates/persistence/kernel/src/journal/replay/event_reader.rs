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

use alloc::{boxed::Box, string::String, string::ToString, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  serialization::Serialization,
  sync::Arc,
};
use fraktor_actor_port::execution_host;
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord},
  registry::ErasedJournal,
  PortFuture,
};

use super::recovered::Recovered;
use crate::{
  adapter::{EventAdapters, PersistentRepr},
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
      let events = reader.adapt(&record).map_err(|cause| {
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
  /// failures (`WriteJournalBase.scala:36-40`, `AsyncWriteJournal.scala:328-340`).
  fn adapt(&self, record: &JournalRecord) -> Result<Vec<PersistentRepr>, ActorError> {
    catch_adapt(|| {
      let repr = PersistentRepr::from_journal_record(record, &self.serialization)?;
      let payloads = self.adapters.for_event(&repr.payload).from_journal(&repr.payload, &repr.manifest)?;
      Ok(payloads.into_iter().map(|payload| PersistentRepr { payload, ..repr.clone() }).collect())
    })
  }
}

fn catch_adapt<R>(body: impl FnOnce() -> Result<R, ActorError>) -> Result<R, ActorError> {
  let mut body = Some(body);
  let mut outcome = None;
  match execution_host().catch(&mut || {
    if let Some(body) = body.take() {
      outcome = Some(body());
    }
  }) {
    | Ok(()) => outcome.expect("the execution host runs the body before returning Ok"),
    | Err(payload) => Err(ActorError::from_panic_payload(payload)),
  }
}
