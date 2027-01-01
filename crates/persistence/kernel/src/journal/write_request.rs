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

//! One request to write, from the event adapters to the responses.

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  message::Message,
  sync::Arc,
};

use super::{
  protocol::{AtomicWrite, PersistentEnvelope, WriteMessages, WriteResponse},
  resequencer::Desequenced,
  AsyncWriteJournalError,
};
use crate::{
  adapter::{EventAdapters, PersistentRepr},
  catch_panic::catch_panic,
};

/// Returns the atomic writes of `messages` as the plugin gets them: the event adapters
/// have written the events, and the senders are gone. Panics turn into rejections (`WriteJournalBase.scala:27-32,43-59`, `AsyncWriteJournal.scala:247-263`).
pub(super) fn prepare(
  messages: &[PersistentEnvelope],
  adapters: &EventAdapters,
) -> Result<Vec<AtomicWrite>, ActorError> {
  catch_panic(|| atomic_writes(messages).map(|write| write.try_map(|repr| adapt(repr, adapters))).collect())
}

pub(super) fn atomic_writes(messages: &[PersistentEnvelope]) -> impl Iterator<Item = &AtomicWrite> {
  messages.iter().filter_map(|message| match message {
    | PersistentEnvelope::Atomic(write) => Some(write),
    | PersistentEnvelope::NonPersistent(_) => None,
  })
}

fn adapt(repr: &Arc<PersistentRepr>, adapters: &EventAdapters) -> Result<Arc<PersistentRepr>, ActorError> {
  let adapter = adapters.for_event(&repr.payload);
  // The manifest stays when nothing adapts the event.
  if !adapter.writes() {
    return Ok(match repr.sender {
      | None => Arc::clone(repr),
      | Some(_) => Arc::new(PersistentRepr { sender: None, ..PersistentRepr::clone(repr) }),
    });
  }
  let payload = adapter.to_journal(&repr.payload)?;
  let manifest = adapter.manifest(&repr.payload)?;
  let manifest = if manifest.is_empty() { Arc::default() } else { Arc::from(manifest) };
  Ok(Arc::new(PersistentRepr { payload, manifest, sender: None, ..PersistentRepr::clone(repr) }))
}

/// Returns one result for each of `write_count` atomic writes. A plugin that stored all
/// of them returns none (`AsyncWriteJournal.scala:262-277`).
pub(super) fn results_of(
  write_count: usize,
  mut results: Vec<Result<(), ActorError>>,
) -> Result<Vec<Result<(), ActorError>>, ActorError> {
  if results.is_empty() {
    results.resize_with(write_count, || Ok(()));
  }
  if results.len() == write_count {
    return Ok(results);
  }
  Err(AsyncWriteJournalError::InvalidNumberOfResults { expected: write_count, actual: results.len() }.into())
}

/// Sends the responses to one request.
pub(super) struct Responses {
  pub(super) journal: ActorRef,
  /// The actor that orders the responses to all requests, unless that is off.
  pub(super) resequencer: Option<ActorRef>,
  /// The place of the first response among all responses of the journal.
  pub(super) first_number: u64,
}

impl Responses {
  /// Answers `request` after its write has ended (`AsyncWriteJournal.scala:272-326`).
  /// `results` has one entry for each atomic write.
  pub(super) fn send(mut self, request: &WriteMessages, results: Result<Vec<Result<(), ActorError>>, ActorError>) {
    let actor_instance_id = request.actor_instance_id;
    let first = match &results {
      | Ok(_) => WriteResponse::WriteMessagesSuccessful,
      | Err(cause) => WriteResponse::WriteMessagesFailed {
        cause: cause.clone(),
        write_count: atomic_writes(&request.messages).count(),
      },
    };
    let journal = self.journal.clone();
    self.respond(request, first, journal);
    let mut results = results.map(Vec::into_iter);
    for message in request.messages.iter() {
      match message {
        | PersistentEnvelope::Atomic(write) => {
          let result = match &mut results {
            | Ok(results) => Ok(results.next().expect("a result for each atomic write")),
            | Err(cause) => Err(cause.clone()),
          };
          for repr in write.payload() {
            let message = Arc::clone(repr);
            let response = match &result {
              | Ok(Ok(())) => WriteResponse::WriteMessageSuccess { persistent: message, actor_instance_id },
              | Ok(Err(cause)) => {
                WriteResponse::WriteMessageRejected { message, cause: cause.clone(), actor_instance_id }
              },
              | Err(cause) => WriteResponse::WriteMessageFailure { message, cause: cause.clone(), actor_instance_id },
            };
            self.respond(request, response, sender_of(repr.sender.as_ref(), request));
          }
        },
        | PersistentEnvelope::NonPersistent(repr) => {
          let response = WriteResponse::LoopMessageSuccess { message: repr.payload.clone(), actor_instance_id };
          self.respond(request, response, sender_of(repr.sender.as_ref(), request));
        },
      }
    }
  }

  fn respond(&mut self, request: &WriteMessages, response: WriteResponse, sender: ActorRef) {
    let number = self.first_number;
    self.first_number += 1;
    let response =
      Desequenced { message: Message::new(response), number, target: request.persistent_actor.clone(), sender };
    match &self.resequencer {
      | Some(resequencer) => resequencer.tell(response, self.journal.clone()),
      | None => response.send(),
    }
  }
}

fn sender_of(sender: Option<&ActorRef>, request: &WriteMessages) -> ActorRef {
  sender.cloned().unwrap_or_else(|| request.persistent_actor.no_sender())
}
