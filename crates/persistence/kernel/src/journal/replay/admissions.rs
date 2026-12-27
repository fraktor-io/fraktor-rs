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

//! The admissions of the replays in batches of one journal.

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    supervision::ActorError,
    ActorContext, FunctionRef, Terminated,
  },
  event::EventClass,
  message::Message,
  sync::Arc,
};

use super::{
  open_replays::{Admission, OpenReplays},
  progress::Progress,
  replay_end::ReplayEnd,
};
use crate::{
  extension::termination_drain::AcceptedCallGuard,
  journal::protocol::{ReplayBatchResponse, ReplayControl, ReplayMessages, ReplayResponse},
};

/// Holds the one admission of each replay, from the request until its relay has handed the last
/// response on. It never leaves the journal in a message, so nobody who keeps a dead letter can
/// keep it.
///
/// A mailbox that is full or closed can refuse any message that takes a replay to its next step.
/// `tell` does not say so, but the message becomes a dead letter. As in Pekko nobody sends it
/// again, and the replay goes no further, so the listener gives its admission back. A refused
/// event is no such message, because the replay goes on without it.
pub(super) struct Admissions {
  open: Arc<OpenReplays>,
  listener: Option<FunctionRef>,
}

impl Admissions {
  pub(super) fn new(context: &mut ActorContext<'_>) -> Self {
    let open = Arc::new(OpenReplays::new());
    let listener = context.event_stream().map(|stream| {
      let (watched, journal) = (Arc::downgrade(&open), context.self_ref());
      let listener = context.add_function_ref(move |_, message| {
        let Some(open) = watched.upgrade() else { return };
        if let Some(letter) = message.downcast_ref::<DeadLetter>() {
          Self::refused(&open, letter.message());
          if letter.recipient() == &journal {
            Self::refused_by_journal(&open, letter.message(), letter.sender());
          }
        } else if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
          Self::refused(&open, letter.message());
        }
      });
      stream.subscribe(Some(listener.as_actor_ref()), EventClass::of::<DeadLetter>());
      stream.subscribe(Some(listener.as_actor_ref()), EventClass::of::<SuppressedDeadLetter>());
      listener
    });
    Self { open, listener }
  }

  /// Handles a message that tells by itself which replay it is about. A suppressed dead letter
  /// does not name its recipient.
  fn refused(open: &OpenReplays, message: &Message) {
    if let Some(progress) = message.downcast_ref::<Progress>() {
      open.release(progress.replay_id());
    } else if let Some(response) = message.downcast_ref::<ReplayResponse>() {
      Self::refused_response(open, response);
    } else if let Some(batch) = message.downcast_ref::<ReplayBatchResponse>() {
      Self::refused_response(open, &batch.response);
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let gone = terminated.target();
      open.release_if(|_, replay| replay.relay == *gone || replay.persistent_actor == *gone);
    }
  }

  fn refused_response(open: &OpenReplays, response: &ReplayResponse) {
    match response {
      | ReplayResponse::ReplayedMessage(_) => {},
      // Nobody will acknowledge the batch.
      | ReplayResponse::ReplayBatchReady { replay_id } => open.release(*replay_id),
      // The relay will not stop by itself. It ends with the journal.
      | ReplayResponse::RecoverySuccess { .. } | ReplayResponse::ReplayMessagesFailure { .. } => {
        open.release_if(|_, replay| replay.ends_with(response));
      },
    }
  }

  /// Handles what `sender` wanted from the journal, which would have gone on with a replay or
  /// ended it.
  fn refused_by_journal(open: &OpenReplays, message: &Message, sender: &ActorRef) {
    match message.downcast_ref::<ReplayControl>() {
      | Some(ReplayControl::BatchAck { replay_id }) => {
        open.release_if(|id, replay| id == *replay_id && replay.persistent_actor == *sender);
      },
      | Some(ReplayControl::BatchCancel { replay_id }) => {
        open.release_if(|id, replay| id == *replay_id && replay.reply_to == *sender);
      },
      | Some(ReplayControl::Cancel | ReplayControl::WithBatching { .. }) => {
        open.release_if(|_, replay| replay.persistent_actor == *sender);
      },
      | None => {
        if message.downcast_ref::<ReplayMessages>().is_some_and(|request| request.persistent_actor == *sender) {
          open.release_if(|_, replay| replay.persistent_actor == *sender);
        }
      },
    }
  }

  pub(super) fn insert(&self, replay_id: u64, admission: Admission) {
    self.open.insert(replay_id, admission);
  }

  /// Returns the admission for one more call. A replay that lost a message has none.
  pub(super) fn share(&self, replay_id: u64) -> Option<Arc<AcceptedCallGuard>> {
    self.open.share(replay_id)
  }

  pub(super) fn end_of(&self, replay_id: u64) -> ReplayEnd {
    ReplayEnd::new(replay_id, &self.open)
  }

  pub(super) fn release(&self, replay_id: u64) {
    self.open.release(replay_id);
  }

  /// Gives the admission back whose replay `relay` has handed on to the end.
  pub(super) fn release_relay(&self, relay: &ActorRef) {
    self.open.release_if(|_, replay| replay.relay == *relay);
  }

  /// Gives back every admission for good.
  pub(super) fn release_all(&self) {
    self.open.stop();
  }

  pub(super) fn stop_listening(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(listener) = self.listener.take() {
      if let Some(stream) = context.event_stream() {
        stream.unsubscribe_all(Some(listener.as_actor_ref()));
      }
      context.remove_function_ref(&listener)?;
    }
    Ok(())
  }
}
