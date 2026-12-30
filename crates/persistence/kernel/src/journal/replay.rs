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

//! The replays of a journal.

mod admissions;
mod event_reader;
mod open_replays;
mod progress;
mod recovered;
mod replay_end;
mod session;

use alloc::{collections::BTreeMap, vec::Vec};
use core::sync::atomic::Ordering;

use crate::extension::termination_drain::CallDrainTracker;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, ActorContext, Terminated},
  event::EventStream,
  message::Message,
  pattern::circuit_breaker::CircuitBreaker,
  sync::{Arc, SharedU64},
};
use fraktor_persistence_domain::journal::ReplaySession;

use super::{
  call::{complete_on, next_turn, protected, start},
  protocol::{ReplayControl, ReplayMessages, ReplayResponse},
  replay_filter::ReplayFilter,
  replay_forwarder::ReplayForwarder,
  JournalSettings,
};
use crate::replay::ReplayFilterMode;

use admissions::Admissions;
use event_reader::EventRange;
pub(super) use event_reader::EventReader;
use open_replays::Admission;
use progress::Progress;
pub(super) use replay_end::ReplayEnd;
use session::Session;

/// The number of the last replay in batches of all journals. An actor that
/// restarts goes on counting, so it ignores what its predecessor has started.
static LAST_REPLAY_ID: SharedU64 = SharedU64::new(0);

/// What a journal knows about its replays (`AsyncWriteJournal.scala:100-224,327-422`).
pub(super) struct Replays {
  drain: CallDrainTracker,
  reader: EventReader,
  breaker: CircuitBreaker,
  settings: JournalSettings,
  published_commands: Option<EventStream>,
  /// The actors whose next replay goes in batches, with their incarnations.
  batching_requesters: Vec<(ActorRef, i32)>,
  sessions: BTreeMap<u64, Session>,
  admissions: Admissions,
}

impl Replays {
  pub(super) fn new(
    context: &mut ActorContext<'_>,
    drain: CallDrainTracker,
    reader: EventReader,
    breaker: CircuitBreaker,
    settings: JournalSettings,
    published_commands: Option<EventStream>,
  ) -> Self {
    Self {
      drain,
      reader,
      breaker,
      settings,
      published_commands,
      batching_requesters: Vec::new(),
      sessions: BTreeMap::new(),
      admissions: Admissions::new(context),
    }
  }

  /// Gives every admission back when this incarnation ends. The replays end with it, as
  /// they do in Pekko, where they are fields of the actor.
  pub(super) fn stop(&mut self) {
    self.sessions.clear();
    self.admissions.release_all();
  }

  pub(super) fn stop_listening(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.admissions.stop_listening(context)
  }

  /// Handles `message` if it is about a replay, and returns whether it is.
  pub(super) fn receive(&mut self, context: &mut ActorContext<'_>, message: &Message) -> Result<bool, ActorError> {
    if let Some(request) = message.downcast_ref::<ReplayMessages>() {
      self.replay(context, request)?;
    } else if let Some(control) = message.downcast_ref::<ReplayControl>() {
      self.control(context, *control)?;
    } else if let Some(progress) = message.downcast_ref::<Progress>() {
      self.advance(context, progress);
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.gone(context, terminated.target());
    } else {
      return Ok(false);
    }
    Ok(true)
  }

  /// Handles the end of a requester or of a relay.
  fn gone(&mut self, context: &mut ActorContext<'_>, actor: &ActorRef) {
    self.take_requester(actor);
    self.cancel_all_of(context, actor);
    self.admissions.release_relay(actor);
  }

  fn control(&mut self, context: &mut ActorContext<'_>, control: ReplayControl) -> Result<(), ActorError> {
    let sender = context.sender();
    match control {
      | ReplayControl::WithBatching { actor_instance_id } => {
        self.cancel_all_of(context, &sender);
        self.take_requester(&sender);
        context.watch(&sender)?;
        self.batching_requesters.push((sender, actor_instance_id));
      },
      | ReplayControl::Cancel => {
        self.take_requester(&sender);
        self.cancel_all_of(context, &sender);
        self.unwatch_if_unused(context, &sender);
      },
      | ReplayControl::BatchAck { replay_id } => self.acknowledge(context, replay_id, &sender),
      | ReplayControl::BatchCancel { replay_id } => {
        if self.sessions.get(&replay_id).is_some_and(|session| session.reply_to == sender) {
          self.cancel(context, replay_id);
        }
      },
    }
    Ok(())
  }

  fn replay(&mut self, context: &mut ActorContext<'_>, request: &ReplayMessages) -> Result<(), ActorError> {
    let requester = context.sender();
    let for_itself = requester == request.persistent_actor;
    if for_itself {
      self.cancel_all_of(context, &requester);
    }
    match self.take_requester(&requester) {
      | Some(actor_instance_id) if for_itself => return self.start_in_batches(context, request, actor_instance_id),
      | Some(_) => self.unwatch_if_unused(context, &requester),
      | None => {},
    }
    self.start_at_once(context, request)
  }

  /// Replays without batches. The responses do not go through the mailbox of the
  /// journal.
  fn start_at_once(&self, context: &mut ActorContext<'_>, request: &ReplayMessages) -> Result<(), ActorError> {
    let Some(guard) = self.drain.accept() else { return Ok(()) };
    let reply_to = self.filtered(context, request.persistent_actor.clone(), None)?;
    let (dispatcher, journal) = (context.dispatcher(), context.self_ref());
    let highest =
      protected(Arc::clone(&guard), &self.breaker, Arc::clone(&dispatcher), self.reader.highest_sequence_nr(request));
    let (reader, range) = (self.reader.clone(), EventRange::of(request));
    // The reader holds the plugin. It goes before the admission does, because the journal may stop then.
    let admitted = (reader, guard);
    let (receiver, on) = (reply_to.clone(), Arc::clone(&dispatcher));
    let call = async move {
      let highest = highest.await?;
      // Pekko goes on in a task of the dispatcher, also when the number is there at once.
      next_turn().await;
      let to = range.to.min(highest);
      let (reader, guard) = admitted;
      let no_sender = receiver.no_sender();
      let events = (to > 0 && range.from <= to).then(|| reader.replay(EventRange { to, ..range }, receiver, no_sender));
      drop(reader);
      // The circuit breaker cannot protect a replay, which takes as long as it has events.
      // The plugin's future is not `Send` on every target, so it is started before this one waits.
      let started = events.map(|events| start(guard, events, on));
      if let Some(started) = started {
        started.await?;
      }
      Ok(highest)
    };
    let (request, stream) = (request.clone(), self.published_commands.clone());
    complete_on(dispatcher, call, move |ended| {
      let response = match ended {
        | Ok(highest_sequence_nr) => ReplayResponse::RecoverySuccess { highest_sequence_nr },
        | Err(cause) => ReplayResponse::ReplayMessagesFailure { cause },
      };
      reply_to.tell(response, journal);
      if let Some(stream) = stream {
        stream.publish(request);
      }
    });
    Ok(())
  }

  fn start_in_batches(
    &mut self,
    context: &mut ActorContext<'_>,
    request: &ReplayMessages,
    actor_instance_id: i32,
  ) -> Result<(), ActorError> {
    let Some(guard) = self.drain.accept() else { return Ok(()) };
    let replay_id = LAST_REPLAY_ID.fetch_add(1, Ordering::Relaxed) + 1;
    let persistent_actor = request.persistent_actor.clone();
    let relay = context.actor_of_anonymous(ReplayForwarder::props(persistent_actor.clone(), actor_instance_id));
    let reply_to = self.filtered(context, relay.clone(), Some(self.admissions.end_of(replay_id)))?;
    let admission = Admission::new(Arc::clone(&guard), persistent_actor.clone(), reply_to.clone(), relay.clone());
    self.admissions.insert(replay_id, admission);
    self.sessions.insert(replay_id, Session::new(request.clone(), reply_to, relay));
    context.watch(&persistent_actor)?;
    let dispatcher = context.dispatcher();
    let highest = protected(guard, &self.breaker, Arc::clone(&dispatcher), self.reader.highest_sequence_nr(request));
    let journal = context.self_ref();
    complete_on(dispatcher, highest, move |highest| {
      Progress::of(replay_id, highest.map(|sequence_nr| Progress::Highest { replay_id, sequence_nr }))
        .report_to(&journal);
    });
    Ok(())
  }

  /// Goes on with a replay in batches. A replay that has ended has no session.
  fn advance(&mut self, context: &mut ActorContext<'_>, progress: &Progress) {
    match progress {
      | Progress::Highest { replay_id, sequence_nr } => self.begin(context, *replay_id, *sequence_nr),
      | Progress::BatchCompleted { replay_id, to_sequence_nr, replayed } => {
        self.complete_batch(context, *replay_id, *to_sequence_nr, *replayed);
      },
      | Progress::Failed { replay_id, cause } => {
        self.finish(context, *replay_id, ReplayResponse::ReplayMessagesFailure { cause: cause.clone() });
      },
    }
  }

  fn begin(&mut self, context: &mut ActorContext<'_>, replay_id: u64, highest: u64) {
    let Some(session) = self.sessions.get_mut(&replay_id) else {
      return;
    };
    let ReplayMessages { from_sequence_nr, to_sequence_nr, max, .. } = session.request;
    session.highest_sequence_nr = highest;
    session.events = ReplaySession::new(from_sequence_nr, to_sequence_nr, max, highest);
    if session.events.is_some() {
      self.start_batch(context, replay_id);
    } else {
      self.finish(context, replay_id, ReplayResponse::RecoverySuccess { highest_sequence_nr: highest });
    }
  }

  fn start_batch(&self, context: &ActorContext<'_>, replay_id: u64) {
    let Some((session, events)) = self.sessions.get(&replay_id).and_then(|session| Some((session, session.events?)))
    else {
      return;
    };
    // The replay was accepted once. Admission may have closed since. A replay that lost
    // a message has given its own back, and nobody would wait for another batch.
    let Some(guard) = self.admissions.share(replay_id) else { return };
    let batch_size = self.settings.replay_batch_size();
    let to_sequence_nr = events.batch_end(batch_size);
    let persistence_id = session.request.persistence_id.clone();
    let max = batch_size.min(events.remaining());
    let range = EventRange { persistence_id, from: events.next(), to: to_sequence_nr, max };
    let (dispatcher, journal) = (context.dispatcher(), context.self_ref());
    let batch = self.reader.replay(range, session.reply_to.clone(), journal.clone());
    let batch = start(guard, batch, Arc::clone(&dispatcher));
    complete_on(dispatcher, batch, move |replayed| {
      let completed = replayed.map(|replayed| Progress::BatchCompleted { replay_id, to_sequence_nr, replayed });
      Progress::of(replay_id, completed).report_to(&journal);
    });
  }

  fn complete_batch(&mut self, context: &mut ActorContext<'_>, replay_id: u64, to_sequence_nr: u64, replayed: u64) {
    let Some(session) = self.sessions.get_mut(&replay_id) else {
      return;
    };
    session.events = session.events.and_then(|events| events.complete_batch(to_sequence_nr, replayed));
    if session.events.is_some() {
      session.reply_to.tell(ReplayResponse::ReplayBatchReady { replay_id }, context.self_ref());
    } else {
      let highest_sequence_nr = session.highest_sequence_nr;
      self.finish(context, replay_id, ReplayResponse::RecoverySuccess { highest_sequence_nr });
    }
  }

  fn acknowledge(&mut self, context: &ActorContext<'_>, replay_id: u64, sender: &ActorRef) {
    let Some(session) = self.sessions.get_mut(&replay_id) else {
      return;
    };
    let acknowledged = session.events.and_then(ReplaySession::acknowledge);
    if acknowledged.is_some() && *sender == session.request.persistent_actor {
      session.events = acknowledged;
      self.start_batch(context, replay_id);
    }
  }

  /// Tells the end of a replay. Its admission lasts until the relay has handed that on
  /// and has stopped, because the end of the system stops the relay as well.
  fn finish(&mut self, context: &mut ActorContext<'_>, replay_id: u64, response: ReplayResponse) {
    if let Some(session) = self.remove(context, replay_id) {
      let response = Message::new(response);
      self.admissions.end_of(replay_id).is(&response);
      session.reply_to.tell(response, context.self_ref());
      if context.watch(&session.relay).is_err() {
        self.admissions.release(replay_id);
      }
      self.publish(session.request);
    }
  }

  fn cancel(&mut self, context: &mut ActorContext<'_>, replay_id: u64) {
    if let Some(session) = self.remove(context, replay_id) {
      if session.reply_to != session.relay {
        context.stop(&session.reply_to);
      }
      context.stop(&session.relay);
      self.admissions.release(replay_id);
      self.publish(session.request);
    }
  }

  fn cancel_all_of(&mut self, context: &mut ActorContext<'_>, persistent_actor: &ActorRef) {
    let sessions = self.sessions.iter().filter(|(_, session)| session.request.persistent_actor == *persistent_actor);
    let replay_ids: Vec<u64> = sessions.map(|(replay_id, _)| *replay_id).collect();
    for replay_id in replay_ids {
      self.cancel(context, replay_id);
    }
  }

  fn remove(&mut self, context: &mut ActorContext<'_>, replay_id: u64) -> Option<Session> {
    let session = self.sessions.remove(&replay_id)?;
    self.unwatch_if_unused(context, &session.request.persistent_actor);
    Some(session)
  }

  fn take_requester(&mut self, requester: &ActorRef) -> Option<i32> {
    let index = self.batching_requesters.iter().position(|(known, _)| known == requester)?;
    Some(self.batching_requesters.swap_remove(index).1)
  }

  fn unwatch_if_unused(&self, context: &mut ActorContext<'_>, actor: &ActorRef) {
    let requests = self.batching_requesters.iter().any(|(requester, _)| requester == actor);
    if !requests && !self.sessions.values().any(|session| session.request.persistent_actor == *actor) {
      context.unwatch(actor);
    }
  }

  /// Returns who gets the responses for `receiver`: a new filter, unless that is off.
  /// A replay in batches has an `end`, which the filter can send as well.
  fn filtered(
    &self,
    context: &mut ActorContext<'_>,
    receiver: ActorRef,
    end: Option<ReplayEnd>,
  ) -> Result<ActorRef, ActorError> {
    let settings = self.settings.replay_filter();
    if settings.mode() == ReplayFilterMode::Off {
      return Ok(receiver);
    }
    Ok(context.actor_of_anonymous(ReplayFilter::props(receiver, settings, end)?))
  }

  fn publish(&self, request: ReplayMessages) {
    if let Some(stream) = &self.published_commands {
      stream.publish(request);
    }
  }
}
