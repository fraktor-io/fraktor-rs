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

//! Looks for the events of overlapping writers in one replay.

#[cfg(test)]
#[path = "replay_filter_test.rs"]
mod tests;

use alloc::{collections::VecDeque, format, string::String};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{LogLevel, LogPublisher},
    supervision::ActorError,
    Actor, ActorContext, DiagnosticActorLogging, Props,
  },
  drop_one_by_one::DropOneByOne,
  message::Message,
  sync::Arc,
};

use fraktor_persistence_domain::journal::ReplayFilterBounds;

use super::{
  protocol::{ReplayControl, ReplayResponse},
  replay::ReplayEnd,
  ReplayFilterError, ReplayFilterSettings,
};
use crate::{
  adapter::PersistentRepr,
  replay::{Admission, ReplayFilterMode, WriterHistory},
};

/// The child of a journal that stands between it and the receiver of one replay
/// (`ReplayFilter.scala`).
///
/// It holds the last events back, because an event can turn out to be invalid
/// when a later one arrives.
pub(super) struct ReplayFilter {
  persistent_actor: ActorRef,
  settings: ReplayFilterSettings,
  log: LogPublisher,
  buffer: DropOneByOne<VecDeque<Arc<PersistentRepr>>>,
  history: WriterHistory,
  failed: bool,
  /// Only a replay in batches has one.
  end: Option<ReplayEnd>,
}

impl ReplayFilter {
  /// Returns the recipe of a filter in front of `persistent_actor`.
  pub(super) fn props(
    persistent_actor: ActorRef,
    settings: ReplayFilterSettings,
    end: Option<ReplayEnd>,
  ) -> Result<Props, ActorError> {
    ReplayFilterBounds::new(
      u64::try_from(settings.window_size()).unwrap_or(u64::MAX),
      u64::try_from(settings.max_old_writers()).unwrap_or(u64::MAX),
    )?;
    if settings.mode() == ReplayFilterMode::Off {
      return Err(ReplayFilterError::ModeDisabled.into());
    }
    Ok(Props::diagnostic(move |log| Self {
      persistent_actor: persistent_actor.clone(),
      settings,
      log,
      buffer: DropOneByOne::default(),
      history: WriterHistory::new(settings.max_old_writers()),
      failed: false,
      end: end.clone(),
    }))
  }

  fn take(&mut self, event: &Arc<PersistentRepr>) {
    if self.settings.debug() {
      self.write_log(LogLevel::Debug, &format!("Replay: {}", text_of(event)));
    }
    if self.buffer.len() == self.settings.window_size() {
      if let Some(oldest) = self.buffer.pop_front() {
        self.send_event(oldest);
      }
    }
    if let Err(issue) = self.check(event) {
      self.fail(issue);
    }
  }

  /// Buffers `event` unless it has to be discarded. Fails with the issue that
  /// ends the replay.
  fn check(&mut self, event: &Arc<PersistentRepr>) -> Result<(), String> {
    let kept = match self.history.admit(&event.writer_uuid, event.sequence_nr) {
      | Admission::SameWriter => true,
      | Admission::NewWriter => {
        self.check_buffer(event)?;
        true
      },
      | Admission::WentBack => self.keeps(format!(
        "{} as the sequenceNr should be equal to or greater than already-processed event [{}] from the same writer, for \
         the same persistenceId [{}]. Perhaps, events were journaled out of sequence, or duplicate persistenceId for \
         different entities?",
        invalid(event),
        self.last_valid(),
        event.persistence_id
      ))?,
      | Admission::OldWriter => self.keeps(format!(
        "{}. There was already a newer writer whose last replayed event was [{}] for the same persistenceId \
         [{}].Perhaps, the old writer kept journaling messages after the new writer created, or duplicate persistenceId \
         for different entities?",
        invalid(event),
        self.last_valid(),
        event.persistence_id
      ))?,
    };
    if kept {
      self.buffer.push_back(Arc::clone(event));
    }
    Ok(())
  }

  /// Looks for the events of older writers that `event` of a new writer overtakes.
  fn check_buffer(&mut self, event: &PersistentRepr) -> Result<(), String> {
    let mut index = 0;
    while let Some(older) = self.buffer.get(index) {
      let overtaken = older.sequence_nr >= event.sequence_nr;
      let issue = || {
        format!(
          "{} from a new writer. An older writer already sent an event [sequenceNr={}, writerUUID={}] whose sequence \
           number was equal or greater for the same persistenceId [{}]. Perhaps, the new writer journaled the event \
           out of sequence, or duplicate persistenceId for different entities?",
          invalid(event),
          older.sequence_nr,
          older.writer_uuid,
          event.persistence_id
        )
      };
      if overtaken && !self.keeps(issue())? {
        drop(DropOneByOne(self.buffer.remove(index)));
      } else {
        index += 1;
      }
    }
    Ok(())
  }

  fn last_valid(&self) -> String {
    format!("sequenceNr={}, writerUUID={}", self.history.sequence_nr(), self.history.writer())
  }

  /// Logs `issue` and returns whether the invalid event stays in the replay. Fails
  /// with the issue when it ends the replay.
  fn keeps(&self, issue: String) -> Result<bool, String> {
    let level = if self.settings.mode() == ReplayFilterMode::Fail { LogLevel::Error } else { LogLevel::Warning };
    self.write_log(level, &issue);
    match self.settings.mode() {
      | ReplayFilterMode::RepairByDiscardOld => Ok(false),
      | ReplayFilterMode::Warn | ReplayFilterMode::Off => Ok(true),
      | ReplayFilterMode::Fail => Err(issue),
    }
  }

  fn fail(&mut self, issue: String) {
    self.buffer.clear();
    self.failed = true;
    let cause = ReplayFilterError::InvalidEvent { issue }.into();
    let failure = Message::new(ReplayResponse::ReplayMessagesFailure { cause });
    if let Some(end) = &self.end {
      end.is(&failure);
    }
    self.send(failure);
  }

  /// Ends the replay that has failed here as soon as the journal says something
  /// other than an event.
  fn after_failure(context: &mut ActorContext<'_>, response: &ReplayResponse) {
    if let ReplayResponse::ReplayBatchReady { replay_id } = response {
      context.sender().tell(ReplayControl::BatchCancel { replay_id: *replay_id }, context.self_ref());
    }
    if !matches!(response, ReplayResponse::ReplayedMessage(_)) {
      context.stop(&context.self_ref());
    }
  }

  fn finish(&mut self, context: &mut ActorContext<'_>, end: Message, text: &str) {
    if self.settings.debug() {
      self.write_log(LogLevel::Debug, &format!("Replay completed: {text}"));
    }
    while let Some(event) = self.buffer.pop_front() {
      self.send_event(event);
    }
    // The journal knows the end by this very message, so it goes on as it came.
    self.send(end);
    context.stop(&context.self_ref());
  }

  fn send_event(&self, event: Arc<PersistentRepr>) {
    self.send(Message::new(ReplayResponse::ReplayedMessage(event)));
  }

  fn send(&self, response: Message) {
    self.persistent_actor.tell(response, self.persistent_actor.no_sender());
  }

  fn write_log(&self, level: LogLevel, text: &str) {
    self.log.log::<&str>(level, text, &[]);
  }
}

impl Actor for ReplayFilter {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(response) = message.downcast_ref::<ReplayResponse>() else {
      context.unhandled(message);
      return Ok(());
    };
    if self.failed {
      Self::after_failure(context, response);
      return Ok(());
    }
    match response {
      | ReplayResponse::ReplayedMessage(event) => self.take(event),
      | ReplayResponse::ReplayBatchReady { replay_id } => {
        if self.settings.debug() {
          self.write_log(LogLevel::Debug, &format!("Replay batch completed: ReplayBatchReady({replay_id})"));
        }
        self.send(message.clone());
      },
      | ReplayResponse::RecoverySuccess { highest_sequence_nr } => {
        self.finish(context, message.clone(), &format!("RecoverySuccess({highest_sequence_nr})"));
      },
      | ReplayResponse::ReplayMessagesFailure { cause } => {
        self.finish(context, message.clone(), &format!("ReplayMessagesFailure({cause})"));
      },
    }
    Ok(())
  }
}

impl DiagnosticActorLogging for ReplayFilter {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }
}

fn invalid(event: &PersistentRepr) -> String {
  format!("Invalid replayed event [sequenceNr={}, writerUUID={}]", event.sequence_nr, event.writer_uuid)
}

fn text_of(event: &PersistentRepr) -> String {
  let PersistentRepr { persistence_id, sequence_nr, writer_uuid, timestamp_millis, .. } = event;
  format!("PersistentRepr({persistence_id},{sequence_nr},{writer_uuid},{timestamp_millis})")
}
