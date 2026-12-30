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

//! A classic persistent actor gets a typed error for each operation that it uses at the wrong time
//! (`Eventsourced.scala:405,496,540-543,585`) and for a recovery that takes too long
//! (`Eventsourced.scala:725,813-816`).

use std::mem;

use fraktor_persistence_kernel::classic::{EventsourcedError, RecoveryTimedOutError};

use super::*;

const TIMEOUT: Duration = Duration::from_millis(100);

type Failures = Arc<Mutex<Vec<ActorError>>>;

/// Persists one event for each command, stashes in the callback, and persists and defers in its replay.
struct MisusingActor(Failures);

impl MisusingActor {
  fn note(&self, result: Result<(), ActorError>) {
    self.0.lock().expect("failures").push(result.expect_err("the operation is refused"));
  }
}

impl PersistentActorBehavior for MisusingActor {
  fn persistence_id(&self) -> &str {
    "misusing"
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    if matches!(event, RecoveryEvent::Event(_)) {
      let persisted = ctx.persist(Message::new("again".to_string()), |_, _, _| Ok(()));
      self.note(persisted);
      let deferred = ctx.defer(self, Message::new("later".to_string()), |_, _, _| Ok(()));
      self.note(deferred);
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(failure) = message.downcast_ref::<DeleteMessagesFailure>() {
      self.note(Err(failure.cause.clone()));
      return Ok(());
    }
    ctx.persist(message, |this, ctx, _| {
      let stashed = ctx.stash();
      this.note(stashed);
      ctx.delete_messages(9);
      Ok(())
    })
  }

  fn on_recovery_failure(&mut self, _: &mut RecoveryContext<'_, '_, Self>, cause: &ActorError, _: Option<&Message>) {
    self.note(Err(cause.clone()));
  }
}

fn misusing(failures: &Failures) -> Props {
  let failures = Arc::clone(failures);
  EventsourcedActor::props(move || MisusingActor(Arc::clone(&failures)))
}

/// Takes the failures, which all have the type `E`.
fn take<E: Clone + 'static>(failures: &Failures) -> Vec<E> {
  let taken = mem::take(&mut *failures.lock().expect("failures"));
  taken.iter().map(|error| error.downcast_ref::<E>().unwrap_or_else(|| panic!("{error}")).clone()).collect()
}

#[test]
fn operations_at_the_wrong_time_fail_with_a_typed_error() {
  let mut system = build_system(MemJournal::default());
  let failures = Failures::default();
  let actor = system.actor_of(misusing(&failures));
  actor.tell("event".to_string(), actor.no_sender());
  system.run_until_idle();
  assert_eq!(
    take::<EventsourcedError>(&failures),
    [
      EventsourcedError::StashInPersistCallback,
      EventsourcedError::DeleteBeyondLastSequenceNr { to_sequence_nr: 9, last_sequence_nr: 1 },
    ]
  );

  system.actor_of(misusing(&failures));
  system.run_until_idle();
  assert_eq!(
    take::<EventsourcedError>(&failures),
    [EventsourcedError::PersistDuringReplay, EventsourcedError::DeferDuringReplay]
  );
}

/// A plugin that answers nothing.
fn silent() -> PluginSettings {
  PluginSettings::new(|_, _| Ok(Props::new(|| Recorder(Arc::default()))))
    .with_journal(JournalSettings::new().with_recovery_event_timeout(TIMEOUT))
}

/// Starts an actor whose recovery gets no answer, and returns how it fails.
fn recovery_failure(snapshot_store: Option<PluginSettings>) -> Vec<RecoveryTimedOutError> {
  let mut persistence = PersistenceSetup::new().with_plugin(JOURNAL, silent()).with_default_journal(JOURNAL);
  if let Some(store) = snapshot_store {
    persistence = persistence.with_plugin("silent-snapshots", store).with_default_snapshot_store("silent-snapshots");
  }
  let clock = HandClock::default();
  let setup =
    ActorSystemSetup::empty().with_setup(persistence).with_setup(ClockSetup::new(KernelArc::new(clock.clone())));
  let mut system = ActorSystem::with_setup("TypedFailures", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
  let failures = Failures::default();
  system.actor_of(misusing(&failures));
  system.run_until_idle();
  for _ in 0..4 {
    clock.0.fetch_add(100, Ordering::SeqCst);
    system.run_until_idle();
  }
  take(&failures)
}

#[test]
fn a_recovery_without_an_answer_fails_with_a_typed_error() {
  assert_eq!(recovery_failure(Some(silent())), [RecoveryTimedOutError::Snapshot { timeout: TIMEOUT }]);
  assert_eq!(recovery_failure(None), [RecoveryTimedOutError::Event { timeout: TIMEOUT, highest_sequence_nr: 0 }]);
}
