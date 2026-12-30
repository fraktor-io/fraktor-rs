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

//! What `onPersistRejected` persists waits for the next flush. The hook runs after
//! `onWriteMessageComplete`, and nothing flushes `eventBatch` or changes the state after it
//! (`Eventsourced.scala:865-867,893-900`), unlike after a persist handler (`Eventsourced.scala:855-857`).
//! The next command flushes the event, and a stashing persist stashes from then on (`Eventsourced.scala:954-959`).

use super::*;

type Log = Arc<Mutex<Vec<String>>>;

#[derive(Clone)]
struct RejectingJournal(Log);

impl JournalPort for RejectingJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let results = batches.iter().map(|batch| {
      let sequence_nr = batch.lowest_sequence_nr().unwrap();
      self.0.lock().unwrap().push(format!("write:{sequence_nr}"));
      if sequence_nr == 1 {
        Err(JournalError::Rejected("bad".into()))
      } else {
        Ok(())
      }
    });
    ready(Ok(results.collect()))
  }

  fn replay_messages<'a>(&'a self, _: &'a str, _: u64, _: u64, _: u64, _: RecoveryCallback) -> Self::ReplayFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr(&self, _: &str, _: u64) -> Self::HighestSeqNrFuture<'_> {
    ready(Ok(0))
  }

  fn delete_messages_to(&self, _: &str, _: u64) -> Self::DeleteFuture<'_> {
    ready(Ok(()))
  }
}

struct Replacing {
  log: Log,
  stashing: bool,
}

impl PersistentActorBehavior for Replacing {
  fn persistence_id(&self) -> &str {
    "replacing"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    let command = *message.downcast_ref::<&str>().unwrap();
    if command == "bad" {
      return ctx.persist(Message::new("bad".to_string()), |_, _, _| Ok(()));
    }
    self.log.lock().unwrap().push(format!("command:{command}"));
    Ok(())
  }

  fn on_persist_rejected(&mut self, ctx: &mut CommandContext<'_, '_, Self>, _: &ActorError, _: &Message, _: u64) {
    self.log.lock().unwrap().push("rejected".into());
    let handler = |this: &mut Self, _: &mut CommandContext<'_, '_, Self>, _: Message| {
      this.log.lock().unwrap().push("handler:replacement".into());
      Ok(())
    };
    let event = Message::new("replacement".to_string());
    if self.stashing { ctx.persist(event, handler) } else { ctx.persist_async(event, handler) }.unwrap();
  }
}

/// Returns the log at rest after the rejection, and the log after two more commands.
fn run(stashing: bool) -> (Vec<String>, Vec<String>) {
  let log = Log::default();
  let mut system = build_system(RejectingJournal(Arc::clone(&log)));
  let captured = Arc::clone(&log);
  let actor = system.actor_of(EventsourcedActor::props(move || Replacing { log: Arc::clone(&captured), stashing }));
  system.run_until_idle();
  actor.tell("bad", actor.no_sender());
  system.run_until_idle();
  let at_rest = log.lock().unwrap().clone();
  actor.tell("c1", actor.no_sender());
  actor.tell("c2", actor.no_sender());
  system.run_until_idle();
  let after_commands = log.lock().unwrap().clone();
  (at_rest, after_commands)
}

#[test]
fn a_persist_in_the_rejection_hook_is_written_and_stashes_from_the_next_command_on() {
  let (at_rest, after_commands) = run(true);
  assert_eq!(at_rest, ["write:1", "rejected"]);
  assert_eq!(after_commands, ["write:1", "rejected", "command:c1", "write:2", "handler:replacement", "command:c2"]);
}

#[test]
fn a_persist_async_in_the_rejection_hook_is_written_with_the_next_command_and_does_not_stash() {
  let (at_rest, after_commands) = run(false);
  assert_eq!(at_rest, ["write:1", "rejected"]);
  // Pekko does not fix the order of the second command and the write.
  let position = |entry: &str| after_commands.iter().position(|logged| logged == entry).unwrap();
  assert!(position("command:c1") < position("write:2"), "{after_commands:?}");
  assert!(position("command:c2") < position("handler:replacement"), "{after_commands:?}");
}
