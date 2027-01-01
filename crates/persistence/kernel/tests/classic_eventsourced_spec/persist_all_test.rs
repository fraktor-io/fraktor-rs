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

//! Batch callbacks and journal responses (PersistentActorJournalProtocolSpec.scala:73-86,184-249).

use std::{collections::VecDeque, mem};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef,
  supervision::{Directive, SupervisorStrategy},
};
use fraktor_persistence_kernel::{
  classic::EventsourcedError,
  journal::protocol::{PersistentEnvelope, ReplayMessages, ReplayResponse, WriteMessages, WriteResponse},
};

use super::*;

type Log = Arc<Mutex<Vec<String>>>;
type Writes = Arc<Mutex<VecDeque<WriteMessages>>>;

struct Puppet(Writes, u64);

impl Actor for Puppet {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(request) = message.downcast_ref::<ReplayMessages>() {
      request.persistent_actor.tell(ReplayResponse::RecoverySuccess { highest_sequence_nr: self.1 }, ctx.self_ref());
    } else if let Some(write) = message.downcast_ref::<WriteMessages>() {
      self.0.lock().unwrap().push_back(write.clone());
    }
    Ok(())
  }
}

struct ResumingParent(Props, Arc<Mutex<Option<ActorRef>>>);

impl Actor for ResumingParent {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    *self.1.lock().unwrap() = Some(ctx.actor_of(self.0.clone(), "batch").unwrap());
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one(3).with_decider(|_, _| Directive::Resume)
  }
}

struct Counter {
  log: Log,
  calls: usize,
}

impl Counter {
  fn next(&mut self) -> usize {
    self.calls += 1;
    self.calls
  }
}

impl Drop for Counter {
  fn drop(&mut self) {
    self.log.lock().unwrap().push(format!("drop:{}", self.calls));
  }
}

struct Batch(Log);

impl Batch {
  fn note(&self, entry: impl Into<String>) {
    self.0.lock().unwrap().push(entry.into());
  }

  #[expect(clippy::unnecessary_wraps, reason = "persist and defer require a fallible handler")]
  fn record(&mut self, _: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    self.note(*message.downcast_ref::<&str>().unwrap());
    Ok(())
  }

  fn batch(&mut self, ctx: &mut CommandContext<'_, '_, Self>, command: &'static str) -> Result<(), ActorError> {
    let events = match command {
      | "empty" | "empty_async" => vec![],
      | "overflow" => vec![Message::new(1), Message::new(2)],
      | _ => (1..=3).map(Message::new).collect(),
    };
    let mut counter = Counter { log: Arc::clone(&self.0), calls: 0 };
    let handler = move |this: &mut Self, ctx: &mut CommandContext<'_, '_, Self>, event: Message| {
      let index = *event.downcast_ref::<i32>().unwrap();
      this.note(format!("{index}:{}", counter.next()));
      match (command, index) {
        | ("error", 1) => Err(failure()),
        | ("panic" | "panic_async", 1) => panic!("batch handler unwound"),
        | ("nested", 1) => ctx.persist(Message::new("inner"), Self::record),
        | ("nested", 2) => ctx.defer(this, Message::new("later"), Self::record),
        | ("nested", 3) => ctx.persist_all(vec![Message::new("a"), Message::new("b")], Self::record),
        | ("defer_last", 3) => ctx.defer_async(this, Message::new("last"), Self::record),
        | _ => Ok(()),
      }
    };
    if matches!(command, "async" | "empty_async" | "panic_async") {
      ctx.persist_all_async(events, handler)
    } else {
      ctx.persist_all(events, handler)
    }
  }
}

fn failure() -> ActorError {
  IllegalStateError::new("failed".into()).into()
}

impl PersistentActorBehavior for Batch {
  fn persistence_id(&self) -> &str {
    "batch"
  }

  fn on_replay_success(&mut self, ctx: &mut CommandContext<'_, '_, Self>) {
    for command in ["empty", "empty_async"] {
      let err = self.batch(ctx, command).unwrap_err();
      assert_eq!(err.downcast_ref::<EventsourcedError>(), Some(&EventsourcedError::PersistDuringReplay));
    }
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Result<(), ActorError> {
    if matches!(event, RecoveryEvent::RecoveryCompleted) {
      self.note("ready");
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    let command = *message.downcast_ref::<&str>().unwrap();
    match command {
      | "probe" => {
        self.note("command");
        ctx.defer_async(self, Message::new("deferred"), Self::record)
      },
      | "empty" | "empty_async" => {
        ctx.defer_async(self, Message::new("before"), Self::record)?;
        self.batch(ctx, command)?;
        ctx.defer_async(self, Message::new("after"), Self::record)
      },
      | "panic_once" => ctx.persist(Message::new("outer"), |this, ctx, _| {
        this.note("outer");
        ctx.persist(Message::new("inner"), Self::record)?;
        panic!("single handler unwound");
      }),
      | "persist-empty" => {
        ctx.persist(Message::new("before"), Self::record)?;
        ctx.persist_all(Vec::new(), |this, _, _| {
          this.note("empty");
          Ok(())
        })?;
        ctx.defer_async(self, Message::new("after"), Self::record)?;
        self.note(command);
        Ok(())
      },
      | "overflow" => {
        let error = self.batch(ctx, command).unwrap_err();
        assert_eq!(error.downcast_ref::<EventsourcedError>(), Some(&EventsourcedError::SequenceNrOverflow));
        assert_eq!(ctx.last_sequence_nr(), u64::MAX - 1);
        ctx.persist(Message::new("final"), Self::record)
      },
      | _ => self.batch(ctx, command),
    }
  }

  fn on_persist_rejected(&mut self, _: &mut CommandContext<'_, '_, Self>, _: &ActorError, _: &Message, seq: u64) {
    self.note(format!("reject:{seq}"));
  }

  fn on_persist_failure(&mut self, _: &mut CommandContext<'_, '_, Self>, _: &ActorError, _: &Message, seq: u64) {
    self.note(format!("fail:{seq}"));
  }

  fn post_stop(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.note("stop");
    Ok(())
  }
}

enum SecondReply {
  Success,
  Rejection,
  Failure,
}

struct Fixture {
  system: ActorSystem,
  actor: ActorRef,
  writes: Writes,
  log: Log,
}

impl Fixture {
  fn new(highest: u64, resume: bool) -> Self {
    let writes = Writes::default();
    let queue = Arc::clone(&writes);
    let persistence = PersistenceSetup::new()
      .with_plugin(
        JOURNAL,
        PluginSettings::new(move |_, _| {
          let queue = Arc::clone(&queue);
          Ok(Props::new(move || Puppet(Arc::clone(&queue), highest)))
        })
        .with_journal(JournalSettings::new()),
      )
      .with_default_journal(JOURNAL);
    let setup = ActorSystemSetup::empty()
      .with_setup(persistence)
      .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
    let mut system = ActorSystem::with_setup("BatchSpec", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
    let log = Log::default();
    let captured = Arc::clone(&log);
    let props = EventsourcedActor::props(move || Batch(Arc::clone(&captured)));
    let actor = if resume {
      let child = Arc::new(Mutex::new(None));
      let slot = Arc::clone(&child);
      system.actor_of(Props::new(move || ResumingParent(props.clone(), Arc::clone(&slot))));
      system.run_until_idle();
      let actor = child.lock().unwrap().take().unwrap();
      actor
    } else {
      system.actor_of(props)
    };
    system.run_until_idle();
    let fixture = Self { system, actor, writes, log };
    assert_eq!(fixture.take(), ["drop:0", "drop:0", "ready"]);
    fixture
  }

  fn send(&mut self, command: &'static str) {
    self.actor.tell(command, self.actor.no_sender());
    self.system.run_until_idle();
  }

  fn take(&self) -> Vec<String> {
    mem::take(&mut *self.log.lock().unwrap())
  }

  fn answer(&mut self, middle: SecondReply) {
    let mut write = self.writes.lock().unwrap().pop_front().expect("pending write");
    let actor_instance_id = write.actor_instance_id;
    let respond = |reply| self.actor.tell(reply, self.actor.no_sender());
    if matches!(middle, SecondReply::Failure) {
      respond(WriteResponse::WriteMessagesFailed { cause: failure(), write_count: 1 });
    } else {
      respond(WriteResponse::WriteMessagesSuccessful);
    }
    for envelope in mem::take(&mut write.messages) {
      match envelope {
        | PersistentEnvelope::Atomic(batch) => {
          for message in batch.payload().iter().cloned() {
            respond(match (message.sequence_nr, &middle) {
              | (2, SecondReply::Rejection) => {
                WriteResponse::WriteMessageRejected { message, cause: failure(), actor_instance_id }
              },
              | (2, SecondReply::Failure) => {
                WriteResponse::WriteMessageFailure { message, cause: failure(), actor_instance_id }
              },
              | _ => WriteResponse::WriteMessageSuccess { persistent: message, actor_instance_id },
            });
          }
        },
        | PersistentEnvelope::NonPersistent(entry) => {
          respond(WriteResponse::LoopMessageSuccess { message: entry.payload, actor_instance_id });
        },
      }
    }
    self.system.run_until_idle();
  }
}

#[test]
fn shared_handler_serializes_events_and_stashes_until_the_last() {
  let mut f = Fixture::new(0, false);
  f.send("sync");
  f.send("probe");
  assert!(f.take().is_empty());
  assert!(matches!(f.writes.lock().unwrap()[0].messages.as_slice(),
    [PersistentEnvelope::Atomic(batch)] if batch.payload().len() == 3 && batch.highest_sequence_nr() == 3));
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["1:1", "2:2", "3:3", "drop:3", "command", "deferred"]);
}

#[test]
fn async_allows_commands_but_defers_behind_the_batch() {
  let mut f = Fixture::new(0, false);
  f.send("async");
  f.send("probe");
  assert_eq!(f.take(), ["command"]);
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["1:1", "2:2", "3:3", "drop:3"]);
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["deferred"]);
}

#[test]
fn empty_batches_drop_immediately_and_leave_defers_inline() {
  let mut f = Fixture::new(0, false);
  for cmd in ["empty", "empty_async"] {
    f.send(cmd);
    assert_eq!(f.take(), ["before", "drop:0", "after"]);
    assert!(f.writes.lock().unwrap().is_empty());
  }
}

#[test]
fn empty_batch_between_persist_and_defer_async_preserves_callback_order() {
  // PersistentActorSpec.scala:376-380,1328-1331
  let mut f = Fixture::new(0, false);
  f.send("persist-empty");
  assert_eq!(f.take(), ["persist-empty"]);
  assert!(matches!(f.writes.lock().unwrap()[0].messages.as_slice(),
    [PersistentEnvelope::Atomic(batch), PersistentEnvelope::NonPersistent(_)] if batch.payload().len() == 1));
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["before", "after"]);
  assert!(f.writes.lock().unwrap().is_empty());
}

#[test]
fn rejection_skips_only_the_rejected_event() {
  let mut f = Fixture::new(0, false);
  f.send("sync");
  f.send("probe");
  f.answer(SecondReply::Rejection);
  assert_eq!(f.take(), ["1:1", "reject:2", "3:2", "drop:2", "command", "deferred"]);
}

#[test]
fn failure_drops_the_handler_before_post_stop() {
  let mut f = Fixture::new(0, false);
  f.send("sync");
  f.answer(SecondReply::Failure);
  assert_eq!(f.take(), ["1:1", "fail:2", "drop:1", "stop"]);
}

#[test]
fn resume_preserves_the_handler_after_an_error() {
  let mut f = Fixture::new(0, true);
  f.send("error");
  f.send("probe");
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["1:1", "2:2", "3:3", "drop:3", "command", "deferred"]);
}

#[test]
fn resume_after_panic_flushes_a_nested_write_and_completes_the_single_handler() {
  let mut f = Fixture::new(0, true);
  f.send("panic_once");
  f.send("probe");
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["outer"]);
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["inner", "command", "deferred"]);
}

#[test]
fn resume_after_panic_keeps_the_shared_handler_and_releases_stashed_commands() {
  let mut f = Fixture::new(0, true);
  f.send("panic");
  f.send("probe");
  assert!(f.take().is_empty());
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["1:1", "2:2", "3:3", "drop:3", "command", "deferred"]);
}

#[test]
fn resume_after_panic_keeps_the_async_handler_and_its_queued_defer() {
  let mut f = Fixture::new(0, true);
  f.send("panic_async");
  f.send("probe");
  assert_eq!(f.take(), ["command"]);
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["1:1", "2:2", "3:3", "drop:3"]);
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["deferred"]);
}

#[test]
fn restart_discards_the_old_handler_and_ignores_stale_replies() {
  let mut f = Fixture::new(0, false);
  f.send("error");
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["1:1", "drop:1", "stop", "drop:0", "drop:0", "ready"]);
  f.send("probe");
  assert_eq!(f.take(), ["command", "deferred"]);
}

#[test]
fn unwinding_drops_the_active_handler_before_restart() {
  let mut f = Fixture::new(0, false);
  f.send("panic");
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["1:1", "drop:1", "stop", "drop:0", "drop:0", "ready"]);
}

#[test]
fn stopping_with_an_open_write_releases_all_pending_handlers() {
  let mut f = Fixture::new(0, false);
  f.send("async");
  f.send("sync");
  f.system.stop(&f.actor);
  f.system.run_until_idle();
  assert_eq!(f.take(), ["drop:0", "drop:0", "stop"]);
}

#[test]
fn nested_writes_and_defer_follow_the_outer_batch() {
  let mut f = Fixture::new(0, false);
  f.send("nested");
  f.send("probe");
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["1:1", "2:2", "3:3", "drop:3"]);
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["inner"]);
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["later", "a", "b", "command", "deferred"]);
}

#[test]
fn defer_in_the_final_callback_still_queues() {
  let mut f = Fixture::new(0, false);
  f.send("defer_last");
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["1:1", "2:2", "3:3", "drop:3"]);
  f.answer(SecondReply::Success);
  assert_eq!(f.take(), ["last"]);
}

#[test]
fn overflow_leaves_the_last_sequence_number_available() {
  let mut f = Fixture::new(u64::MAX - 1, false);
  f.send("overflow");
  assert_eq!(f.take(), ["drop:0"]);
  assert!(matches!(f.writes.lock().unwrap()[0].messages.as_slice(),
    [PersistentEnvelope::Atomic(batch)] if batch.lowest_sequence_nr() == u64::MAX));
  f.answer(SecondReply::Success);
  f.send("probe");
  assert_eq!(f.take(), ["final", "command", "deferred"]);
}
