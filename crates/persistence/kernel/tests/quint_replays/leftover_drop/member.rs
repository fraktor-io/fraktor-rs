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

//! Persistent actors that keep values whose `Drop` panics.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, ActorContext},
  message::Message,
};
use fraktor_persistence_kernel::{
  classic::{AtLeastOnceDeliveryConfig, CommandContext, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  journal::{inmem::InmemJournal, protocol::DeleteMessagesSuccess},
};

use super::{
  held_journal::{ENDLESS, HELD, OVERLAPPED, REJECTED, SPLIT},
  notes::{Held, Notes},
  place::Place,
  plugins::{
    Part, ADAPTING_JOURNAL, ENDED_JOURNAL, FAILING_JOURNAL, HELD_JOURNAL, SERIALIZING_JOURNAL, SPLITTING_JOURNAL,
  },
};

/// What a persistent actor is there for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Role {
  /// Keeps values in every place of a persistent actor.
  Keeper,
  /// Replays two values that never reach it.
  Reader,
  /// Writes while the write of the keeper is open.
  Late,
  /// Keeps its events in the in-memory journal.
  Archivist,
  /// Makes the call, and tells of its answer.
  Caller(Place),
  /// Shows that a journal still answers after the values of this place have gone.
  Fresh(Place),
}

impl Role {
  pub(super) const fn name(self) -> &'static str {
    match self {
      | Self::Keeper => HELD,
      | Self::Reader => ENDLESS,
      | Self::Late => "late",
      | Self::Archivist => "archivist",
      | Self::Caller(Place::FailedFilter | Place::RepairedFilter) => OVERLAPPED,
      | Self::Caller(Place::FailedReadAdapter) => SPLIT,
      | Self::Caller(Place::RejectedWrite) => REJECTED,
      | Self::Caller(_) => "caller",
      | Self::Fresh(_) => "fresh",
    }
  }

  fn plugin_id(self) -> &'static str {
    match self {
      // The journal of an ended store answers nobody, so another in-memory journal shows that the rest goes on.
      | Self::Archivist | Self::Fresh(Place::EndedStore) => InmemJournal::PLUGIN_ID,
      | Self::Caller(Place::EndedStore) => ENDED_JOURNAL,
      | Self::Caller(Place::FailedFilter) => FAILING_JOURNAL,
      | Self::Caller(Place::FailedReadAdapter) => SPLITTING_JOURNAL,
      | Self::Caller(Place::FailedWriteAdapter) => ADAPTING_JOURNAL,
      | Self::Caller(Place::FailedSerializer) => SERIALIZING_JOURNAL,
      | _ => HELD_JOURNAL,
    }
  }
}

pub(super) enum Order {
  /// Starts a write, which holds a value only for a caller.
  Write,
  /// Gets two values for a place, except for commands, which come one by one.
  Hold(Place),
  /// Starts a write that stashes the commands behind it.
  WriteAndStash,
  /// Fails the handler of the command.
  Fail,
  /// Deletes every event.
  Delete,
}

pub(super) struct Member {
  role: Role,
  notes: Notes,
  /// Takes the deliveries and confirms none.
  silent: ActorRef,
}

impl Member {
  pub(super) const fn new(role: Role, notes: Notes, silent: ActorRef) -> Self {
    Self { role, notes, silent }
  }

  fn events(&self, place: Place) -> [Message; 2] {
    [(); 2].map(|()| self.notes.value(place).into_message())
  }

  /// Starts the write of a call, which the journal rejects unless it only stores the events.
  fn call(&mut self, ctx: &mut CommandContext<'_, '_, Self>, place: Place) -> Result<(), ActorError> {
    match place {
      | Place::RejectedWrite | Place::EndedStore => self.hold(ctx, place),
      | Place::FailedWriteAdapter => ctx.persist_all_async(Part::ALL.map(Message::new).into(), handled),
      | _ => ctx.persist_all_async([Part::Value; 2].map(Message::new).into(), handled),
    }
  }

  fn hold(&mut self, ctx: &mut CommandContext<'_, '_, Self>, place: Place) -> Result<(), ActorError> {
    match place {
      | Place::Handlers | Place::RejectedWrite => {
        for held in [(); 2].map(|()| self.notes.value(place)) {
          ctx.persist_async(plain(), move |member, _, _| {
            member.notes.has_handled();
            drop(held);
            Ok(())
          })?;
        }
      },
      | Place::Events => {
        for event in self.events(place) {
          ctx.persist_async(event, handled)?;
        }
      },
      | Place::AtomicEvents | Place::Stored | Place::Delayed | Place::EndedStore => {
        ctx.persist_all_async(self.events(place).into(), handled)?;
      },
      | Place::Deferred | Place::LateMessages => {
        if place == Place::LateMessages {
          // Without a handler before it, a deferred message does not wait.
          ctx.persist_async(plain(), handled)?;
        }
        for event in self.events(place) {
          ctx.defer_async(self, event, handled)?;
        }
      },
      | Place::Deliveries => {
        for message in self.events(place) {
          ctx.deliver(self.silent.path(), |_| message).expect("the deliveries are within the limit");
        }
      },
      | _ => panic!("{place:?} gets its values from outside"),
    }
    Ok(())
  }
}

/// An event without a value.
fn plain() -> Message {
  Message::new("event")
}

#[expect(clippy::unnecessary_wraps, reason = "every handler of a persistent actor may fail")]
fn handled(member: &mut Member, _: &mut CommandContext<'_, '_, Member>, _: Message) -> Result<(), ActorError> {
  match member.role {
    | Role::Keeper => member.notes.has_handled(),
    | Role::Fresh(place) => member.notes.serve(place),
    | _ => {},
  }
  Ok(())
}

impl PersistentActorBehavior for Member {
  fn persistence_id(&self) -> &str {
    self.role.name()
  }

  fn journal_plugin_id(&self) -> &str {
    self.role.plugin_id()
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    Some(defaults)
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Result<(), ActorError> {
    if matches!(event, RecoveryEvent::RecoveryCompleted) {
      match self.role {
        | Role::Keeper => self.notes.recovered(),
        | Role::Caller(place @ Place::RepairedFilter) => self.notes.serve(place),
        | _ => {},
      }
    }
    Ok(())
  }

  fn on_recovery_failure(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: &ActorError, _: Option<&Message>) {
    if let Role::Caller(place) = self.role {
      self.notes.serve(place);
    }
  }

  /// An actor that has not recovered may persist nothing (`Eventsourced.scala:405,425,496`).
  fn on_replay_success(&mut self, ctx: &mut CommandContext<'_, '_, Self>) {
    let Role::Caller(place @ (Place::RefusedPersist | Place::RefusedPersistAll | Place::RefusedDefer)) = self.role
    else {
      return;
    };
    // A call whose values end it makes the supervisor restart this actor, which must not call again.
    if self.notes.dropped(place) > 0 {
      return;
    }
    let held = self.notes.value(place);
    let handler = move |_: &mut Self, _: &mut CommandContext<'_, '_, Self>, _: Message| {
      panic!("no handler of {:?} runs", held.place())
    };
    let refused = match place {
      | Place::RefusedPersist => ctx.persist(self.notes.value(place).into_message(), handler),
      | Place::RefusedPersistAll => ctx.persist_all(self.events(place).into(), handler),
      | _ => {
        let event = self.notes.value(place).into_message();
        ctx.defer(self, event, handler)
      },
    };
    refused.expect_err("the actor has not recovered");
    self.notes.serve(place);
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if message.is::<DeleteMessagesSuccess>() {
      self.notes.serve(Place::Stored);
      return Ok(());
    }
    assert!(!message.is::<Held>(), "the command only waits");
    match message.downcast_ref::<Order>().expect("an order of the test") {
      | Order::Write => match self.role {
        | Role::Caller(place) => self.call(ctx, place),
        | _ => ctx.persist_async(plain(), handled),
      },
      | Order::Hold(place) => self.hold(ctx, *place),
      | Order::WriteAndStash => ctx.persist(plain(), handled),
      | Order::Fail => Err(ActorError::message("the command fails")),
      | Order::Delete => {
        ctx.delete_messages(u64::MAX);
        Ok(())
      },
    }
  }

  /// Defers two more values when the test has asked for them. Nobody handles them any more.
  fn on_persist_failure(&mut self, ctx: &mut CommandContext<'_, '_, Self>, _: &ActorError, _: &Message, _: u64) {
    self.notes.failure_hook_ran();
    if self.notes.wants_late_messages() {
      self.hold(ctx, Place::LateMessages).expect("the actor has recovered");
    }
  }

  /// The last rejection is the answer to the whole write. The handlers never run (`Eventsourced.scala:893-900`).
  fn on_persist_rejected(&mut self, _: &mut CommandContext<'_, '_, Self>, _: &ActorError, _: &Message, number: u64) {
    if let Role::Caller(place) = self.role {
      let events = if place == Place::FailedWriteAdapter { Part::ALL.len() } else { 2 };
      if number == events as u64 {
        self.notes.serve(place);
      }
    }
  }

  fn post_stop(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.role == Role::Keeper {
      self.notes.post_stop_ran();
    }
    Ok(())
  }
}
