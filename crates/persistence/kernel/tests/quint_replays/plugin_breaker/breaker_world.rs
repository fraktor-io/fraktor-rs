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

//! A plugin actor with the default circuit breaker, on a clock that the test moves.

use std::{
  mem,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
  pattern::circuit_breaker::{config::CircuitBreakerSettings, error::CircuitBreakerOpenError},
  routing::TimeoutError,
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    protocol::{
      AtomicWrite, DeleteMessagesFailure, DeleteMessagesSuccess, DeleteMessagesTo, PersistentEnvelope,
      ReplayBatchResponse, ReplayControl, ReplayMessages, ReplayResponse, WriteMessages, WriteResponse,
    },
    AsyncWriteJournal, JournalSettings,
  },
  snapshot::{
    protocol::{
      delete_many::{DeleteSnapshots, DeleteSnapshotsFailure, DeleteSnapshotsSuccess},
      DeleteSnapshot, DeleteSnapshotFailure, DeleteSnapshotSuccess, LoadSnapshot, LoadSnapshotFailed,
      LoadSnapshotResult, SaveSnapshot, SaveSnapshotFailure, SaveSnapshotSuccess, SnapshotMetadata,
    },
    SnapshotStore, SnapshotStoreSettings,
  },
};
use fraktor_persistence_port::snapshot::SnapshotSelection;
use serde::{Deserialize, Serialize};

use super::scripted_plugin::{Script, ScriptedPlugin};
use crate::manual_system::{HandClock, ManualBoundary};

const ID: &str = "scripted";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
pub(super) enum Plugin {
  Journal,
  SnapshotStore,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
pub(super) enum Operation {
  JournalWrite,
  JournalReplay,
  JournalBatchedReplay,
  JournalDelete,
  SnapshotLoad,
  SnapshotSave,
  SnapshotDelete,
  SnapshotDeleteMany,
}

/// What the persistent actor gets. `FailedFast` has the remaining duration in seconds.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag", content = "value")]
pub(super) enum Answer {
  Unanswered,
  Succeeded,
  CallFailed,
  TimedOut,
  FailedFast(u64),
}

impl Answer {
  fn of(cause: &ActorError) -> Self {
    if let Some(refused) = cause.downcast_ref::<CircuitBreakerOpenError>() {
      Self::FailedFast(refused.remaining_duration().as_secs())
    } else if cause.is::<TimeoutError>() {
      Self::TimedOut
    } else {
      Self::CallFailed
    }
  }

  /// The answer in `message`, unless it is the response to one event of a write.
  fn in_message(message: &Message) -> Option<Self> {
    if let Some(response) = message.downcast_ref::<WriteResponse>() {
      return match response {
        | WriteResponse::WriteMessagesSuccessful => Some(Self::Succeeded),
        | WriteResponse::WriteMessagesFailed { cause, .. } => Some(Self::of(cause)),
        | _ => None,
      };
    }
    let batched = message.downcast_ref::<ReplayBatchResponse>().map(|batched| &batched.response);
    let replayed = message.downcast_ref::<ReplayResponse>().or(batched);
    let failures = [
      message.downcast_ref::<DeleteMessagesFailure>().map(|failure| &failure.cause),
      message.downcast_ref::<LoadSnapshotFailed>().map(|failure| &failure.cause),
      message.downcast_ref::<SaveSnapshotFailure>().map(|failure| &failure.cause),
      message.downcast_ref::<DeleteSnapshotFailure>().map(|failure| &failure.cause),
      message.downcast_ref::<DeleteSnapshotsFailure>().map(|failure| &failure.cause),
      match replayed {
        | Some(ReplayResponse::ReplayMessagesFailure { cause }) => Some(cause),
        | _ => None,
      },
    ];
    if let Some(cause) = failures.into_iter().flatten().next() {
      return Some(Self::of(cause));
    }
    let succeeded = message.is::<DeleteMessagesSuccess>()
      || replayed.is_some()
      || message.is::<LoadSnapshotResult>()
      || message.is::<SaveSnapshotSuccess>()
      || message.is::<DeleteSnapshotSuccess>()
      || message.is::<DeleteSnapshotsSuccess>();
    assert!(succeeded, "the persistent actor got an unknown message");
    Some(Self::Succeeded)
  }
}

/// What one step shows outside of the breaker.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub(super) struct Seen {
  /// The number of calls that got to the plugin.
  pub(super) reached: usize,
  pub(super) answer: Answer,
}

type Messages = Arc<Mutex<Vec<Message>>>;

/// The persistent actor, which keeps what it gets.
struct Listener(Messages);

impl Actor for Listener {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("the messages").push(message);
    Ok(())
  }
}

pub(super) struct BreakerWorld {
  system: ActorSystem,
  clock: HandClock,
  actor: ActorRef,
  listener: ActorRef,
  messages: Messages,
  scripted: ScriptedPlugin,
}

impl BreakerWorld {
  /// Starts the actor of `plugin` with the breaker of Pekko's `reference.conf`.
  pub(super) fn new(plugin: Plugin) -> Self {
    let breaker = match plugin {
      | Plugin::Journal => JournalSettings::new().circuit_breaker(),
      | Plugin::SnapshotStore => SnapshotStoreSettings::new().circuit_breaker(),
    };
    Self::with_breaker(plugin, breaker)
  }

  pub(super) fn with_breaker(plugin: Plugin, breaker: CircuitBreakerSettings) -> Self {
    let scripted = ScriptedPlugin::new();
    let created = scripted.clone();
    let setup = match plugin {
      | Plugin::Journal => {
        let settings = PluginSettings::new(move |_, _| {
          let created = created.clone();
          Ok(AsyncWriteJournal::props(move || created.clone()))
        });
        // In the order of the requests, a held write would hold back the answers to later ones.
        let journal = JournalSettings::new().with_circuit_breaker(breaker).with_write_response_global_order(false);
        PersistenceSetup::new().with_plugin(ID, settings.with_journal(journal))
      },
      | Plugin::SnapshotStore => {
        let settings = PluginSettings::new(move |_, _| {
          let created = created.clone();
          Ok(SnapshotStore::props(move || created.clone()))
        });
        let store = SnapshotStoreSettings::new().with_circuit_breaker(breaker);
        PersistenceSetup::new().with_plugin(ID, settings.with_snapshot_store(store))
      },
    };
    let clock = HandClock::default();
    let setup = ActorSystemSetup::empty().with_setup(setup).with_setup(ClockSetup::new(Arc::new(clock.clone())));
    let mut system = ActorSystem::with_setup("BreakerWorld", Arc::new(ManualBoundary::new()), setup);
    let messages = Messages::default();
    let kept = Arc::clone(&messages);
    let listener = system.actor_of(Props::new(move || Listener(Arc::clone(&kept))));
    let persistence = Persistence::get(&system.downgrade()).expect("the extension");
    let actor = match plugin {
      | Plugin::Journal => persistence.journal_for(ID),
      | Plugin::SnapshotStore => persistence.snapshot_store_for(ID),
    };
    system.run_until_idle();
    Self { system, clock, actor: actor.expect("the plugin"), listener, messages, scripted }
  }

  /// Makes one call that ends as `script` says.
  pub(super) fn call(&mut self, operation: Operation, script: Script) -> Seen {
    self.scripted.follow(script);
    self.request(operation);
    self.settle()
  }

  /// Makes `count` calls that fail.
  pub(super) fn fail_in_a_row(&mut self, operation: Operation, count: usize) -> Seen {
    let failed = Seen { reached: 1, answer: Answer::CallFailed };
    for call in 0..count {
      assert_eq!(self.call(operation, Script::Fail), failed, "call {call} of {count}");
    }
    Seen { reached: count, answer: Answer::CallFailed }
  }

  pub(super) fn end_held(&mut self, succeeds: bool) -> Seen {
    self.scripted.end_held(succeeds);
    self.settle()
  }

  /// Moves the clock of the system.
  pub(super) fn pass(&mut self, seconds: u64) -> Seen {
    self.clock.pass(Duration::from_secs(seconds));
    self.settle()
  }

  /// Lets the system do all that it can.
  fn settle(&mut self) -> Seen {
    self.system.run_until_idle();
    let messages = mem::take(&mut *self.messages.lock().expect("the messages"));
    let answers: Vec<Answer> = messages.iter().filter_map(Answer::in_message).collect();
    let answer = match answers[..] {
      | [] => Answer::Unanswered,
      | [answer] => answer,
      | _ => panic!("one step has one answer: {answers:?}"),
    };
    Seen { reached: self.scripted.take_reached(), answer }
  }

  fn request(&self, operation: Operation) {
    let listener = self.listener.clone();
    let id = || String::from("p");
    // A timestamp keeps the deletion of a snapshot apart from the one after a failed save.
    let metadata = SnapshotMetadata { persistence_id: id(), sequence_nr: 1, timestamp_millis: 1 };
    let to = &self.actor;
    match operation {
      | Operation::JournalWrite => {
        to.tell(WriteMessages::new(vec![event()], listener.clone(), 1), listener);
      },
      | Operation::JournalReplay | Operation::JournalBatchedReplay => {
        if operation == Operation::JournalBatchedReplay {
          to.tell(ReplayControl::WithBatching { actor_instance_id: 1 }, listener.clone());
        }
        let (persistence_id, persistent_actor) = (id(), listener.clone());
        let replay =
          ReplayMessages { from_sequence_nr: 1, to_sequence_nr: 9, max: 9, persistence_id, persistent_actor };
        to.tell(replay, listener);
      },
      | Operation::JournalDelete => {
        let persistent_actor = listener.clone();
        to.tell(DeleteMessagesTo { persistence_id: id(), to_sequence_nr: 1, persistent_actor }, listener);
      },
      | Operation::SnapshotLoad => {
        let criteria = SnapshotSelection::latest();
        to.tell(LoadSnapshot { persistence_id: id(), criteria, to_sequence_nr: 9 }, listener);
      },
      | Operation::SnapshotSave => {
        to.tell(SaveSnapshot { metadata, snapshot: Message::new(b"state".to_vec()) }, listener);
      },
      | Operation::SnapshotDelete => to.tell(DeleteSnapshot { metadata }, listener),
      | Operation::SnapshotDeleteMany => {
        to.tell(DeleteSnapshots { persistence_id: id(), criteria: SnapshotSelection::latest() }, listener);
      },
    }
  }
}

fn event() -> PersistentEnvelope {
  let event = PersistentRepr {
    persistence_id: "p".into(),
    sequence_nr: 1,
    writer_uuid: "writer".into(),
    timestamp_millis: 0,
    manifest: Default::default(),
    tags: Vec::new(),
    deleted: false,
    payload: Message::new(String::from("event")),
    sender: None,
  };
  PersistentEnvelope::Atomic(AtomicWrite::new(vec![KernelArc::new(event)]).expect("one event"))
}
