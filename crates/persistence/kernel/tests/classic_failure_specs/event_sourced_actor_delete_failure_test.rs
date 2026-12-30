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

//! Port of Apache Pekko v2.0.0
//! `persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorDeleteFailureSpec.scala`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{LogEvent, Warning},
    supervision::ActorError,
    Props,
  },
  event::EventClass,
  message::Message,
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::{PersistenceSetup, PluginSettings},
  journal::{
    protocol::{AtomicWrite, DeleteMessagesFailure},
    AsyncWriteJournal, EventJournal, EventJournalFuture, EventRecoveryCallback,
  },
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::fixture::{
  dilated, single_expect, spec, with_default_snapshot_store, SimulatedException, StoredEvents, INMEM_JOURNAL,
};

type Outcome = Result<(), ActorError>;

struct DeleteTo(u64);

/// Mirrors `EventSourcedActorDeleteFailureSpec.DeleteFailingInmemJournal`
/// (`EventSourcedActorDeleteFailureSpec.scala:31-34`).
#[derive(Clone, Default)]
struct DeleteFailingInmemJournal {
  events: StoredEvents,
}

impl EventJournal for DeleteFailingInmemJournal {
  fn write_messages(&self, writes: Vec<AtomicWrite>) -> EventJournalFuture<'_, Vec<Result<(), ActorError>>> {
    Box::pin(async move {
      for write in writes {
        for repr in write.payload() {
          self.events.add(PersistentRepr::clone(repr));
        }
      }
      Ok(Vec::new())
    })
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    mut recovery_callback: EventRecoveryCallback,
  ) -> EventJournalFuture<'a, ()> {
    Box::pin(async move {
      for event in self.events.read(persistence_id, from_sequence_nr, to_sequence_nr, max) {
        recovery_callback(event)?;
      }
      Ok(())
    })
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> EventJournalFuture<'a, ()> {
    Box::pin(async move { Err(SimulatedException("Boom! Unable to delete events!".into()).into()) })
  }

  fn read_highest_sequence_nr<'a>(&'a self, persistence_id: &'a str, _: u64) -> EventJournalFuture<'a, u64> {
    Box::pin(async move { Ok(self.events.highest_sequence_nr(persistence_id)) })
  }
}

fn delete_failure_spec(name: &str) -> FraktorSpec {
  let journal = DeleteFailingInmemJournal::default();
  let plugin = PluginSettings::new(move |_, _| {
    let journal = journal.clone();
    Ok(AsyncWriteJournal::props_for_events(move |_| Ok(journal.clone()), |_, _, message| Ok(Some(message))))
  });
  let setup = with_default_snapshot_store(
    PersistenceSetup::new().with_plugin(INMEM_JOURNAL, plugin).with_default_journal(INMEM_JOURNAL),
  );
  spec(name, setup)
}

/// Mirrors `EventSourcedActorDeleteFailureSpec.DoesNotHandleDeleteFailureActor`
/// (`EventSourcedActorDeleteFailureSpec.scala:36-42`).
struct DoesNotHandleDeleteFailureActor {
  name: String,
}

impl DoesNotHandleDeleteFailureActor {
  fn props(name: &str) -> Props {
    let name = name.to_owned();
    EventsourcedActor::props(move || Self { name: name.clone() })
  }
}

impl PersistentActorBehavior for DoesNotHandleDeleteFailureActor {
  fn persistence_id(&self) -> &str {
    &self.name
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Outcome {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    if let Some(DeleteTo(n)) = message.downcast_ref::<DeleteTo>() {
      ctx.delete_messages(*n);
    } else {
      ctx.unhandled(message);
    }
    Ok(())
  }
}

/// Mirrors `EventSourcedActorDeleteFailureSpec.HandlesDeleteFailureActor`
/// (`EventSourcedActorDeleteFailureSpec.scala:44-51`).
struct HandlesDeleteFailureActor {
  name: String,
  probe: ActorRef,
}

impl HandlesDeleteFailureActor {
  fn props(name: &str, probe: ActorRef) -> Props {
    let name = name.to_owned();
    EventsourcedActor::props(move || Self { name: name.clone(), probe: probe.clone() })
  }
}

impl PersistentActorBehavior for HandlesDeleteFailureActor {
  fn persistence_id(&self) -> &str {
    &self.name
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Outcome {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    if let Some(DeleteTo(n)) = message.downcast_ref::<DeleteTo>() {
      ctx.delete_messages(*n);
    } else if let Some(failure) = message.downcast_ref::<DeleteMessagesFailure>() {
      self.probe.tell(failure.clone(), ctx.self_ref());
    } else {
      ctx.unhandled(message);
    }
    Ok(())
  }
}

// EventSourcedActorDeleteFailureSpec:
// "have default warn logging be triggered, when deletion failed" (lines 69-76)
#[test]
fn triggers_default_warn_logging_when_deletion_fails() {
  let mut spec = delete_failure_spec("EventSourcedActorDeleteFailureSpec-1");
  let mut probe = TestProbe::new(spec.system_mut());
  let persistent_actor = spec.system_mut().actor_of(DoesNotHandleDeleteFailureActor::props("del-1"));
  assert!(spec.system().event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Warning>()));

  persistent_actor.tell(DeleteTo(u64::MAX), probe.ref_handle());
  let warning = probe.expect_msg_type_within::<Warning>(single_expect());
  let text = warning.message().unwrap_or_default();
  assert!(text.contains("Failed to deleteMessages"), "expected Failed to deleteMessages in: {text}");
  assert!(text.contains("Boom! Unable to delete events!"), "expected cause message in: {text}");
}

// EventSourcedActorDeleteFailureSpec:
// "be receive an DeleteMessagesFailure when deletion failed, and the default logging should not be triggered" (lines 78-84)
#[test]
fn delivers_delete_messages_failure_without_default_warn_logging_when_handled() {
  let mut spec = delete_failure_spec("EventSourcedActorDeleteFailureSpec-2");
  let mut probe = TestProbe::new(spec.system_mut());
  let persistent_actor = spec.system_mut().actor_of(HandlesDeleteFailureActor::props("del-2", probe.ref_handle()));
  assert!(spec.system().event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Warning>()));

  persistent_actor.tell(DeleteTo(u64::MAX), probe.ref_handle());
  let _ = probe.expect_msg_type_within::<DeleteMessagesFailure>(single_expect());
  probe.expect_no_message(dilated(Duration::from_millis(100)));
}
