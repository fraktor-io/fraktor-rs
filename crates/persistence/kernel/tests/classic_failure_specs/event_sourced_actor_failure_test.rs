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
//! `persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorFailureSpec.scala`.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Props},
  message::Message,
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::{PersistenceSetup, PluginSettings},
  journal::{protocol::AtomicWrite, AsyncWriteJournal, EventJournal, EventJournalFuture, EventRecoveryCallback},
};
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::fixture::{
  expect, single_expect, spec, with_default_snapshot_store, Cmd, Evt, GetState, SimulatedException,
  SimulatedSerializationException, StoredEvents, Supervisor, INMEM_JOURNAL,
};

type Outcome = Result<(), ActorError>;

/// Mirrors `EventSourcedActorFailureSpec.FailingInmemJournal`
/// (`EventSourcedActorFailureSpec.scala:31-78`).
#[derive(Clone, Default)]
struct FailingInmemJournal {
  events: StoredEvents,
}

impl FailingInmemJournal {
  fn is_wrong(writes: &[AtomicWrite]) -> bool {
    writes.iter().any(|write| {
      write.payload().iter().any(|repr| repr.payload.downcast_ref::<Evt>().is_some_and(|evt| evt.0.contains("wrong")))
    })
  }

  fn check_serializable(writes: &[AtomicWrite]) -> Vec<Result<(), ActorError>> {
    writes
      .iter()
      .map(|write| {
        let bad = write.payload().iter().find_map(|repr| {
          repr.payload.downcast_ref::<Evt>().filter(|evt| evt.0.contains("not serializable")).map(|evt| evt.0.clone())
        });
        match bad {
          | Some(text) => Err(SimulatedSerializationException(text).into()),
          | None => Ok(()),
        }
      })
      .collect()
  }

  fn is_corrupt(events: &[PersistentRepr]) -> bool {
    events.iter().any(|repr| repr.payload.downcast_ref::<Evt>().is_some_and(|evt| evt.0.contains("corrupt")))
  }
}

impl EventJournal for FailingInmemJournal {
  fn write_messages(&self, writes: Vec<AtomicWrite>) -> EventJournalFuture<'_, Vec<Result<(), ActorError>>> {
    Box::pin(async move {
      if Self::is_wrong(&writes) {
        return Err(SimulatedException("Simulated Store failure".into()).into());
      }
      let checked = Self::check_serializable(&writes);
      if checked.iter().any(Result::is_err) {
        return Ok(checked);
      }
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
      let read = self.events.read(persistence_id, from_sequence_nr, to_sequence_nr, max);
      if read.is_empty() {
        return Ok(());
      }
      if Self::is_corrupt(&read) {
        return Err(SimulatedException(format!("blahonga {from_sequence_nr} {to_sequence_nr}")).into());
      }
      for event in read {
        recovery_callback(event)?;
      }
      Ok(())
    })
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> EventJournalFuture<'a, ()> {
    Box::pin(async move {
      self.events.delete_to(persistence_id, to_sequence_nr);
      Ok(())
    })
  }

  fn read_highest_sequence_nr<'a>(&'a self, persistence_id: &'a str, _: u64) -> EventJournalFuture<'a, u64> {
    Box::pin(async move { Ok(self.events.highest_sequence_nr(persistence_id)) })
  }
}

fn failure_spec(name: &str) -> FraktorSpec {
  let journal = FailingInmemJournal::default();
  let plugin = PluginSettings::new(move |_, _| {
    let journal = journal.clone();
    Ok(AsyncWriteJournal::props_for_events(move |_| Ok(journal.clone()), |_, _, message| Ok(Some(message))))
  });
  let setup = with_default_snapshot_store(
    PersistenceSetup::new().with_plugin(INMEM_JOURNAL, plugin).with_default_journal(INMEM_JOURNAL),
  );
  spec(name, setup)
}

fn update_state(events: &mut Vec<String>, payload: &Message) {
  if let Some(Evt(data)) = payload.downcast_ref::<Evt>() {
    events.push(data.clone());
  }
}

/// Mirrors `PersistentActorSpec.Behavior1PersistentActor`
/// (`PersistentActorSpec.scala:75-100`).
struct Behavior1PersistentActor {
  name: String,
  events: Vec<String>,
}

impl Behavior1PersistentActor {
  fn props(name: &str) -> Props {
    let name = name.to_owned();
    EventsourcedActor::props(move || Self { name: name.clone(), events: Vec::new() })
  }
}

impl PersistentActorBehavior for Behavior1PersistentActor {
  fn persistence_id(&self) -> &str {
    &self.name
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Outcome {
    if let RecoveryEvent::Event(repr) = event {
      update_state(&mut self.events, &repr.payload);
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    if message.is::<GetState>() {
      ctx.sender().tell(self.events.clone(), ctx.self_ref());
    } else if let Some(Cmd(data)) = message.downcast_ref::<Cmd>() {
      let batch = vec![Message::new(Evt(format!("{data}-1"))), Message::new(Evt(format!("{data}-2")))];
      ctx.persist_all(batch, |this, _, payload| {
        update_state(&mut this.events, &payload);
        Ok(())
      })?;
    }
    Ok(())
  }

  fn on_persist_rejected(&mut self, ctx: &mut CommandContext<'_, '_, Self>, _: &ActorError, event: &Message, _: u64) {
    if let Some(Evt(data)) = event.downcast_ref::<Evt>() {
      ctx.sender().tell(format!("Rejected: {data}"), ctx.self_ref());
    }
  }

  fn on_persist_failure(&mut self, ctx: &mut CommandContext<'_, '_, Self>, _: &ActorError, event: &Message, _: u64) {
    if let Some(Evt(data)) = event.downcast_ref::<Evt>() {
      ctx.sender().tell(format!("Failure: {data}"), ctx.self_ref());
    }
  }
}

/// Mirrors `EventSourcedActorFailureSpec.OnRecoveryFailurePersistentActor`
/// (`EventSourcedActorFailureSpec.scala:81-89`).
struct OnRecoveryFailurePersistentActor {
  name: String,
  probe: ActorRef,
  events: Vec<String>,
}

impl OnRecoveryFailurePersistentActor {
  fn props(name: &str, probe: ActorRef) -> Props {
    let name = name.to_owned();
    EventsourcedActor::props(move || Self { name: name.clone(), probe: probe.clone(), events: Vec::new() })
  }
}

impl PersistentActorBehavior for OnRecoveryFailurePersistentActor {
  fn persistence_id(&self) -> &str {
    &self.name
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Outcome {
    if let RecoveryEvent::Event(repr) = event {
      update_state(&mut self.events, &repr.payload);
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    if message.is::<GetState>() {
      ctx.sender().tell(self.events.clone(), ctx.self_ref());
    } else if let Some(Cmd(txt)) = message.downcast_ref::<Cmd>() {
      ctx.persist(Message::new(Evt(txt.clone())), |this, _, payload| {
        update_state(&mut this.events, &payload);
        Ok(())
      })?;
    }
    Ok(())
  }

  fn on_recovery_failure(&mut self, ctx: &mut RecoveryContext<'_, '_, Self>, cause: &ActorError, _: Option<&Message>) {
    self.probe.tell(format!("recovery-failure:{cause}"), ctx.self_ref());
  }
}

/// Mirrors `PersistentActorSpec.AsyncPersistPersistentActor`
/// (`PersistentActorSpec.scala:292-314`).
struct AsyncPersistPersistentActor {
  name: String,
  counter: u32,
  events: Vec<String>,
}

impl AsyncPersistPersistentActor {
  fn props(name: &str) -> Props {
    let name = name.to_owned();
    EventsourcedActor::props(move || Self { name: name.clone(), counter: 0, events: Vec::new() })
  }

  fn inc_counter(&mut self) -> u32 {
    self.counter += 1;
    self.counter
  }
}

impl PersistentActorBehavior for AsyncPersistPersistentActor {
  fn persistence_id(&self) -> &str {
    &self.name
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Outcome {
    if let RecoveryEvent::Event(repr) = event {
      update_state(&mut self.events, &repr.payload);
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    if message.is::<GetState>() {
      ctx.sender().tell(self.events.clone(), ctx.self_ref());
    } else if let Some(Cmd(data)) = message.downcast_ref::<Cmd>() {
      ctx.sender().tell(data.clone(), ctx.self_ref());
      let count = self.inc_counter();
      ctx.persist_async(Message::new(Evt(format!("{data}-{count}"))), |_, ctx, payload| {
        if let Some(Evt(data)) = payload.downcast_ref::<Evt>() {
          ctx.sender().tell(data.clone(), ctx.self_ref());
        }
        Ok(())
      })?;
    }
    Ok(())
  }

  fn on_persist_failure(&mut self, ctx: &mut CommandContext<'_, '_, Self>, _: &ActorError, event: &Message, _: u64) {
    if let Some(Evt(data)) = event.downcast_ref::<Evt>() {
      ctx.sender().tell(format!("Failure: {data}"), ctx.self_ref());
    }
  }
}

/// Mirrors `EventSourcedActorFailureSpec.FailingRecovery`
/// (`EventSourcedActorFailureSpec.scala:112-125`).
struct FailingRecovery {
  name: String,
  events: Vec<String>,
}

impl FailingRecovery {
  fn props(name: &str) -> Props {
    let name = name.to_owned();
    EventsourcedActor::props(move || Self { name: name.clone(), events: Vec::new() })
  }
}

impl PersistentActorBehavior for FailingRecovery {
  fn persistence_id(&self) -> &str {
    &self.name
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Outcome {
    if let RecoveryEvent::Event(repr) = event {
      if repr.payload.downcast_ref::<Evt>().is_some_and(|evt| evt.0 == "bad") {
        return Err(SimulatedException("Simulated exception from receiveRecover".into()).into());
      }
      update_state(&mut self.events, &repr.payload);
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    if message.is::<GetState>() {
      ctx.sender().tell(self.events.clone(), ctx.self_ref());
    } else if let Some(Cmd(data)) = message.downcast_ref::<Cmd>() {
      ctx.persist(Message::new(Evt(data.clone())), |this, _, payload| {
        update_state(&mut this.events, &payload);
        Ok(())
      })?;
    }
    Ok(())
  }
}

/// Mirrors `EventSourcedActorFailureSpec.ThrowingActor1`
/// (`EventSourcedActorFailureSpec.scala:127-134`).
struct ThrowingActor1 {
  name: String,
  events: Vec<String>,
}

impl ThrowingActor1 {
  fn props(name: &str) -> Props {
    let name = name.to_owned();
    EventsourcedActor::props(move || Self { name: name.clone(), events: Vec::new() })
  }
}

impl PersistentActorBehavior for ThrowingActor1 {
  fn persistence_id(&self) -> &str {
    &self.name
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Outcome {
    if let RecoveryEvent::Event(repr) = event {
      update_state(&mut self.events, &repr.payload);
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    if message.is::<GetState>() {
      ctx.sender().tell(self.events.clone(), ctx.self_ref());
    } else if let Some(Cmd(data)) = message.downcast_ref::<Cmd>() {
      let data = data.clone();
      ctx.persist(Message::new(Evt(data.clone())), |this, _, payload| {
        update_state(&mut this.events, &payload);
        Ok(())
      })?;
      if data == "err" {
        return Err(SimulatedException("Simulated exception 1".into()).into());
      }
    }
    Ok(())
  }
}

/// Mirrors `EventSourcedActorFailureSpec.ThrowingActor2`
/// (`EventSourcedActorFailureSpec.scala:136-146`).
struct ThrowingActor2 {
  name: String,
  events: Vec<String>,
}

impl ThrowingActor2 {
  fn props(name: &str) -> Props {
    let name = name.to_owned();
    EventsourcedActor::props(move || Self { name: name.clone(), events: Vec::new() })
  }
}

impl PersistentActorBehavior for ThrowingActor2 {
  fn persistence_id(&self) -> &str {
    &self.name
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Outcome {
    if let RecoveryEvent::Event(repr) = event {
      update_state(&mut self.events, &repr.payload);
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Outcome {
    if message.is::<GetState>() {
      ctx.sender().tell(self.events.clone(), ctx.self_ref());
    } else if let Some(Cmd(data)) = message.downcast_ref::<Cmd>() {
      let data = data.clone();
      ctx.persist(Message::new(Evt(data.clone())), move |this, _, payload| {
        if data == "err" {
          return Err(SimulatedException("Simulated exception 1".into()).into());
        }
        update_state(&mut this.events, &payload);
        Ok(())
      })?;
    }
    Ok(())
  }
}

fn spawn_under(spec: &mut FraktorSpec, supervisor_props: Props, child_props: Props, probe: &mut TestProbe) -> ActorRef {
  let supervisor = spec.system_mut().actor_of(supervisor_props);
  supervisor.tell(child_props, probe.ref_handle());
  probe.expect_msg_type_within::<ActorRef>(single_expect())
}

fn list(items: &[&str]) -> Vec<String> {
  items.iter().map(|s| (*s).to_owned()).collect()
}

// EventSourcedActorFailureSpec: "stop if recovery from persisted events fail" (lines 174-185)
#[test]
fn stops_if_recovery_from_persisted_events_fails() {
  let mut spec = failure_spec("EventSourcedActorFailureSpec-1");
  let mut probe = TestProbe::new(spec.system_mut());
  let name = "p-1";

  let persistent_actor = spec.system_mut().actor_of(Behavior1PersistentActor::props(name));
  persistent_actor.tell(Cmd::new("corrupt"), probe.ref_handle());
  persistent_actor.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["corrupt-1", "corrupt-2"]));

  let ref_handle = spawn_under(
    &mut spec,
    Supervisor::restarting(probe.ref_handle()),
    Behavior1PersistentActor::props(name),
    &mut probe,
  );
  probe.watch(&ref_handle);
  probe.expect_terminated(&ref_handle, single_expect());
}

// EventSourcedActorFailureSpec: "call onRecoveryFailure when recovery from persisted events fails" (lines 186-204)
#[test]
fn calls_on_recovery_failure_when_recovery_from_persisted_events_fails() {
  let mut spec = failure_spec("EventSourcedActorFailureSpec-2");
  let mut probe = TestProbe::new(spec.system_mut());
  let name = "p-2";

  let persistent_actor = spec.system_mut().actor_of(OnRecoveryFailurePersistentActor::props(name, probe.ref_handle()));
  persistent_actor.tell(Cmd::new("corrupt"), probe.ref_handle());
  persistent_actor.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["corrupt"]));

  let mut fail_probe = TestProbe::new(spec.system_mut());
  let ref_handle = spawn_under(
    &mut spec,
    Supervisor::restarting(probe.ref_handle()),
    OnRecoveryFailurePersistentActor::props(name, fail_probe.ref_handle()),
    &mut probe,
  );
  expect(&mut fail_probe, &"recovery-failure:blahonga 1 1".to_owned());
  probe.watch(&ref_handle);
  probe.expect_terminated(&ref_handle, single_expect());
}

// EventSourcedActorFailureSpec: "call onPersistFailure and stop when persist fails" (lines 205-212)
#[test]
fn calls_on_persist_failure_and_stops_when_persist_fails() {
  let mut spec = failure_spec("EventSourcedActorFailureSpec-3");
  let mut probe = TestProbe::new(spec.system_mut());
  let name = "p-3";

  let persistent_actor = spawn_under(
    &mut spec,
    Supervisor::restarting(probe.ref_handle()),
    Behavior1PersistentActor::props(name),
    &mut probe,
  );
  probe.watch(&persistent_actor);
  persistent_actor.tell(Cmd::new("wrong"), probe.ref_handle());
  expect(&mut probe, &"Failure: wrong-1".to_owned());
  probe.expect_terminated(&persistent_actor, single_expect());
}

// EventSourcedActorFailureSpec: "call onPersistFailure and stop if persistAsync fails" (lines 213-225)
#[test]
fn calls_on_persist_failure_and_stops_if_persist_async_fails() {
  let mut spec = failure_spec("EventSourcedActorFailureSpec-4");
  let mut probe = TestProbe::new(spec.system_mut());
  let name = "p-4";

  let persistent_actor = spawn_under(
    &mut spec,
    Supervisor::restarting(probe.ref_handle()),
    AsyncPersistPersistentActor::props(name),
    &mut probe,
  );
  persistent_actor.tell(Cmd::new("a"), probe.ref_handle());
  probe.watch(&persistent_actor);
  expect(&mut probe, &"a".to_owned());
  expect(&mut probe, &"a-1".to_owned());
  persistent_actor.tell(Cmd::new("wrong"), probe.ref_handle());
  expect(&mut probe, &"wrong".to_owned());
  expect(&mut probe, &"Failure: wrong-2".to_owned());
  probe.expect_terminated(&persistent_actor, single_expect());
}

// EventSourcedActorFailureSpec: "call onPersistRejected and continue if persist rejected" (lines 226-237)
#[test]
fn calls_on_persist_rejected_and_continues_if_persist_rejected() {
  let mut spec = failure_spec("EventSourcedActorFailureSpec-5");
  let mut probe = TestProbe::new(spec.system_mut());
  let name = "p-5";

  let persistent_actor = spawn_under(
    &mut spec,
    Supervisor::restarting(probe.ref_handle()),
    Behavior1PersistentActor::props(name),
    &mut probe,
  );
  persistent_actor.tell(Cmd::new("not serializable"), probe.ref_handle());
  expect(&mut probe, &"Rejected: not serializable-1".to_owned());
  expect(&mut probe, &"Rejected: not serializable-2".to_owned());

  persistent_actor.tell(Cmd::new("a"), probe.ref_handle());
  persistent_actor.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["a-1", "a-2"]));
}

// EventSourcedActorFailureSpec: "stop if receiveRecover fails" (lines 238-246)
#[test]
fn stops_if_receive_recover_fails() {
  let mut spec = failure_spec("EventSourcedActorFailureSpec-6");
  let mut probe = TestProbe::new(spec.system_mut());
  let name = "p-6";

  let persistent_actor = spec.system_mut().actor_of(FailingRecovery::props(name));
  for item in ["a", "b", "bad", "c"] {
    persistent_actor.tell(Cmd::new(item), probe.ref_handle());
  }
  persistent_actor.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["a", "b", "bad", "c"]));

  let ref_handle =
    spawn_under(&mut spec, Supervisor::restarting(probe.ref_handle()), FailingRecovery::props(name), &mut probe);
  probe.watch(&ref_handle);
  probe.expect_terminated(&ref_handle, single_expect());
}

// EventSourcedActorFailureSpec: "support resume when persist followed by exception" (lines 248-259)
#[test]
fn supports_resume_when_persist_followed_by_exception() {
  let mut spec = failure_spec("EventSourcedActorFailureSpec-7");
  let mut probe = TestProbe::new(spec.system_mut());
  let name = "p-7";

  let persistent_actor =
    spawn_under(&mut spec, Supervisor::resuming(probe.ref_handle()), ThrowingActor1::props(name), &mut probe);
  persistent_actor.tell(Cmd::new("a"), probe.ref_handle());
  persistent_actor.tell(Cmd::new("err"), probe.ref_handle());
  persistent_actor.tell(Cmd::new("b"), probe.ref_handle());
  let _ = probe.expect_msg_type_within::<SimulatedException>(single_expect());
  persistent_actor.tell(Cmd::new("c"), probe.ref_handle());
  persistent_actor.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["a", "err", "b", "c"]));
}

// EventSourcedActorFailureSpec: "support restart when persist followed by exception" (lines 261-272)
#[test]
fn supports_restart_when_persist_followed_by_exception() {
  let mut spec = failure_spec("EventSourcedActorFailureSpec-8");
  let mut probe = TestProbe::new(spec.system_mut());
  let name = "p-8";

  let persistent_actor =
    spawn_under(&mut spec, Supervisor::restarting(probe.ref_handle()), ThrowingActor1::props(name), &mut probe);
  persistent_actor.tell(Cmd::new("a"), probe.ref_handle());
  persistent_actor.tell(Cmd::new("err"), probe.ref_handle());
  persistent_actor.tell(Cmd::new("b"), probe.ref_handle());
  let _ = probe.expect_msg_type_within::<SimulatedException>(single_expect());
  persistent_actor.tell(Cmd::new("c"), probe.ref_handle());
  persistent_actor.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["a", "err", "b", "c"]));
}

// EventSourcedActorFailureSpec: "support resume when persist handler throws exception" (lines 274-286)
#[test]
fn supports_resume_when_persist_handler_throws_exception() {
  let mut spec = failure_spec("EventSourcedActorFailureSpec-9");
  let mut probe = TestProbe::new(spec.system_mut());
  let name = "p-9";

  let persistent_actor =
    spawn_under(&mut spec, Supervisor::resuming(probe.ref_handle()), ThrowingActor2::props(name), &mut probe);
  persistent_actor.tell(Cmd::new("a"), probe.ref_handle());
  persistent_actor.tell(Cmd::new("b"), probe.ref_handle());
  persistent_actor.tell(Cmd::new("err"), probe.ref_handle());
  persistent_actor.tell(Cmd::new("c"), probe.ref_handle());
  let _ = probe.expect_msg_type_within::<SimulatedException>(single_expect());
  persistent_actor.tell(Cmd::new("d"), probe.ref_handle());
  persistent_actor.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["a", "b", "c", "d"]));
}

// EventSourcedActorFailureSpec: "support restart when persist handler throws exception" (lines 288-301)
#[test]
fn supports_restart_when_persist_handler_throws_exception() {
  let mut spec = failure_spec("EventSourcedActorFailureSpec-10");
  let mut probe = TestProbe::new(spec.system_mut());
  let name = "p-10";

  let persistent_actor =
    spawn_under(&mut spec, Supervisor::restarting(probe.ref_handle()), ThrowingActor2::props(name), &mut probe);
  persistent_actor.tell(Cmd::new("a"), probe.ref_handle());
  persistent_actor.tell(Cmd::new("b"), probe.ref_handle());
  persistent_actor.tell(Cmd::new("err"), probe.ref_handle());
  persistent_actor.tell(Cmd::new("c"), probe.ref_handle());
  let _ = probe.expect_msg_type_within::<SimulatedException>(single_expect());
  persistent_actor.tell(Cmd::new("d"), probe.ref_handle());
  persistent_actor.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["a", "b", "err", "c", "d"]));
}

// EventSourcedActorFailureSpec: "detect overlapping writers during replay" (lines 303-328)
#[test]
fn detects_overlapping_writers_during_replay() {
  let mut spec = failure_spec("EventSourcedActorFailureSpec-11");
  let mut probe = TestProbe::new(spec.system_mut());
  let name = "p-11";

  let p1 = spec.system_mut().actor_of(Behavior1PersistentActor::props(name));
  p1.tell(Cmd::new("a"), probe.ref_handle());
  p1.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["a-1", "a-2"]));

  let p2 = spec.system_mut().actor_of(Behavior1PersistentActor::props(name));
  p2.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["a-1", "a-2"]));

  p1.tell(Cmd::new("b"), probe.ref_handle());
  p1.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["a-1", "a-2", "b-1", "b-2"]));

  p2.tell(Cmd::new("c"), probe.ref_handle());
  p2.tell(GetState, probe.ref_handle());
  expect(&mut probe, &list(&["a-1", "a-2", "c-1", "c-2"]));

  let filter = EventFilter::warning().start("Invalid replayed event").with_occurrences(2);
  spec.intercept(&filter, |spec| {
    let p3 = spec.system_mut().actor_of(Behavior1PersistentActor::props(name));
    p3.tell(GetState, probe.ref_handle());
    expect(&mut probe, &list(&["a-1", "a-2", "c-1", "c-2"]));
  });
}
