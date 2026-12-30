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

//! `persistence/src/test/scala/org/apache/pekko/persistence/OptimizedRecoverySpec.scala`.

use std::{
  future::{ready, Ready},
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  message::Message,
};
use fraktor_persistence_domain::event_sourcing::Recovery;
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::PluginSettings,
  snapshot::{protocol::SaveSnapshotSuccess, SnapshotStore},
};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::fixture::{expect, inmem_setup, single_expect, spec, GetState};

const SNAPSHOT_STORE: &str = "pekko.persistence.snapshot-store.local";

/// The snapshots of the spec. It saves one and deletes none.
#[derive(Clone, Default)]
struct Snapshots(Arc<Mutex<Vec<SnapshotRecord>>>);

impl SnapshotStorePort for Snapshots {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    let snapshots = self.0.lock().expect("snapshots");
    let selected = snapshots.iter().filter(|snapshot| {
      snapshot.persistence_id == persistence_id && criteria.matches(snapshot.sequence_nr, snapshot.timestamp_millis)
    });
    ready(Ok(selected.max_by_key(|snapshot| snapshot.sequence_nr).cloned()))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    self.0.lock().expect("snapshots").push(snapshot);
    ready(Ok(()))
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

/// What the actor tells the test.
#[derive(Clone, Debug, PartialEq)]
enum Told {
  SnapshotOffer(String),
  Saved(String, u64),
  RecoveryCompleted,
  PersistFromRecoveryCompleted,
  State(String),
}

struct TakeSnapshot;

struct Save(&'static str);

/// The event `PersistFromRecoveryCompleted`. The journal serializes each event, which works for a text without a
/// binding; the text of `Saved` is `s@seqNr`.
const PERSIST_FROM_RECOVERY_COMPLETED: &str = "PersistFromRecoveryCompleted";

fn saved(event: &Message) -> Option<(String, u64)> {
  let (s, sequence_nr) = event.downcast_ref::<String>()?.split_once('@')?;
  Some((s.to_owned(), sequence_nr.parse().expect("a sequence number")))
}

struct TestPersistentActor {
  name: &'static str,
  recovery: Recovery,
  probe: ActorRef,
  state: String,
}

impl TestPersistentActor {
  fn update(&mut self, sender: ActorRef, event: &Message) {
    if let Some((s, sequence_nr)) = saved(event) {
      self.state += &s;
      self.probe.tell(Told::Saved(s, sequence_nr), sender);
    }
  }
}

impl PersistentActorBehavior for TestPersistentActor {
  fn persistence_id(&self) -> &str {
    self.name
  }

  fn recovery(&self) -> Recovery {
    self.recovery
  }

  fn receive_command(
    &mut self,
    context: &mut CommandContext<'_, '_, Self>,
    message: Message,
  ) -> Result<(), ActorError> {
    let self_ref = context.self_ref();
    if message.is::<TakeSnapshot>() {
      context.save_snapshot(Message::new(self.state.clone()));
    } else if let Some(success) = message.downcast_ref::<SaveSnapshotSuccess>() {
      self.probe.tell(success.clone(), self_ref);
    } else if message.is::<GetState>() {
      self.probe.tell(Told::State(self.state.clone()), self_ref);
    } else if let Some(Save(s)) = message.downcast_ref::<Save>() {
      let event = Message::new(format!("{s}@{}", context.last_sequence_nr() + 1));
      context.persist(event, |this, context, event| {
        this.update(context.self_ref(), &event);
        Ok(())
      })?;
    }
    Ok(())
  }

  fn receive_recover(
    &mut self,
    context: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::SnapshotOffer(offer) => {
        self.state.clone_from(offer.snapshot.downcast_ref::<String>().expect("a state"));
        self.probe.tell(Told::SnapshotOffer(self.state.clone()), context.self_ref());
      },
      | RecoveryEvent::Event(event) => self.update(context.self_ref(), &event.payload),
      | RecoveryEvent::RecoveryCompleted => {
        assert!(!context.recovery_running(), "expected !recoveryRunning in RecoveryCompleted");
        self.probe.tell(Told::RecoveryCompleted, context.self_ref());
        // Verify that persist can be used here.
        context.persist(Message::new(PERSIST_FROM_RECOVERY_COMPLETED.to_string()), |this, context, _| {
          this.probe.tell(Told::PersistFromRecoveryCompleted, context.self_ref());
          Ok(())
        })?;
      },
    }
    Ok(())
  }
}

fn start(spec: &mut FraktorSpec, name: &'static str, recovery: Recovery, probe: &TestProbe) -> ActorRef {
  let probe = probe.ref_handle();
  let create = move || TestPersistentActor { name, recovery, probe: probe.clone(), state: String::new() };
  spec.system_mut().actor_of(EventsourcedActor::props(create))
}

fn set_up(spec: &mut FraktorSpec, persistence_id: &'static str, probe: &mut TestProbe) {
  let actor = start(spec, persistence_id, Recovery::Default, probe);
  expect(probe, &Told::RecoveryCompleted);
  expect(probe, &Told::PersistFromRecoveryCompleted);
  probe.send(&actor, Save("a"));
  probe.send(&actor, Save("b"));
  expect(probe, &Told::Saved("a".into(), 2));
  expect(probe, &Told::Saved("b".into(), 3));
  probe.send(&actor, TakeSnapshot);
  probe.expect_msg_type_within::<SaveSnapshotSuccess>(single_expect());
  probe.send(&actor, Save("c"));
  expect(probe, &Told::Saved("c".into(), 4));
  probe.send(&actor, GetState);
  expect(probe, &Told::State("abc".into()));
}

// Optimized recovery of persistent actor must:
// get RecoveryCompleted but no SnapshotOffer and events when Recovery.none
#[test]
fn get_recovery_completed_but_no_snapshot_offer_and_events_when_recovery_is_none() {
  let snapshots = Snapshots::default();
  let store = PluginSettings::new(move |_, _| {
    let snapshots = snapshots.clone();
    Ok(SnapshotStore::props(move || snapshots.clone()))
  });
  let setup = inmem_setup().with_plugin(SNAPSHOT_STORE, store).with_default_snapshot_store(SNAPSHOT_STORE);
  let mut spec = spec("OptimizedRecoverySpec", setup);
  let mut probe = TestProbe::new(spec.system_mut());
  set_up(&mut spec, "p1", &mut probe);

  let actor = start(&mut spec, "p1", Recovery::None, &probe);
  expect(&mut probe, &Told::RecoveryCompleted);
  expect(&mut probe, &Told::PersistFromRecoveryCompleted);

  // The highest sequence number is used: PersistFromRecoveryCompleted is 5.
  probe.send(&actor, Save("d"));
  expect(&mut probe, &Told::Saved("d".into(), 6));
  probe.send(&actor, GetState);
  expect(&mut probe, &Told::State("d".into()));
}
