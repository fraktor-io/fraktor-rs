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

//! A persistent actor recovers a snapshot and an event through a serializer that asks for the type name (#3346).
//!
//! `Serializer.scala:98-101`, `SerializedEventStorageImpl.scala:61`, `SerializedSnapshotStorageImpl.scala:40`,
//! and the serializer of `SnapshotSerializationSpec.scala:39-60`.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  snapshot::protocol::SaveSnapshotSuccess,
};
use fraktor_persistence_testkit::kit::{PersistenceTestKitPlugin, SnapshotMeta, SnapshotTestKit};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

const TYPE_NAME: &str = "example.Stored";

#[derive(Clone, Debug, PartialEq)]
struct Stored(u8);

struct ByTypeName;

fn refused() -> SerializationError {
  SerializationError::new(SerializationErrorKind::NotSerializable, "no stored value with its type")
}

impl Serializer for ByTypeName {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(5_177)
  }

  fn class_name(&self) -> &str {
    "example.ByTypeName"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    message.downcast_ref::<Stored>().map(|stored| vec![stored.0]).ok_or_else(refused)
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    match (manifest.map(SerializableType::name), bytes) {
      | (Some(TYPE_NAME), [value]) => Ok(Message::new(Stored(*value))),
      | _ => Err(refused()),
    }
  }
}

struct Persist(u8);
struct Save(u8);

/// Tells `probe` what it recovers and what it stored.
struct Reporting {
  probe: ActorRef,
}

impl Reporting {
  fn report(&self, line: String) {
    self.probe.tell(line, self.probe.no_sender());
  }
}

impl PersistentActorBehavior for Reporting {
  fn persistence_id(&self) -> &str {
    "p"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Result<(), ActorError> {
    self.report(match event {
      | RecoveryEvent::SnapshotOffer(offer) => format!("snapshot {:?}", offer.snapshot.downcast_ref::<Stored>()),
      | RecoveryEvent::Event(event) => format!("event {:?}", event.payload.downcast_ref::<Stored>()),
      | RecoveryEvent::RecoveryCompleted => "recovered".into(),
    });
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(Persist(value)) = message.downcast_ref() {
      ctx.persist(Message::new(Stored(*value)), |actor, _, _| {
        actor.report("persisted".into());
        Ok(())
      })?;
    } else if let Some(Save(value)) = message.downcast_ref() {
      ctx.save_snapshot(Message::new(Stored(*value)));
    } else if message.is::<SaveSnapshotSuccess>() {
      self.report("saved".into());
    }
    Ok(())
  }
}

fn spec() -> FraktorSpec {
  let serialization = SerializationSetup::new(|cx| {
    let stored = cx.types().register::<Stored>(TYPE_NAME);
    vec![SerializerDetails::new("by-type-name", Arc::new(ByTypeName), vec![stored])]
  });
  let setup =
    ActorSystemSetup::empty().with_setup(serialization).with_setup(PersistenceTestKitPlugin::persistence_setup());
  FraktorSpec::with_setup("SerializerManifestSpec", setup)
}

fn spawn(spec: &mut FraktorSpec, probe: &TestProbe) -> ActorRef {
  let probe = probe.ref_handle();
  spec.system_mut().actor_of(EventsourcedActor::props(move || Reporting { probe: probe.clone() }))
}

fn expect(probe: &mut TestProbe, lines: &[&str]) {
  for line in lines {
    assert_eq!(probe.expect_msg_type::<String>(), *line);
  }
}

#[test]
fn an_actor_recovers_its_snapshot_and_event_by_type_name() {
  let mut spec = spec();
  let mut probe = TestProbe::new(spec.system_mut());
  let first = spawn(&mut spec, &probe);
  expect(&mut probe, &["recovered"]);
  first.tell(Persist(1), first.no_sender());
  expect(&mut probe, &["persisted"]);
  first.tell(Save(2), first.no_sender());
  expect(&mut probe, &["saved"]);
  first.tell(Persist(3), first.no_sender());
  expect(&mut probe, &["persisted"]);

  spawn(&mut spec, &probe);
  expect(&mut probe, &["snapshot Some(Stored(2))", "event Some(Stored(3))", "recovered"]);
}

#[test]
fn a_preloaded_snapshot_is_recovered_by_type_name() {
  let mut spec = spec();
  let mut kit = SnapshotTestKit::new(spec.system()).expect("snapshot testkit");
  kit.persist_for_recovery("p", vec![(SnapshotMeta::new(1, 1), Message::new(Stored(4)))]);

  let mut probe = TestProbe::new(spec.system_mut());
  spawn(&mut spec, &probe);
  expect(&mut probe, &["snapshot Some(Stored(4))", "recovered"]);
}
