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

//! The persistent actor of `InmemJournalSpec.scala:31-42`, its events, and what the journal publishes.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError},
  event::EventClass,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::PersistenceSetup,
  journal::inmem::{InmemJournal, InmemJournalOperation},
};
use fraktor_testkit::fraktorspec::FraktorSpec;

pub(crate) struct Cmd(pub(crate) &'static str);
/// Why a write failed as a whole, after which the persistent actor stops.
#[derive(Clone, Debug)]
pub(crate) struct Failed(pub(crate) String);
/// Persists all of the events in one atomic write.
pub(crate) struct PersistAll(pub(crate) Vec<Message>);
pub(crate) struct Delete(pub(crate) u64);

#[derive(Debug, PartialEq)]
pub(crate) struct Evt(pub(crate) String);

/// An event that can be written and not read back.
pub(crate) const UNREADABLE: &str = "unreadable";

/// An event without a serializer, which also cannot be copied.
#[derive(Debug)]
pub(crate) struct Unregistered;

struct EvtSerializer;

impl Serializer for EvtSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(7_001)
  }

  fn class_name(&self) -> &str {
    "InmemJournalSpec.EvtSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let event: &Evt = message.downcast_ref().expect("an event of this specification");
    Ok(event.0.clone().into_bytes())
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let text = String::from_utf8(bytes.to_vec()).expect("the text of an event");
    if text == UNREADABLE {
      return Err(SerializationError::new(SerializationErrorKind::NotSerializable, text));
    }
    Ok(Message::new(Evt(text)))
  }
}

struct TestPersistentActor {
  name: &'static str,
  failures: ActorRef,
}

impl PersistentActorBehavior for TestPersistentActor {
  fn persistence_id(&self) -> &str {
    self.name
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(
    &mut self,
    context: &mut CommandContext<'_, '_, Self>,
    message: Message,
  ) -> Result<(), ActorError> {
    if let Some(Cmd(text)) = message.downcast_ref() {
      context.persist(Message::new(Evt((*text).into())), |_, _, _| Ok(()))?;
    } else if let Some(PersistAll(events)) = message.downcast_ref() {
      context.persist_all(events.clone(), |_, _, _| Ok(()))?;
    } else if let Some(Delete(to_sequence_nr)) = message.downcast_ref() {
      context.delete_messages(*to_sequence_nr);
    }
    Ok(())
  }

  fn on_persist_failure(&mut self, _: &mut CommandContext<'_, '_, Self>, cause: &ActorError, _: &Message, _: u64) {
    self.failures.tell(Failed(cause.to_string()), self.failures.no_sender());
  }
}

/// A system with the in-memory journal, whose test actor sees what the journal publishes.
pub(crate) fn inmem_spec(persistence: PersistenceSetup) -> FraktorSpec {
  let serialization = SerializationSetup::new(|setup| {
    let events = setup.types().register::<Evt>("InmemJournalSpec.Evt");
    vec![SerializerDetails::new("evt", Arc::new(EvtSerializer), vec![events])]
  });
  let setup = ActorSystemSetup::empty()
    .with_setup(persistence.with_default_journal(InmemJournal::PLUGIN_ID))
    .with_setup(serialization);
  let spec = FraktorSpec::with_setup("InmemJournalSpec", setup);
  let operations = EventClass::of::<InmemJournalOperation>();
  assert!(spec.system().event_stream().subscribe(Some(spec.test_actor()), operations));
  spec
}

pub(crate) fn persistent_actor(spec: &mut FraktorSpec, name: &'static str) -> ActorRef {
  let failures = spec.test_actor();
  spec.system_mut().actor_of(EventsourcedActor::props(move || TestPersistentActor { name, failures: failures.clone() }))
}

pub(crate) fn expect_write(spec: &mut FraktorSpec, event: &str, id: &str, number: u64) {
  let InmemJournalOperation::Write { event: written, tags, persistence_id, sequence_nr } = spec.expect_msg_type()
  else {
    panic!("the journal publishes the write of {event}");
  };
  assert_eq!(written.downcast_ref(), Some(&Evt(event.into())));
  assert_eq!((&*persistence_id, sequence_nr, tags), (id, number, Vec::new()));
}

pub(crate) fn expect_delete(spec: &mut FraktorSpec, id: &str, to: u64) {
  let InmemJournalOperation::Delete { persistence_id, to_sequence_nr } = spec.expect_msg_type() else {
    panic!("the journal publishes the deletion up to {to}");
  };
  assert_eq!((&*persistence_id, to_sequence_nr), (id, to));
}
