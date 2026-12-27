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

//! What a replay does with the record that a plugin hands over: the actor gets its text, and no copy of
//! it (`AsyncWriteJournal.scala:186-192`, `WriteJournalBase.scala:35-38`, #3166).

use std::{
  future::{ready, Ready},
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
  serialization::SerializationExtension,
};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings, ReadEventAdapter},
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    protocol::{ReplayMessages, ReplayResponse},
    AsyncWriteJournal, JournalSettings,
  },
};
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};
use fraktor_testkit::fraktorspec::FraktorSpec;

use crate::controlled_journal::repr_of;

const JOURNAL: &str = "my.journal";

/// Where the text of an event lies: its persistence id, writer, manifest and first tag.
type Places = [usize; 4];

/// Replays one record, and remembers where its text lies.
#[derive(Clone)]
struct OneRecord {
  record: JournalRecord,
  places: Arc<Mutex<Option<Places>>>,
}

impl JournalPort for OneRecord {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, _: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    panic!("no test writes")
  }

  fn replay_messages<'a>(
    &'a self,
    _: &'a str,
    _: u64,
    _: u64,
    _: u64,
    mut callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let record = self.record.clone();
    let texts = [&record.persistence_id, &record.writer_uuid, &record.adapter_manifest, &record.tags[0]];
    *self.places.lock().expect("places") = Some(texts.map(|text| text.as_ptr() as usize));
    ready(callback(record))
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    ready(Ok(1))
  }
}

/// Reads a stored event as many times as it says.
struct Repeat(usize);

impl ReadEventAdapter for Repeat {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    Ok(vec![event.clone(); self.0])
  }
}

/// Replays one event that its adapter turns into `count` ones, and returns for each whether its text
/// lies where the plugin had put it.
fn replay(count: usize) -> Vec<bool> {
  let name = format!("ReplayRecord{count}");
  let spec = FraktorSpec::with_setup(&name, ActorSystemSetup::empty());
  let serialization = spec.system().extension(&SerializationExtension).expect("the serialization");
  let mut repr = repr_of("orders", 1, Message::new(String::from("event")));
  repr.writer_uuid = "writer".into();
  repr.manifest = "manifest".into();
  repr.tags = vec!["tag".into()];
  let record = repr.to_journal_record(&serialization).expect("a record");
  drop(spec);

  let journal = OneRecord { record, places: Arc::default() };
  let plugged = journal.clone();
  let adapters = EventAdapterSettings::new()
    .with_adapter("repeat", move |_| Ok(EventAdapter::read_only(Repeat(count))))
    .with_binding("java.lang.Object", ["repeat"]);
  let plugin = PluginSettings::new(move |_, _| {
    let journal = plugged.clone();
    Ok(AsyncWriteJournal::props(move || journal.clone()))
  })
  .with_event_adapters(adapters)
  .with_journal(JournalSettings::new());
  let setup = ActorSystemSetup::empty().with_setup(PersistenceSetup::new().with_plugin(JOURNAL, plugin));
  let mut spec = FraktorSpec::with_setup(&name, setup);
  let persistence = Persistence::get(&spec.system().downgrade()).expect("the extension");
  let request = ReplayMessages {
    from_sequence_nr: 1,
    to_sequence_nr: 1,
    max: 1,
    persistence_id: "orders".into(),
    persistent_actor: spec.test_actor(),
  };
  persistence.journal_for(JOURNAL).expect("the journal").tell(request, spec.test_actor());

  let mut moved = Vec::new();
  loop {
    match spec.expect_msg_type::<ReplayResponse>() {
      | ReplayResponse::ReplayedMessage(event) => {
        let texts = [&event.persistence_id, &event.writer_uuid, &event.manifest, &event.tags[0]];
        assert_eq!(texts, ["orders", "writer", "manifest", "tag"]);
        assert_eq!(event.payload.downcast_ref::<String>().map(String::as_str), Some("event"));
        let places = texts.map(|text| text.as_ptr() as usize);
        moved.push(Some(places) == *journal.places.lock().expect("places"));
      },
      | ReplayResponse::RecoverySuccess { highest_sequence_nr } => {
        assert_eq!(highest_sequence_nr, 1);
        return moved;
      },
      | _ => panic!("the replay succeeds"),
    }
  }
}

#[test]
fn a_replayed_event_takes_the_text_of_its_record_over() {
  assert_eq!(replay(1), [true]);
}

/// Each further event needs a text of its own, as `withPayload` copies the envelope in Pekko.
#[test]
fn only_the_last_event_of_a_record_takes_its_text_over() {
  assert_eq!(replay(3), [false, false, true]);
  assert_eq!(replay(0), []);
}
