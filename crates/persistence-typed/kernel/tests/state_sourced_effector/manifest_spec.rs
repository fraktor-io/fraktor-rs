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

//! The manifest of a stored state, for a serializer that wants the name of the type.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_persistence_typed_kernel::{state::StateSourcedEffectorConfig, SnapshotAdapter};

use super::{
  account::{store, Fixture},
  held_store::Total,
};

const NAME: &str = "example.StoredTotal";

struct StoredTotal(u64);

struct AsStoredTotal;

impl SnapshotAdapter<Total> for AsStoredTotal {
  fn adapt_to_journal(&self, state: &Total) -> Message {
    Message::new(StoredTotal(state.0))
  }

  fn adapt_from_journal(&self, payload: &Message) -> Result<Total, ActorError> {
    payload
      .downcast_ref::<StoredTotal>()
      .map(|total| Total::new(total.0))
      .ok_or_else(|| ActorError::message("not a stored total"))
  }
}

/// Reads bytes only together with the type that wrote them, and notes the name of that type.
#[derive(Clone, Default)]
struct ByType(Arc<Mutex<Vec<String>>>);

impl Serializer for ByType {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9_480)
  }

  fn class_name(&self) -> &str {
    "example.ByType"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    message.downcast_ref::<StoredTotal>().map(|total| total.0.to_be_bytes().to_vec()).ok_or_else(refused)
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    manifest: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let name = manifest.ok_or_else(refused)?.name();
    self.0.lock().unwrap().push(name.into());
    Ok(Message::new(StoredTotal(u64::from_be_bytes(bytes.try_into().map_err(|_| refused())?))))
  }
}

fn refused() -> SerializationError {
  SerializationError::new(SerializationErrorKind::NotSerializable, "no stored total with its type")
}

/// Pekko names the type for such a serializer (`Serializer.scala:98-101`).
#[test]
fn a_state_is_stored_with_the_name_of_its_type_and_read_back_by_it() {
  let serializer = ByType::default();
  let bound = serializer.clone();
  let setup = SerializationSetup::new(move |cx| {
    let stored = cx.types().register::<StoredTotal>(NAME);
    vec![SerializerDetails::new("by-type", Arc::new(bound.clone()), vec![stored])]
  });
  let fixture = Fixture::with_setup(setup);
  let config = || {
    let log = fixture.log.clone();
    StateSourcedEffectorConfig::new("a", || Total::new(0), Arc::new(fixture.store.clone()), AsStoredTotal)
      .with_signal_handler(move |total: &Total, _| {
        log.note(format!("signal sees {}", total.0));
        Ok(true)
      })
  };
  let first = fixture.spawn(config());
  fixture.answer();
  fixture.send(&first, store(5));
  fixture.answer();
  let (record, _) = fixture.store.stored("a");
  let record = record.expect("a record");
  assert_eq!((record.serializer_id, record.manifest.as_str()), (9_480, NAME));
  fixture.kit.stop(&first);
  fixture.log.take();

  fixture.spawn(config());
  fixture.answer();
  assert_eq!(fixture.log.take(), ["signal sees 5", "ready with 5"]);
  assert_eq!(*serializer.0.lock().unwrap(), [NAME]);
}
