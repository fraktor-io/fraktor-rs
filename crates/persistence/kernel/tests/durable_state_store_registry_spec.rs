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

//! What a handle of the durable state store registry does with failures.
//!
//! The lookups, and what a store keeps, are replayed from
//! `durable_state_store_registry_contract.qnt`.

use std::{
  future::{ready, Ready},
  sync::{Arc, Mutex},
  task::Waker,
};

use fraktor_actor_kernel::kernel::{actor::setup::ActorSystemSetup, message::Message, sync::Arc as KernelArc};
use fraktor_persistence_domain::DurableStateRevision;
use fraktor_persistence_kernel::{
  drive,
  durable_state::{DurableStateObjectError, DurableStateStore},
  extension::{
    DurableStateStoreRegistry, DurableStateStoreRegistryExtension, DurableStateStoreSettings, PersistenceSetup,
  },
};
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  PortFuture,
};
use fraktor_testkit::fraktorspec::FraktorSpec;

const PATH: &str = "test.state";

/// Has a record that no serializer reads, refuses every write, and counts the writes.
#[derive(Clone, Default)]
struct Unusable {
  writes: Arc<Mutex<u64>>,
}

impl Unusable {
  fn refuse(&self) -> Result<(), DurableStateError> {
    *self.writes.lock().unwrap() += 1;
    Err(DurableStateError::RevisionConflict { expected: 8, actual: 7 })
  }
}

impl DurableStateStorePort for Unusable {
  type DeleteFuture<'a> = Ready<Result<(), DurableStateError>>;
  type GetFuture<'a> = Ready<Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = Ready<Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, persistence_id: &'a str) -> Self::GetFuture<'a> {
    let record = DurableStateRecord {
      persistence_id: persistence_id.into(),
      revision: 7,
      payload: Vec::new(),
      serializer_id: 4711,
      manifest: "gone".into(),
      tag: String::new(),
      timestamp_millis: 0,
    };
    ready(Ok((Some(record), 7)))
  }

  fn upsert_object(&self, _: DurableStateRecord) -> Self::UpsertFuture<'_> {
    ready(self.refuse())
  }

  fn delete_object<'a>(&'a self, _: &'a str, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(self.refuse())
  }
}

/// A type without a serializer.
struct Unserializable;

fn done<T>(call: impl PortFuture<Output = T>) -> T {
  drive(call, Waker::noop(), || Err("the store answers at once")).expect("an answer")
}

fn system_with(store: &Unusable) -> (FraktorSpec, KernelArc<DurableStateStore>) {
  let store = store.clone();
  let setup = PersistenceSetup::new()
    .with_durable_state_store(PATH, DurableStateStoreSettings::new(move |_, _| Ok(store.clone())));
  assert!(setup.durable_state_store(PATH).is_some() && setup.durable_state_store("other").is_none());
  let spec = FraktorSpec::with_setup("StoreRegistrySpec", ActorSystemSetup::empty().with_setup(setup));
  let registry = DurableStateStoreRegistry::get(&spec.system().downgrade()).expect("the registry");
  let handle = registry.durable_state_store_for(PATH).expect("the store");
  (spec, handle)
}

fn upsert(handle: &DurableStateStore, value: Message) -> Result<(), DurableStateObjectError> {
  done(handle.upsert_object("cart".into(), DurableStateRevision::new(8), value, String::new(), 0))
}

#[test]
fn a_value_without_a_serializer_does_not_reach_the_store() {
  let store = Unusable::default();
  let (_spec, handle) = system_with(&store);
  let error = upsert(&handle, Message::new(Unserializable)).unwrap_err();
  assert!(matches!(error, DurableStateObjectError::Serialization(_)), "{error}");
  assert!(!error.is_revision_conflict());
  assert_eq!(*store.writes.lock().unwrap(), 0);
}

#[test]
fn a_record_that_no_serializer_reads_fails_the_read() {
  let (_spec, handle) = system_with(&Unusable::default());
  let error = done(handle.get_object("cart")).unwrap_err();
  assert!(matches!(error, DurableStateObjectError::Serialization(_)), "{error}");
  assert!(error.to_string().contains("4711"), "{error}");
}

#[test]
fn a_refusal_of_the_store_keeps_its_type_and_its_text() {
  let store = Unusable::default();
  let (_spec, handle) = system_with(&store);
  let refused = DurableStateError::RevisionConflict { expected: 8, actual: 7 };
  let written = upsert(&handle, Message::new("text".to_owned())).unwrap_err();
  let deleted = done(handle.delete_object("cart", DurableStateRevision::new(8))).unwrap_err();
  for error in [written, deleted] {
    assert!(error.is_revision_conflict());
    assert_eq!(error.to_string(), refused.to_string());
    let raised = error.into_actor_error();
    assert_eq!(raised.downcast_ref::<DurableStateError>(), Some(&refused));
  }
  assert_eq!(*store.writes.lock().unwrap(), 2);
}

#[test]
fn a_system_has_one_registry() {
  let (spec, handle) = system_with(&Unusable::default());
  let registry = spec.system().extension(&DurableStateStoreRegistryExtension).expect("the registry");
  let same = DurableStateStoreRegistry::get(&spec.system().downgrade()).expect("the registry");
  assert!(KernelArc::ptr_eq(&registry, &same));
  assert!(KernelArc::ptr_eq(&registry.durable_state_store_for(PATH).expect("the store"), &handle));
}
