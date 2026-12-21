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

//! Reusable third-party Plugin TCK conformance suite for [`DurableStateStorePort`].

use fraktor_persistence_kernel::resolve_durable_state_store;
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  PersistencePluginId,
};

use crate::{
  memory::InMemoryPluginRegistry,
  tck::{
    driver::{drive_mode, plugin_id},
    TckMode,
  },
};

enum DurableStateTarget<S> {
  Direct(S),
  Registry { registry: Box<InMemoryPluginRegistry>, id: PersistencePluginId },
}

impl<S: DurableStateStorePort> DurableStateTarget<S> {
  fn new(mode: TckMode, store: S) -> Self {
    if !mode.uses_registry() {
      return Self::Direct(store);
    }
    let id = plugin_id("tck.durable-state");
    let mut registry = Box::new(InMemoryPluginRegistry::new());
    registry.register_durable_state_store(id.clone(), store);
    registry.set_default_durable_state_store(id.clone());
    Self::Registry { registry, id }
  }

  fn get(&mut self, mode: TckMode, pid: &str) -> Result<(Option<DurableStateRecord>, u64), DurableStateError> {
    match self {
      | Self::Direct(s) => drive_mode(mode, s.get_object(pid)),
      | Self::Registry { registry, id } => {
        let erased = resolve_durable_state_store(registry.as_mut(), Some(id)).expect("registered durable state store");
        drive_mode(mode, erased.get_object_erased(pid))
      },
    }
  }

  fn upsert(&mut self, mode: TckMode, rec: DurableStateRecord) -> Result<(), DurableStateError> {
    match self {
      | Self::Direct(s) => drive_mode(mode, s.upsert_object(rec)),
      | Self::Registry { registry, id } => {
        let erased = resolve_durable_state_store(registry.as_mut(), Some(id)).expect("registered durable state store");
        drive_mode(mode, erased.upsert_object_erased(rec))
      },
    }
  }

  fn delete(&mut self, mode: TckMode, pid: &str, rev: Option<u64>) -> Result<(), DurableStateError> {
    match self {
      | Self::Direct(s) => drive_mode(mode, s.delete_object(pid, rev)),
      | Self::Registry { registry, id } => {
        let erased = resolve_durable_state_store(registry.as_mut(), Some(id)).expect("registered durable state store");
        drive_mode(mode, erased.delete_object_erased(pid, rev))
      },
    }
  }

  fn drop_unpolled_upsert(&mut self, rec: DurableStateRecord) {
    match self {
      | Self::Direct(s) => drop(s.upsert_object(rec)),
      | Self::Registry { registry, id } => {
        let erased = resolve_durable_state_store(registry.as_mut(), Some(id)).expect("registered durable state store");
        drop(erased.upsert_object_erased(rec));
      },
    }
  }
}

/// Reusable conformance test suite verifying any [`DurableStateStorePort`] implementation
/// against Apache Pekko v2.0.0 and `#941` port contracts.
pub struct DurableStateStoreTck;

impl DurableStateStoreTck {
  /// Runs the full durable state store conformance suite across all four [`TckMode`] routes.
  ///
  /// # Panics
  ///
  /// Panics if the supplied [`DurableStateStorePort`] violates any conformance invariant.
  pub fn run<S: DurableStateStorePort>(mut factory: impl FnMut() -> S) {
    for mode in TckMode::all() {
      Self::run_mode(mode, &mut factory);
    }
  }

  /// Runs the full durable state store conformance suite for a single [`TckMode`] route.
  ///
  /// # Panics
  ///
  /// Panics if the supplied [`DurableStateStorePort`] violates any conformance invariant.
  pub fn run_mode<S: DurableStateStorePort>(mode: TckMode, mut factory: impl FnMut() -> S) {
    let mut target = DurableStateTarget::new(mode, factory());
    target.drop_unpolled_upsert(state_rec("lazy", 1, "t1"));
    assert_eq!(target.get(mode, "lazy").expect("get missing"), (None, 0));

    let (r1, r2, other) = (state_rec("a", 1, "t1"), state_rec("a", 2, "t2"), state_rec("b", 1, "tb"));
    target.upsert(mode, r1.clone()).expect("upsert r1");
    target.upsert(mode, other.clone()).expect("upsert b");
    assert_eq!(target.get(mode, "a").expect("get r1"), (Some(r1), 1));
    assert_eq!(
      target.upsert(mode, state_rec("a", 1, "x")).expect_err("stale rev conflict"),
      DurableStateError::RevisionConflict { expected: 2, actual: 1 }
    );
    assert_eq!(
      target.upsert(mode, state_rec("a", 4, "x")).expect_err("gap rev conflict"),
      DurableStateError::RevisionConflict { expected: 2, actual: 4 }
    );
    target.upsert(mode, r2.clone()).expect("upsert r2");
    assert_eq!(target.get(mode, "a").expect("get r2"), (Some(r2), 2));

    assert_eq!(
      target.delete(mode, "a", Some(2)).expect_err("checked delete conflict"),
      DurableStateError::RevisionConflict { expected: 3, actual: 2 }
    );
    target.delete(mode, "a", Some(3)).expect("checked delete rev 3");
    assert_eq!(target.get(mode, "a").expect("get tombstone"), (None, 3));
    assert_eq!(
      target.upsert(mode, state_rec("a", 1, "x")).expect_err("post-delete conflict"),
      DurableStateError::RevisionConflict { expected: 4, actual: 1 }
    );
    let r4 = state_rec("a", 4, "t4");
    target.upsert(mode, r4.clone()).expect("upsert r4");
    assert_eq!(target.get(mode, "a").expect("get r4"), (Some(r4), 4));
    target.delete(mode, "a", None).expect("unchecked delete");
    assert_eq!(target.get(mode, "a").expect("get rev 5 tombstone"), (None, 5));
    assert_eq!(target.get(mode, "b").expect("get b isolated"), (Some(other), 1));
  }
}

fn state_rec(pid: &str, rev: u64, tag: &str) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: pid.into(),
    revision: rev,
    payload: rev.to_le_bytes().to_vec(),
    serializer_id: 3,
    manifest: "state".into(),
    tag: tag.into(),
    timestamp_millis: rev * 100,
  }
}
