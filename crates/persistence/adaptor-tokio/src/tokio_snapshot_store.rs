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

//! Adapter running a Tokio-backed [`SnapshotStorePort`] inside [`SnapshotStore`].

use std::sync::Arc;

use fraktor_persistence_kernel::{extension::PluginSettings, snapshot::SnapshotStore};
use fraktor_persistence_port::snapshot::{SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use tokio::runtime::Handle;

use crate::TokioPortFuture;

/// Wraps a [`SnapshotStorePort`] whose futures require an active Tokio runtime context so it can
/// run inside [`SnapshotStore`] on any actor system dispatcher (#2587, #2799).
pub struct TokioSnapshotStore<S> {
  inner: Option<S>,
  handle: Handle,
}

impl<S: SnapshotStorePort> TokioSnapshotStore<S> {
  /// Wraps `inner` so every snapshot store call and plugin drop enters `handle`.
  #[must_use]
  pub const fn new(inner: S, handle: Handle) -> Self {
    Self { inner: Some(inner), handle }
  }

  /// Builds [`PluginSettings`] that start a [`SnapshotStore`] actor backed by `create`,
  /// entering `handle` on plugin creation, every snapshot operation, and plugin drop.
  #[must_use]
  pub fn plugin_settings(handle: Handle, create: impl Fn() -> S + Send + Sync + 'static) -> PluginSettings {
    let create = Arc::new(create);
    PluginSettings::new(move |_, _| {
      let handle = handle.clone();
      let create = Arc::clone(&create);
      Ok(SnapshotStore::props(move || {
        let _entered = handle.enter();
        Self::new(create(), handle.clone())
      }))
    })
  }

  fn inner(&self) -> &S {
    self.inner.as_ref().expect("TokioSnapshotStore used after drop")
  }
}

impl<S> Drop for TokioSnapshotStore<S> {
  fn drop(&mut self) {
    let _entered = self.handle.enter();
    drop(self.inner.take());
  }
}

impl<S: SnapshotStorePort> SnapshotStorePort for TokioSnapshotStore<S> {
  type DeleteFuture<'a>
    = TokioPortFuture<S::DeleteFuture<'a>>
  where
    Self: 'a;
  type DeleteManyFuture<'a>
    = TokioPortFuture<S::DeleteManyFuture<'a>>
  where
    Self: 'a;
  type LoadFuture<'a>
    = TokioPortFuture<S::LoadFuture<'a>>
  where
    Self: 'a;
  type SaveFuture<'a>
    = TokioPortFuture<S::SaveFuture<'a>>
  where
    Self: 'a;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    let _entered = self.handle.enter();
    TokioPortFuture::new(self.handle.clone(), self.inner().load_snapshot(persistence_id, criteria))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let _entered = self.handle.enter();
    TokioPortFuture::new(self.handle.clone(), self.inner().save_snapshot(snapshot))
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    let _entered = self.handle.enter();
    TokioPortFuture::new(
      self.handle.clone(),
      self.inner().delete_snapshot(persistence_id, sequence_nr, timestamp_millis),
    )
  }

  fn delete_snapshots<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    let _entered = self.handle.enter();
    TokioPortFuture::new(self.handle.clone(), self.inner().delete_snapshots(persistence_id, criteria))
  }
}
