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
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use tokio::runtime::Handle;

use crate::{plugin::Plugin, TokioPluginExecutor, TokioPortFuture};

/// Wraps a [`SnapshotStorePort`] whose futures require an active Tokio runtime context so it can
/// run inside [`SnapshotStore`] on any actor system dispatcher (#2587, #2799).
pub struct TokioSnapshotStore<S> {
  plugin: Plugin<S>,
}

impl<S: SnapshotStorePort> TokioSnapshotStore<S> {
  /// Wraps `inner` so every snapshot store call and plugin drop enters `handle`.
  #[must_use]
  pub const fn new(inner: S, handle: Handle) -> Self {
    Self { plugin: Plugin::external(inner, handle) }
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

  /// Runs calls on the workers of `owner`. Keep the owner alive to accept new calls.
  #[must_use]
  pub fn owned(inner: S, owner: &TokioPluginExecutor) -> Self {
    Self { plugin: Plugin::owned(inner, owner.executor.clone()) }
  }

  /// Builds plugin settings for the owned workers. New calls fail after owner shutdown.
  #[must_use]
  pub fn owned_plugin_settings(
    owner: &TokioPluginExecutor,
    create: impl Fn() -> S + Send + Sync + 'static,
  ) -> PluginSettings {
    let executor = owner.executor.clone();
    let create = Arc::new(create);
    PluginSettings::new(move |_, _| {
      let _lookup = executor.begin_start()?;
      let executor = executor.clone();
      let create = Arc::clone(&create);
      Ok(SnapshotStore::props_with_context(move |_| {
        let _creation = executor.begin_start()?;
        let _entered = executor.handle.enter();
        Ok(Self { plugin: Plugin::owned(create(), executor.clone()) })
      }))
    })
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
    self.plugin.call(
      (persistence_id, criteria),
      |plugin, (persistence_id, criteria)| plugin.load_snapshot(persistence_id, criteria),
      |plugin, (persistence_id, criteria)| {
        let persistence_id = persistence_id.to_owned();
        async move { plugin.load_snapshot(&persistence_id, criteria).await }
      },
      SnapshotError::Unavailable,
    )
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    self.plugin.call(
      snapshot,
      |plugin, snapshot| plugin.save_snapshot(snapshot),
      |plugin, snapshot| async move { plugin.save_snapshot(snapshot).await },
      SnapshotError::Unavailable,
    )
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    self.plugin.call(
      (persistence_id, sequence_nr, timestamp_millis),
      |plugin, (persistence_id, sequence_nr, timestamp_millis)| {
        plugin.delete_snapshot(persistence_id, sequence_nr, timestamp_millis)
      },
      |plugin, (persistence_id, sequence_nr, timestamp_millis)| {
        let persistence_id = persistence_id.to_owned();
        async move { plugin.delete_snapshot(&persistence_id, sequence_nr, timestamp_millis).await }
      },
      SnapshotError::Unavailable,
    )
  }

  fn delete_snapshots<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    self.plugin.call(
      (persistence_id, criteria),
      |plugin, (persistence_id, criteria)| plugin.delete_snapshots(persistence_id, criteria),
      |plugin, (persistence_id, criteria)| {
        let persistence_id = persistence_id.to_owned();
        async move { plugin.delete_snapshots(&persistence_id, criteria).await }
      },
      SnapshotError::Unavailable,
    )
  }
}
