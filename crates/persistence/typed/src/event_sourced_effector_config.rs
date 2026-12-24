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

//! What an event-sourced aggregate needs to recover and persist.

use alloc::{boxed::Box, string::String, sync::Arc};
use core::num::NonZeroU64;

use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::lifecycle::PersistenceConfig;
use fraktor_persistence_port::{PersistencePluginId, PersistencePluginRegistry};

use crate::EventAdapter;

type InitialState<S> = Arc<dyn Fn() -> S + Send + Sync>;
type ApplyEvent<S, E> = Arc<dyn Fn(S, &E) -> S + Send + Sync>;
type Plugins = Arc<dyn Fn() -> Box<dyn PersistencePluginRegistry> + Send + Sync>;
type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Configuration of an [`EventSourcedEffector`](crate::EventSourcedEffector) for state `S` and
/// events `E`.
pub struct EventSourcedEffectorConfig<S, E> {
  pub(crate) persistence: PersistenceConfig,
  pub(crate) writer_id: String,
  pub(crate) initial_state: InitialState<S>,
  pub(crate) apply_event: ApplyEvent<S, E>,
  pub(crate) adapter: Arc<dyn EventAdapter<E>>,
  pub(crate) plugins: Plugins,
  pub(crate) clock: Clock,
}

impl<S, E> EventSourcedEffectorConfig<S, E> {
  /// Creates the configuration of the entity `persistence_id`.
  ///
  /// Recovery folds the stored events over `initial_state` with `apply_event`. `plugins` is called
  /// once for each start of the aggregate, and the hidden store actor owns the registry it returns;
  /// the journals of those registries must share their storage. A failed write is not retried.
  ///
  /// # Panics
  ///
  /// Panics when `persistence_id` is empty or has only characters up to U+0020, as in Pekko
  /// (`PersistenceId.scala:159-160`).
  pub fn new<R: PersistencePluginRegistry>(
    persistence_id: impl Into<String>,
    initial_state: impl Fn() -> S + Send + Sync + 'static,
    apply_event: impl Fn(S, &E) -> S + Send + Sync + 'static,
    adapter: impl EventAdapter<E>,
    plugins: impl Fn() -> R + Send + Sync + 'static,
  ) -> Self {
    let persistence_id = persistence_id.into();
    assert!(persistence_id.chars().any(|c| c > ' '), "persistenceId must not be empty");
    let mut persistence = PersistenceConfig::typed(persistence_id.clone());
    persistence.recovery = Recovery::Custom {
      from_snapshot: SnapshotSelectionCriteria::NONE,
      to_sequence_nr: u64::MAX,
      replay_max: u64::MAX,
    };
    Self {
      persistence,
      writer_id: persistence_id,
      initial_state: Arc::new(initial_state),
      apply_event: Arc::new(apply_event),
      adapter: Arc::new(adapter),
      plugins: Arc::new(move || Box::new(plugins())),
      clock: Arc::new(|| 0),
    }
  }

  /// Names the writer, which replay uses to tell apart writers that overlapped.
  ///
  /// Each start of the aggregate adds the uids of the actor system and of its store actor, so that
  /// no two starts have the same writer, not even in different processes. The default is the
  /// persistence id.
  #[must_use]
  pub fn with_writer_id(mut self, writer_id: impl Into<String>) -> Self {
    self.writer_id = writer_id.into();
    self
  }

  /// Limits the commands that wait during recovery or a write. The default is
  /// [`PersistenceConfig::TYPED_DEFAULT_STASH_CAPACITY`](fraktor_persistence_kernel::lifecycle::PersistenceConfig::TYPED_DEFAULT_STASH_CAPACITY)
  /// (`4096`).
  #[must_use]
  pub const fn with_stash_capacity(mut self, capacity: NonZeroU64) -> Self {
    self.persistence.stash_capacity = Some(capacity);
    self
  }

  /// Selects the journal plugin instead of the registry's default.
  #[must_use]
  pub fn with_journal_plugin(mut self, plugin_id: PersistencePluginId) -> Self {
    self.persistence.journal_plugin_id = Some(plugin_id);
    self
  }

  /// Sets the source of event timestamps, in milliseconds since the Unix epoch.
  ///
  /// This crate has no clock of its own: without a source, events are stored with timestamp 0.
  #[must_use]
  pub fn with_clock(mut self, clock: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
    self.clock = Arc::new(clock);
    self
  }
}
