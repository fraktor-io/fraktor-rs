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

//! The default dispatchers of the persistence plugins.

use alloc::{string::ToString, vec};

use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings};

/// The section `pekko.persistence.dispatchers` (`reference.conf:74-95`).
///
/// The [`PersistenceSetup`](super::PersistenceSetup) of a system brings these dispatchers along, as
/// Pekko knows them as soon as its persistence module is on the class path. A definition of the same
/// name in the [`Dispatchers`] of the system goes ahead.
pub struct PersistenceDispatchers;

impl PersistenceDispatchers {
  /// The pinned dispatcher of plugin actors that block (`reference.conf:75-78`).
  pub const DEFAULT_PLUGIN_DISPATCHER_ID: &'static str = "pekko.persistence.dispatchers.default-plugin-dispatcher";
  /// The dispatcher of message replays (`reference.conf:79-86`).
  pub const DEFAULT_REPLAY_DISPATCHER_ID: &'static str = "pekko.persistence.dispatchers.default-replay-dispatcher";
  /// The dispatcher of streamed snapshots (`reference.conf:87-94`).
  pub const DEFAULT_STREAM_DISPATCHER_ID: &'static str = "pekko.persistence.dispatchers.default-stream-dispatcher";

  /// Returns the three dispatchers. Their executors come from the executor factory of the default
  /// dispatcher.
  pub(super) fn defaults() -> Dispatchers {
    let pool =
      ExecutorSettings::empty().with_executor(ExecutorKind::ForkJoin).with_parallelism_min(2).with_parallelism_max(8);
    let pinned = DispatcherConfig { id: Self::DEFAULT_PLUGIN_DISPATCHER_ID.to_string(), kind: DispatcherKind::Pinned };
    let pools = [Self::DEFAULT_REPLAY_DISPATCHER_ID, Self::DEFAULT_STREAM_DISPATCHER_ID];
    pools.into_iter().fold(Dispatchers::new(vec![pinned]), |defined, id| {
      defined
        .with_config_if_absent(DispatcherConfig { id: id.to_string(), kind: DispatcherKind::ForkJoin })
        .with_executor_settings(id, pool)
    })
  }
}
