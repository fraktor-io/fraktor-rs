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

//! The entries of an actor system that look up its dispatchers.

use crate::kernel::actor::actor_system::actor_system_value::ActorSystem;
use crate::kernel::actor::error::ConfigurationException;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::dispatch::{MessageDispatcher, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use crate::kernel::executor::Executor;
use crate::kernel::sync::Arc;

impl ActorSystem {
  /// Returns the default dispatcher of the system.
  ///
  /// Mirrors `ActorSystem.dispatcher` and `Dispatchers.defaultGlobalDispatcher`
  /// (`ActorSystem.scala:1005`, `Dispatchers.scala:139`).
  ///
  /// # Panics
  ///
  /// Panics when the default dispatcher's id is an alias that leads nowhere,
  /// as Pekko's `defaultGlobalDispatcher` throws `ConfigurationException`
  /// (`Dispatchers.scala:129`, `Dispatchers.scala:149`).
  pub fn dispatcher(&self) -> MessageDispatcher {
    self.lookup_dispatcher(DEFAULT_DISPATCHER_ID).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Returns the internal dispatcher of the system.
  ///
  /// Mirrors `Dispatchers.internalDispatcher` (`Dispatchers.scala:136`).
  ///
  /// # Panics
  ///
  /// Panics when `pekko.actor.internal-dispatcher` is an alias that leads
  /// nowhere, as Pekko's `internalDispatcher` throws `ConfigurationException`.
  pub fn internal_dispatcher(&self) -> MessageDispatcher {
    self.lookup_dispatcher(INTERNAL_DISPATCHER_ID).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Returns the dispatcher `id` names, following aliases.
  ///
  /// Mirrors `Dispatchers.lookup` (`Dispatchers.scala:149`).
  ///
  /// # Errors
  ///
  /// Returns a [`ConfigurationException`] when no dispatcher of the system
  /// has the id, or an alias leads nowhere.
  pub fn lookup_dispatcher(&self, id: &str) -> Result<MessageDispatcher, ConfigurationException> {
    Executor::lend(&self.executor, |executor| executor.lookup_dispatcher(id)).map_err(ConfigurationException::new)
  }

  /// Returns the execution context of the dispatcher `id` names, following
  /// aliases. A task handed to it runs on the dispatcher's executor and keeps
  /// the dispatcher from shutting its executor down until it ends; after a
  /// shutdown the dispatcher makes its executor again. The context holds the
  /// dispatcher, so it also runs tasks after the system is dropped.
  ///
  /// Mirrors a `MessageDispatcher` that `Dispatchers.lookup` returns, used as
  /// an `ExecutionContext` (`AbstractDispatcher.scala:142, 208-218`). The
  /// default dispatcher's is [`execution_context`](Self::execution_context).
  /// A calling-thread dispatcher runs each task on the thread that hands it
  /// over, as `CallingThreadDispatcher.executeTask` does. A pinned dispatcher
  /// creates a fresh dedicated single-thread executor per lookup
  /// (`Dispatchers.scala:395-404`, `PinnedDispatcher.scala:30-43`) that shuts
  /// down after its `shutdown-timeout` once idle.
  ///
  /// # Errors
  ///
  /// Returns a [`ConfigurationException`] when no dispatcher of the system
  /// has the id, an alias leads nowhere, or the dispatcher has no executor to
  /// run tasks on.
  pub fn dispatcher_execution_context(&self, id: &str) -> Result<Arc<dyn TaskExecutor>, ConfigurationException> {
    Executor::lend(&self.executor, |executor| executor.execution_context_of(id)).map_err(ConfigurationException::new)
  }

  /// Runs every mailbox and every envelope a caller drives by hand until none
  /// is left, the queued internal tasks included.
  pub(super) fn drain_until_idle(&self) {
    Executor::drain(&self.executor, |executor| executor.run_until_idle());
  }
}
