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

//! A configured pinned dispatcher, and the instance that each of its actors gets.

use alloc::{
  format,
  string::{String, ToString},
};
use core::{mem, time::Duration};

use fraktor_actor_port::{executor::ExecutorSettings, DispatcherExecutorFactory};

use super::{
  super::executor_value::{ExecutorState, SharedTables, ACTOR_LOG_CLASS},
  fallback_settings::dispatcher_section,
};
use crate::kernel::{
  actor::logging::Warning,
  dispatch::{pool::LazyDispatcherExecutor, DispatcherKind},
  sync::Arc,
};

/// The log source of `PinnedDispatcherConfigurator` (`Dispatchers.scala:388`).
const CONFIGURATOR: &str = "PinnedDispatcherConfigurator";

/// What makes the dispatcher of each actor of one pinned dispatcher id.
///
/// Mirrors `PinnedDispatcherConfigurator` (`Dispatchers.scala:378-404`), which
/// returns a new dispatcher for each invocation.
#[derive(Clone)]
pub(in super::super) struct PinnedDispatcherConfigurator {
  id: String,
  factory: Arc<dyn DispatcherExecutorFactory>,
  /// The section of the dispatcher, whichever executor it names.
  settings: ExecutorSettings,
  shutdown_timeout: Duration,
}

impl SharedTables {
  /// Returns the configurator of the dispatcher `id`, or `None` when it is not a
  /// pinned one with threads. `has_slot` says whether it has a shared executor.
  ///
  /// The caller holds the lock of `state`, so this only copies: the factory comes
  /// from the user and may look dispatchers up when it is asked something.
  ///
  /// # Errors
  ///
  /// Returns why the dispatcher cannot be configured when nothing makes the
  /// executor that it names.
  pub(in super::super) fn pinned_configurator_in(
    &self,
    state: &ExecutorState,
    id: &str,
    has_slot: bool,
    kind: Option<DispatcherKind>,
  ) -> Result<Option<PinnedDispatcherConfigurator>, String> {
    let registered = state.pinned_factories.get(id);
    let inherits = !has_slot && kind == Some(DispatcherKind::Pinned);
    if registered.is_none() && !inherits {
      return Ok(None);
    }
    let settings = dispatcher_section(self, state, id);
    let factory = match (registered, &state.default_executor_factory) {
      | (Some(factory), _) => Some(Arc::clone(factory)),
      | (None, Some(fallback)) => fallback.pinned_factory_for(id, &settings)?,
      | (None, None) => None,
    };
    let shutdown_timeout = state.dispatchers.shutdown_timeout_of(id);
    Ok(factory.map(|factory| PinnedDispatcherConfigurator { id: id.to_string(), factory, settings, shutdown_timeout }))
  }

  /// Makes a new pinned dispatcher. It has no executor before its first task
  /// (`Dispatcher.scala:52-66`).
  ///
  /// The first one of an id publishes the warning for an executor other than the
  /// `thread-pool-executor`, because Pekko makes the configurator of an id once,
  /// when it is first looked up (`Dispatchers.scala:159-179, 383-393`).
  ///
  /// Asks the factory of the user, so the caller must hold no lock.
  pub(in super::super) fn make_pinned(
    &self,
    configurator: PinnedDispatcherConfigurator,
  ) -> Arc<LazyDispatcherExecutor> {
    let PinnedDispatcherConfigurator { id, factory, settings, shutdown_timeout } = configurator;
    // Without a thread pool the thread is as in `ThreadPoolConfig()`.
    let thread_pool = factory.makes_thread_pool(&settings).then_some(settings);
    if thread_pool.is_none() && self.is_first_pinned(&id) {
      let text =
        format!("PinnedDispatcher [{id}] not configured to use ThreadPoolExecutor, falling back to default config.");
      self.publish_event(Warning::new(CONFIGURATOR.to_string(), ACTOR_LOG_CLASS, &text));
    }
    let name = format!("{}-{id}", self.root.root().address().system());
    LazyDispatcherExecutor::pinned(name, factory, thread_pool, shutdown_timeout, self.lazy_dispatcher_prerequisites())
  }

  /// Notes that the pinned dispatcher `id` has been looked up, and returns whether
  /// this is the first time.
  fn is_first_pinned(&self, id: &str) -> bool {
    self.inner.with(|state| {
      let instance = state.dispatcher_instances.entry(id.to_string()).or_default();
      !mem::replace(&mut instance.is_pinned_looked_up, true)
    })
  }
}
