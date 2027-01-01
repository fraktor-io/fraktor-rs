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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The executor of a dispatcher that registers none of its own.

use alloc::{format, string::String};

use fraktor_actor_domain::dispatch::DefaultDispatcherPolicy;
use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  DispatcherExecutorFactory,
};

use super::{
  super::executor_value::{ExecutorState, SharedTables},
  fallback_settings::dispatcher_section,
};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::{
  dispatch::{DispatcherKind, Throughput},
  sync::Arc,
};

/// What makes the executor of a configured dispatcher that registers none of
/// its own (#1753, #1754).
///
/// Pekko chooses between the two factories by the `executor` of the section
/// (`AbstractDispatcher.scala:441-446, 602-624`): the `default-executor` runs on
/// the execution context that the system was given, and every other executor is
/// the dispatcher's own.
#[derive(Clone)]
pub(in super::super) struct DefaultExecutorFallback {
  /// This and the other two may be the last owners of a value of the user, whose drop may panic.
  pub(super) own: DropOneByOne<Option<Arc<dyn DispatcherExecutorFactory>>>,
  /// Hands every task to the given execution context.
  pub(super) given: DropOneByOne<Option<Arc<dyn DispatcherExecutorFactory>>>,
  /// Makes the thread of each actor of a pinned dispatcher, which an execution
  /// context cannot guarantee. `None` when the setup registers no threads.
  pub(super) pinned: DropOneByOne<Option<Arc<dyn DispatcherExecutorFactory>>>,
  pub(super) throughput: Throughput,
}

impl DefaultExecutorFallback {
  /// Returns the fallback of a system without a given execution context.
  pub(super) fn own(factory: Arc<dyn DispatcherExecutorFactory>, throughput: Throughput) -> Self {
    let own = DropOneByOne(Some(Arc::clone(&factory)));
    Self { own, given: DropOneByOne(None), pinned: DropOneByOne(Some(factory)), throughput }
  }

  /// Returns what makes the shared executor of the dispatcher `id` with the
  /// `section`. The platform may have a factory of its own for `id`, the
  /// `builtin` one.
  ///
  /// # Errors
  ///
  /// Returns why `id` cannot be configured when nothing makes the executor that
  /// the section names.
  pub(super) fn factory_for(
    &self,
    id: &str,
    section: &ExecutorSettings,
    builtin: Option<&Arc<dyn DispatcherExecutorFactory>>,
  ) -> Result<Arc<dyn DispatcherExecutorFactory>, String> {
    executor_factory(id, section, builtin.or(self.own.as_ref()), self.given.as_ref()).cloned()
  }

  /// Returns what makes the threads of the pinned dispatcher `id` with the
  /// `section`, or `None` when a caller drives its actors by hand.
  ///
  /// # Errors
  ///
  /// Returns why `id` cannot be configured when nothing makes the executor that
  /// the section names: `PinnedDispatcherConfigurator` configures it as every
  /// dispatcher does (`Dispatchers.scala:383`).
  pub(super) fn pinned_factory_for(
    &self,
    id: &str,
    section: &ExecutorSettings,
  ) -> Result<Option<Arc<dyn DispatcherExecutorFactory>>, String> {
    if names_executor(section) {
      executor_factory(id, section, self.pinned.as_ref().or(self.own.as_ref()), None).cloned().map(Some)
    } else {
      Ok(self.pinned.as_ref().cloned())
    }
  }
}

impl SharedTables {
  /// Returns what makes the shared executor of the dispatcher `id`, which
  /// registers none of its own, or `None` when a caller drives its mailboxes.
  ///
  /// The caller holds the lock of `state`, so this only copies.
  ///
  /// # Errors
  ///
  /// Returns why `id` cannot be configured when nothing makes the executor that
  /// it names.
  pub(super) fn shared_factory_in(
    &self,
    state: &ExecutorState,
    id: &str,
    kind: Option<DispatcherKind>,
  ) -> Result<Option<Arc<dyn DispatcherExecutorFactory>>, String> {
    if !Self::inherits_default_executor(kind) {
      return Ok(None);
    }
    let builtin = state.builtin_factories.get(id);
    match &state.default_executor_factory {
      | Some(fallback) => fallback.factory_for(id, &dispatcher_section(self, state, id), builtin).map(Some),
      | None => Ok(builtin.cloned()),
    }
  }
}

/// Returns what makes the executor of the dispatcher `id` with the `section`:
/// the `given` execution context or a factory of its `own`.
///
/// # Errors
///
/// Returns the text of `AbstractDispatcher.scala:432-435` when there is neither.
pub(super) fn executor_factory<T>(
  id: &str,
  section: &ExecutorSettings,
  own: Option<T>,
  given: Option<T>,
) -> Result<T, String> {
  DefaultDispatcherPolicy::fallback_factory(names_executor(section), own, given).map_err(|_| {
    let executor = section.executor.unwrap_or(ExecutorKind::Default);
    format!(
      "Cannot instantiate ExecutorServiceConfigurator (\"executor = [{executor:?}]\"), defined in [{id}], make sure \
       that the setup or the platform has an executor factory for it"
    )
  })
}

/// Returns whether `settings` name an executor other than the
/// `default-executor`, the one that a given execution context replaces.
pub(super) fn names_executor(settings: &ExecutorSettings) -> bool {
  settings.executor.is_some_and(|kind| kind != ExecutorKind::Default)
}
