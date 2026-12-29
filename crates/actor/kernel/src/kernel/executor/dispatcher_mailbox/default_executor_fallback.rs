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

use fraktor_actor_domain::dispatch::DefaultDispatcherPolicy;
use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  DispatcherExecutorFactory,
};

use crate::kernel::{dispatch::Throughput, sync::Arc};

/// What makes the executor of a configured dispatcher that registers none of
/// its own (#1753, #1754).
///
/// Pekko chooses between the two factories by the `executor` of the section
/// (`AbstractDispatcher.scala:441-446, 602-624`): the `default-executor` runs on
/// the execution context that the system was given, and every other executor is
/// the dispatcher's own.
#[derive(Clone)]
pub(in super::super) struct DefaultExecutorFallback {
  pub(super) own: Option<Arc<dyn DispatcherExecutorFactory>>,
  /// Hands every task to the given execution context.
  pub(super) given: Option<Arc<dyn DispatcherExecutorFactory>>,
  /// Makes the thread of each actor of a pinned dispatcher, which an execution
  /// context cannot guarantee. `None` when the setup registers no threads.
  pub(super) pinned: Option<Arc<dyn DispatcherExecutorFactory>>,
  pub(super) throughput: Throughput,
}

impl DefaultExecutorFallback {
  /// Returns the fallback of a system without a given execution context.
  pub(super) fn own(factory: Arc<dyn DispatcherExecutorFactory>, throughput: Throughput) -> Self {
    Self { own: Some(Arc::clone(&factory)), given: None, pinned: Some(factory), throughput }
  }

  /// Returns what makes the executor of a dispatcher with `settings`, or `None`
  /// when a caller drives it by hand.
  pub(super) fn factory_for(&self, settings: Option<&ExecutorSettings>) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    let names_executor = self.own.is_some() && settings.is_some_and(names_executor);
    let given = self
      .given
      .as_ref()
      .filter(|_| DefaultDispatcherPolicy::allows_bootstrap_override(false, false, false, names_executor));
    given.or(self.own.as_ref()).cloned()
  }
}

/// Returns whether `settings` name an executor other than the
/// `default-executor`, the one that a given execution context replaces.
pub(super) fn names_executor(settings: &ExecutorSettings) -> bool {
  settings.executor.is_some_and(|kind| kind != ExecutorKind::Default)
}
