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

//! The execution context that a system was given.

use alloc::boxed::Box;

use fraktor_actor_port::DispatcherExecutorFactory;

use super::DefaultExecutorFallback;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::{
  dispatch::{pool::ExecutionContextExecutor, Throughput},
  sync::Arc,
};

/// The execution context that a system was given and may use, next to the
/// executor that its default dispatcher has without it.
pub(super) struct GivenContext {
  pub(super) executor: Arc<ExecutionContextExecutor>,
  /// Whether the default dispatcher runs on the context. It does not when it
  /// names an executor of its own (`AbstractDispatcher.scala:441-446`).
  pub(super) runs_default: bool,
  /// What the setup registers for the default dispatcher.
  pub(super) registered: Option<Arc<dyn DispatcherExecutorFactory>>,
  /// The factory of the dispatchers that name an executor: the registered one,
  /// or else the one that the platform offers.
  pub(super) own: Option<Arc<dyn DispatcherExecutorFactory>>,
}

impl GivenContext {
  /// Returns the factory that hands every task to the context.
  pub(super) fn factory(&self) -> Arc<dyn DispatcherExecutorFactory> {
    let factory: Box<dyn DispatcherExecutorFactory> = Box::new((*self.executor).clone());
    Arc::from(factory)
  }

  /// Returns what the dispatchers without an executor of their own fall back to.
  pub(super) fn fallback(&self, throughput: Throughput) -> DefaultExecutorFallback {
    DefaultExecutorFallback {
      own: DropOneByOne(self.own.clone()),
      given: DropOneByOne(Some(self.factory())),
      pinned: DropOneByOne(if self.runs_default { self.registered.clone() } else { self.own.clone() }),
      throughput,
    }
  }
}
