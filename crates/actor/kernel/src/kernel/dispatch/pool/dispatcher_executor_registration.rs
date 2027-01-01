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

//! How a system makes the executor of one dispatcher.

use alloc::string::String;
use core::fmt;

use fraktor_actor_port::DispatcherExecutorFactory;

use crate::kernel::dispatch::{MessageDispatcherInterceptor, Throughput};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::Arc;

/// The way a system makes the executor of the dispatcher `id`, and how many
/// messages a mailbox of the dispatcher takes per run.
///
/// Plays the part of the `MessageDispatcherConfigurator` Pekko registers
/// with `Dispatchers.registerConfigurator`. A pinned dispatcher makes one
/// executor of one thread for each actor (`PinnedDispatcher`).
#[derive(Clone)]
pub(crate) struct DispatcherExecutorRegistration {
  pub(crate) id: String,
  /// Always there. Its `Drop` may panic, and so may that of the interceptor.
  factory: DropOneByOne<Option<Arc<dyn DispatcherExecutorFactory>>>,
  pub(crate) throughput: Throughput,
  pub(crate) pinned: bool,
  /// What the dispatcher reports as it serves its actors (#1750).
  pub(crate) interceptor: DropOneByOne<Option<Arc<dyn MessageDispatcherInterceptor>>>,
}

impl DispatcherExecutorRegistration {
  /// A registration without an interceptor.
  pub(crate) fn new(
    id: String,
    factory: Arc<dyn DispatcherExecutorFactory>,
    throughput: Throughput,
    pinned: bool,
  ) -> Self {
    Self { id, factory: DropOneByOne(Some(factory)), throughput, pinned, interceptor: DropOneByOne(None) }
  }

  pub(crate) fn factory(&self) -> &Arc<dyn DispatcherExecutorFactory> {
    self.factory.as_ref().expect("nobody takes the factory out")
  }

  pub(crate) fn set_factory(&mut self, factory: Arc<dyn DispatcherExecutorFactory>) {
    self.factory = DropOneByOne(Some(factory));
  }
}

impl PartialEq for DispatcherExecutorRegistration {
  fn eq(&self, other: &Self) -> bool {
    self.id == other.id
      && Arc::ptr_eq(self.factory(), other.factory())
      && self.throughput == other.throughput
      && self.pinned == other.pinned
      && match (&*self.interceptor, &*other.interceptor) {
        | (Some(mine), Some(theirs)) => Arc::ptr_eq(mine, theirs),
        | (mine, theirs) => mine.is_none() && theirs.is_none(),
      }
  }
}

impl Eq for DispatcherExecutorRegistration {}

impl fmt::Debug for DispatcherExecutorRegistration {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("DispatcherExecutorRegistration")
      .field("id", &self.id)
      .field("throughput", &self.throughput)
      .field("pinned", &self.pinned)
      .field("intercepted", &self.interceptor.is_some())
      .finish_non_exhaustive()
  }
}
