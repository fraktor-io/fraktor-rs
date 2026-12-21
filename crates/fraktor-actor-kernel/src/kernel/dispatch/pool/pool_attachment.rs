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

//! How a mailbox holds the executor of its pool slot (#1513).

use portable_atomic::{AtomicBool, Ordering};

use super::{DispatcherPool, LazyDispatcherExecutor};
use crate::kernel::dispatch::MessageDispatcherInterceptor;
use crate::kernel::sync::{Arc, Weak};

/// A mailbox attached to the dispatcher of its pool slot, from the moment it
/// is made until it closes (`MessageDispatcher.attach` and `detach`,
/// `AbstractDispatcher.scala:196-209`).
///
/// A mailbox of a thread pool dispatcher is one of its inhabitants: the
/// dispatcher keeps its executor while one is attached, and schedules its
/// shutdown once the last detaches. Dropping the attachment detaches too. A
/// pinned mailbox owns the executor of its slot, which shuts down and leaves
/// the pool when the mailbox closes (`PinnedDispatcher`, #1565).
pub(crate) enum PoolAttachment {
  /// An inhabitant of a thread pool dispatcher.
  Shared { dispatcher: Weak<LazyDispatcherExecutor>, attached: AtomicBool },
  /// The owner of the executor of a pinned `slot`.
  Pinned { slot: usize },
}

impl PoolAttachment {
  /// Attaches a mailbox to `dispatcher`.
  pub(crate) fn shared(dispatcher: &Arc<LazyDispatcherExecutor>) -> Self {
    dispatcher.attach();
    Self::Shared { dispatcher: Arc::downgrade(dispatcher), attached: AtomicBool::new(true) }
  }

  /// Returns what the dispatcher reports to, when it is a thread pool
  /// dispatcher that has an interceptor (#1750).
  pub(crate) fn interceptor(&self) -> Option<Weak<dyn MessageDispatcherInterceptor>> {
    match self {
      | Self::Shared { dispatcher, .. } => dispatcher.upgrade()?.interceptor().map(Arc::downgrade),
      | Self::Pinned { .. } => None,
    }
  }

  /// Detaches the mailbox, once: a shared dispatcher loses an inhabitant, and
  /// a pinned executor shuts down and leaves `pool`.
  pub(crate) fn release(&self, pool: Option<&DispatcherPool>) {
    match self {
      | Self::Shared { dispatcher, attached } => {
        if attached.swap(false, Ordering::AcqRel) {
          if let Some(dispatcher) = dispatcher.upgrade() {
            dispatcher.detach();
          }
        }
      },
      | Self::Pinned { slot } => {
        if let Some(pool) = pool {
          pool.remove(*slot);
        }
      },
    }
  }
}

impl Drop for PoolAttachment {
  fn drop(&mut self) {
    if let Self::Shared { .. } = self {
      self.release(None);
    }
  }
}
