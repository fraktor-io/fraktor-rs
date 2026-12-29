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
/// shutdown once the last detaches. Dropping the attachment detaches too.
///
/// The same goes for the dispatcher of a pinned mailbox, which has no other
/// mailbox (`PinnedDispatcher.scala:51-59`). Its slot leaves the pool when the
/// mailbox closes (#1565). Whoever holds the dispatcher can still give it tasks.
pub(crate) struct PoolAttachment {
  dispatcher: Weak<LazyDispatcherExecutor>,
  attached: AtomicBool,
  /// The dispatcher of a pinned mailbox and its slot, which leaves the pool with
  /// the mailbox. The mailbox keeps the dispatcher, as a Pekko cell does
  /// (`actor/ActorCell.scala:177`).
  own: Option<(Arc<LazyDispatcherExecutor>, usize)>,
}

impl PoolAttachment {
  /// Attaches a mailbox to `dispatcher`.
  pub(crate) fn shared(dispatcher: &Arc<LazyDispatcherExecutor>) -> Self {
    Self::attached_to(dispatcher, None)
  }

  /// Attaches a pinned mailbox to its own `dispatcher`, which is `slot` of the pool.
  pub(crate) fn pinned(dispatcher: &Arc<LazyDispatcherExecutor>, slot: usize) -> Self {
    Self::attached_to(dispatcher, Some(slot))
  }

  /// Attaches a mailbox to the calling-thread `dispatcher`, which takes no slot
  /// of the pool. Its executor starts no thread, so it is there with the first
  /// inhabitant: the shutdown that follows the last one is reported even if no
  /// task ever came (`AbstractDispatcher.scala:283-286`).
  pub(crate) fn calling_thread(dispatcher: &Arc<LazyDispatcherExecutor>) -> Self {
    let attachment = Self::attached_to(dispatcher, None);
    drop(dispatcher.executor());
    attachment
  }

  fn attached_to(dispatcher: &Arc<LazyDispatcherExecutor>, own_slot: Option<usize>) -> Self {
    let own = own_slot.map(|slot| (Arc::clone(dispatcher), slot));
    dispatcher.attach();
    Self { dispatcher: Arc::downgrade(dispatcher), attached: AtomicBool::new(true), own }
  }

  /// Returns the dispatcher, or `None` once a shared one has gone with its system.
  pub(crate) fn dispatcher(&self) -> Option<Arc<LazyDispatcherExecutor>> {
    self.dispatcher.upgrade()
  }

  /// Returns what the dispatcher reports to, when it is a thread pool
  /// dispatcher that has an interceptor (#1750).
  pub(crate) fn interceptor(&self) -> Option<Weak<dyn MessageDispatcherInterceptor>> {
    self.dispatcher.upgrade()?.interceptor().map(Arc::downgrade)
  }

  /// Detaches the mailbox, once: its dispatcher loses an inhabitant, and a
  /// pinned one leaves `pool`.
  pub(crate) fn release(&self, pool: Option<&DispatcherPool>) {
    if !self.attached.swap(false, Ordering::AcqRel) {
      return;
    }
    // Detaching can panic in the shutdown scheduler. The attachment keeps
    // the pinned dispatcher alive after its slot leaves the pool.
    if let Some((pool, (_, slot))) = pool.zip(self.own.as_ref()) {
      pool.remove(*slot);
    }
    if let Some(dispatcher) = self.dispatcher.upgrade() {
      dispatcher.detach();
    }
  }
}

impl Drop for PoolAttachment {
  fn drop(&mut self) {
    self.release(None);
  }
}
