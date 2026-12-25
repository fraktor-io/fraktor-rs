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

//! The mailbox as the task that its executor runs.

use fraktor_actor_port::{Runnable, RunnableVTable};

use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::sync::Arc;

const fn assert_shared<T: Send + Sync>() {}

/// Lets the mailbox at `data` run on the calling thread.
///
/// # Safety
///
/// `data` comes from `Arc::into_raw` of a `Mailbox<C>`, and the reference it
/// stands for belongs to nobody else.
unsafe fn run_mailbox<C: MailboxCell>(data: *const ()) {
  // SAFETY: the caller hands the reference over.
  Mailbox::enter_slot(unsafe { Arc::from_raw(data.cast::<Mailbox<C>>()) });
}

/// Releases the reference to the mailbox at `data` without a run.
///
/// # Safety
///
/// As for [`run_mailbox`].
unsafe fn drop_mailbox<C>(data: *const ()) {
  // SAFETY: the caller hands the reference over.
  drop(unsafe { Arc::from_raw(data.cast::<Mailbox<C>>()) });
}

impl<C: MailboxCell> Mailbox<C> {
  /// The functions of a mailbox that an executor holds.
  const TASK: RunnableVTable = RunnableVTable { run: run_mailbox::<C>, drop: drop_mailbox::<C> };

  /// Makes the mailbox itself the task for its executor, as Pekko's `Mailbox`
  /// is a `Runnable` (`Mailbox.scala:76-78`). The reference moves into the
  /// task, so this neither counts nor allocates.
  ///
  /// The tasks of one mailbox all have the same address. An executor must not
  /// tell its tasks apart by it, for the reason that Pekko gives above the
  /// class (`Mailbox.scala:62-78`).
  pub(crate) fn into_task(mailbox: Arc<Self>) -> Runnable {
    const { assert_shared::<Self>() }
    let data = Arc::into_raw(mailbox).cast::<()>();
    // SAFETY: `data` is one reference to a `Mailbox<C>`, which goes to one of
    // the two functions. `assert_shared` demands that the mailbox may be used
    // and dropped on any thread, and it borrows nothing.
    // Attach `data as usize` as the stable affinity key so affinity-routing
    // executors keep repeated runs of this mailbox pinned to the same worker
    // queue even when wrapped by `LazyDispatcherExecutor` (`AffinityPool.scala:443`).
    unsafe { Runnable::from_raw(data, &Self::TASK) }.with_affinity_key(data as usize)
  }

  /// Hands the mailbox to its system, on a thread of its executor. Does
  /// nothing once the system is gone.
  fn enter_slot(mailbox: Arc<Self>) {
    if let Some((slot, runner)) = mailbox.pool_slot.zip(mailbox.runner.clone()) {
      runner(slot, Some(mailbox));
    }
  }
}
