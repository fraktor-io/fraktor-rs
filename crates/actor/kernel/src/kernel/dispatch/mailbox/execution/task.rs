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

use crate::kernel::dispatch::mailbox::AcquireCell;
use crate::kernel::dispatch::mailbox::HandledRun;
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

/// Releases the reference to the mailbox at `data` without a run, and gives up
/// the run that the task owned.
///
/// # Safety
///
/// As for [`run_mailbox`].
unsafe fn drop_mailbox<C>(data: *const ()) {
  // SAFETY: the caller hands the reference over.
  let mailbox = unsafe { Arc::from_raw(data.cast::<Mailbox<C>>()) };
  mailbox.give_run_up();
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

  /// Runs the mailbox in its system, on a thread of its executor
  /// (`Mailbox.scala:262-272`). Does nothing once the mailbox has closed.
  ///
  /// The link holds the system, so the thread needs one while it uses the
  /// system. It takes the mailbox's own out of its slot, as a run takes the
  /// actor, and counts no reference. A close meanwhile finds the slot empty, and
  /// the thread drops the link at the end.
  ///
  /// Whoever reserves the idle mailbox needs the link there. So the link goes back
  /// first, and from then on this thread uses the system only through a
  /// reference of its own. It needs one when messages are left, for the next
  /// hand-over, or when the system has work that comes after the run.
  ///
  /// The link does not go back after a run that unwinds, nor after one that the
  /// system refuses because it has ended. A later hand-over learns the executor
  /// again, as the first one did.
  fn enter_slot(mailbox: Arc<Self>) {
    let Some(run) = Self::claim_waiting(mailbox) else { return };
    let link = match run.mailbox().link.acquire() {
      | AcquireCell::Acquired(link) => link,
      | AcquireCell::Closed => return,
      | AcquireCell::Occupied => panic!("somebody else has the link of a scheduled mailbox (invariant I2)"),
    };
    let Some(HandledRun { run, has_follow_up }) = link.run(run) else { return };
    let own = has_follow_up.then(|| {
      // Rare: a timer is due, or a ticket waits to be handed over again.
      Arc::clone(&link)
    });
    // A mailbox that has closed does not take the link back. It may be the last
    // reference to the system, so it goes when the run is over.
    let unkept = run.mailbox().link.release(link);
    let again = run.leave_idle();
    if let Some(own) = own.or_else(|| again.as_ref()?.mailbox().link()) {
      own.follow_up(again);
    }
    drop(unkept);
  }
}

impl<C> Mailbox<C> {
  /// Gives up the run that waits in the mailbox, unless a close has taken it.
  /// The mailbox stays scheduled, as Pekko's does when its executor drops it or
  /// throws anything but a rejection (`Dispatcher.scala:146-171`).
  pub(crate) fn give_run_up(&self) {
    if self.waiting.take() {
      self.release_reservation();
    }
  }
}
