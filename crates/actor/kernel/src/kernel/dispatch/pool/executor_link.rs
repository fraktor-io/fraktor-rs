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

//! What a mailbox keeps of its dispatcher while it is attached.

use fraktor_actor_port::{thread::NoThread, DispatcherExecutor, ExecutionFailure, RejectedExecution};

use crate::kernel::dispatch::mailbox::{HandledRun, Mailbox, MailboxCell, MailboxRun, ReservationTracker};
use crate::kernel::dispatch::pool::{Refusal, SecondRefusal, SlotRunner};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::{Arc, Weak};

/// The executor of a mailbox and the way of its threads into the system, which
/// the mailbox keeps from its first hand-over on (#101).
///
/// Pekko's `registerForExecution` reads the executor of the dispatcher in a
/// volatile field and hands it the mailbox (`Dispatcher.scala:62-65`,
/// `:146-171`), and the mailbox knows its actor and its dispatcher itself
/// (`Mailbox.scala:97-101`). A mailbox that keeps this link does the same: a
/// hand-over and a run take no lock of the pool and touch no count that the
/// actors of a dispatcher share.
///
/// It holds the system, which holds the mailbox. The close of the mailbox gives
/// it up, as `detach` ends the use of a dispatcher
/// (`AbstractDispatcher.scala:201-206`), and no later hand-over brings it back.
///
/// The mailbox may close while a thread hands it over or runs it. So a thread
/// that hands it over has a reference of its own meanwhile, and a thread that
/// runs it has taken the mailbox's one out of its slot (#2480). The thread puts it
/// back at the end of the run, unless the run unwinds or a system refuses it after
/// its end. The link then goes with the run, and the next hand-over makes another.
pub(crate) struct ExecutorLink<C> {
  executor: Arc<dyn DispatcherExecutor>,
  runner: Arc<dyn SlotRunner<C>>,
  /// The way back for a refusal, whose mailbox is in the refused task.
  mailbox: Weak<Mailbox<C>>,
  reservations: Option<Arc<ReservationTracker>>,
}

impl<C: MailboxCell> ExecutorLink<C> {
  /// Links `mailbox` to `executor`, whose threads enter through `runner`.
  pub(crate) fn new(
    executor: Arc<dyn DispatcherExecutor>,
    runner: Arc<dyn SlotRunner<C>>,
    mailbox: &Arc<Mailbox<C>>,
  ) -> Self {
    Self { executor, runner, mailbox: Arc::downgrade(mailbox), reservations: mailbox.reservations().cloned() }
  }

  /// Hands the mailbox of `run` to the executor
  /// (`Dispatcher.registerForExecution`, `Dispatcher.scala:146-171`).
  ///
  /// Returns the second refusal when the executor refused it twice, where Pekko
  /// throws it to the sender (`Dispatcher.scala:159-165`). A mailbox that has closed has nothing left to run, which is no
  /// loss: `registerForExecution` returns for it without asking the executor
  /// (`Mailbox.scala:255-260`).
  ///
  /// When the executor keeps the mailbox without a thread, that is reported here, and
  /// the mailbox stays scheduled.
  ///
  /// When `execute` unwinds, the task gives its run up as it is dropped, and
  /// the mailbox stays scheduled: Pekko catches a rejection only.
  pub(crate) fn hand_over(&self, run: MailboxRun<C>) -> Option<SecondRefusal> {
    let task = run.into_task()?;
    let refusal = match self.executor.execute(task) {
      | Ok(()) => None,
      | Err(ExecutionFailure::Rejected(refused)) => self.hand_over_again(refused),
      | Err(ExecutionFailure::NoThread(refused)) => self.report_kept(refused),
    };
    if let Some(reservations) = &self.reservations {
      reservations.wake();
    }
    refusal
  }

  /// Handles the messages of `run` on this thread of the executor. Returns
  /// `None` when the system has ended.
  pub(crate) fn run(&self, run: MailboxRun<C>) -> Option<HandledRun<C>> {
    self.runner.run_mailbox(run)
  }

  /// Does what comes after a run on this thread of the executor. `again` is the
  /// run that the mailbox has reserved, because messages are left.
  pub(crate) fn follow_up(&self, again: Option<MailboxRun<C>>) {
    self.runner.follow_up(again, self);
  }

  /// Reports that the executor keeps the mailbox without a thread to run it. The
  /// sender hears nothing, because its message is not lost.
  #[cold]
  fn report_kept(&self, refused: NoThread) -> Option<SecondRefusal> {
    let mut refused = DropOneByOne(Some(refused));
    let mailbox = self.mailbox.upgrade()?;
    let is_closed = mailbox.is_closed_after_leave();
    mailbox.executor()?.report_kept(refused.take()?, is_closed);
    None
  }

  /// Hands the refused mailbox to the executor that its dispatcher has now, as
  /// Pekko reads `executorService` again (`Dispatcher.scala:153-158`). The
  /// mailbox keeps that one, so a refusal is the only time it asks the pool.
  ///
  /// After a second refusal the mailbox is idle and a later message schedules
  /// it again (`Dispatcher.scala:159-165`, I15).
  #[cold]
  fn hand_over_again(&self, refused: RejectedExecution) -> Option<SecondRefusal> {
    let (task, _first) = Refusal::split(refused);
    let mailbox = self.mailbox.upgrade()?;
    let dispatcher = mailbox.executor();
    let refusal = match dispatcher.as_ref().and_then(|dispatcher| dispatcher.link(&mailbox)) {
      | Some(link) => match link.executor.execute(task) {
        | Ok(()) => return None,
        | Err(ExecutionFailure::Rejected(refusal)) => refusal,
        | Err(ExecutionFailure::NoThread(refused)) => return self.report_kept(refused),
      },
      | None => RejectedExecution::new(task),
    };
    // The refused task gives its run up while the mailbox is still scheduled.
    // Once it is idle, a sender may leave a newer run that the task would take.
    let (task, refusal) = Refusal::split(refusal);
    drop(task);
    mailbox.set_as_idle();
    dispatcher.and_then(|dispatcher| dispatcher.finish_refusal(&mailbox, refusal))
  }
}
