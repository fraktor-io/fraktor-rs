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

//! One run of a mailbox: the work the kernel hands to the adaptor.

use alloc::boxed::Box;
use core::mem::ManuallyDrop;
use core::ptr;

use fraktor_actor_kernel_domain::dispatch::mailbox::RunNumber;

use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::dispatch::calling_thread::ManualTask;
use crate::kernel::dispatch::mailbox::AcquireCell;
use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::dispatch::mailbox::RunOutcome;
use crate::kernel::dispatch::mailbox::RunRef;
use crate::kernel::dispatch::mailbox::RunReport;
use crate::kernel::dispatch::Throughput;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "run_test.rs"]
mod tests;

/// The right to run one mailbox once, held by whoever won its scheduled bit.
///
/// Mirrors `org.apache.pekko.dispatch.Mailbox.run` (`Mailbox.scala:262`), cut
/// where the kernel meets the dispatcher: the dispatcher calls [`run`](Self::run), and the run tells it whether
/// to run again instead of scheduling itself. Only
/// [`Mailbox::try_schedule`] makes one.
pub(crate) struct MailboxRun<C> {
  mailbox: Arc<Mailbox<C>>,
  /// The number of this run once it has waited for an executor, so that a
  /// refusal takes back only the run it refused.
  number: Option<RunNumber>,
}

impl<C> MailboxRun<C> {
  /// The run `number` of `mailbox`, taken out of it.
  pub(super) fn numbered(mailbox: Arc<Mailbox<C>>, number: RunNumber) -> Self {
    Self { mailbox, number: Some(number) }
  }

  /// Gives the reservation of the run up without releasing it.
  fn into_mailbox(self) -> Arc<Mailbox<C>> {
    let this = ManuallyDrop::new(self);
    // SAFETY: `this` is never dropped and never read again, so the mailbox
    // moves out once, and the number beside it needs no drop.
    unsafe { ptr::read(&this.mailbox) }
  }
}

impl<C: MailboxCell> MailboxRun<C> {
  pub(crate) fn new(mailbox: Arc<Mailbox<C>>) -> Self {
    Self { mailbox, number: None }
  }

  /// Returns the number of this run, once it has one.
  pub(super) fn number(&self) -> Option<RunNumber> {
    self.number
  }

  /// Leaves the run in its mailbox under the next number, for whoever takes
  /// it there, and returns its name.
  ///
  /// # Errors
  ///
  /// Hands the run back when its actor is not in the table of the system
  /// yet, where the end of the system would not find it.
  pub(crate) fn leave_in_mailbox(self) -> Result<RunRef<C>, Self> {
    match self.mailbox.waiting.leave() {
      | Some(number) => Ok(RunRef::new(self.into_mailbox(), number)),
      | None => Err(self),
    }
  }

  /// Returns the name of a run that waits in the list of the system. The run
  /// draws its number here, unless it has waited in the mailbox before.
  pub(crate) fn name(&mut self) -> RunRef<C> {
    let number = *self.number.get_or_insert_with(|| self.mailbox.waiting.draw());
    RunRef::new(Arc::clone(&self.mailbox), number)
  }

  /// Marks the mailbox of this run idle and drops the run, for a run no
  /// executor took: a later message can reserve the mailbox again.
  pub(crate) fn give_up(self) {
    self.mailbox.set_as_idle();
  }

  /// Returns whether the mailbox of this run has closed.
  pub(crate) fn mailbox_is_closed(&self) -> bool {
    self.mailbox.is_closed()
  }

  /// Returns whether this is a run of `mailbox`.
  pub(crate) fn is_for(&self, mailbox: &Mailbox<C>) -> bool {
    ptr::eq(&*self.mailbox, mailbox)
  }

  /// Returns the mailbox of this run.
  pub(crate) fn mailbox(&self) -> &Arc<Mailbox<C>> {
    &self.mailbox
  }

  /// Returns the executor of the system's pools the mailbox of this run
  /// runs on.
  pub(crate) fn pool_slot(&self) -> Option<usize> {
    self.mailbox.pool_slot()
  }

  /// Returns the address of the mailbox of this run, which tells it apart
  /// from every other mailbox while this run holds it alive.
  pub(crate) fn mailbox_address(&self) -> usize {
    Arc::as_ptr(&self.mailbox) as usize
  }

  /// Runs the mailbox once:
  ///
  /// 1. unless the mailbox is closed, takes the actor out of it, and panics
  ///    when it is not there (invariant I1);
  /// 2. handles the waiting system messages, then normal messages up to the
  ///    throughput and the deadline, with the system messages that arrive
  ///    after each one, until the actor yields;
  /// 3. puts the actor back, unless the mailbox has closed: then the actor
  ///    is dropped, outside every lock;
  /// 4. clears the scheduled bit;
  /// 5. reserves the mailbox again, in case a message came while the bit was
  ///    set.
  ///
  /// `env` is what the run lends the actor, and `budget`, when given, takes
  /// the place of the mailbox's throughput (`run_one` passes one).
  ///
  /// The outcome is [`RunOutcome::Again`] when step 5 won the bit, with the
  /// bit still set, and [`RunOutcome::Idle`] when it lost: nothing is left to
  /// do, or another caller won it and submits the mailbox itself.
  ///
  /// When the actor panics out of the run, steps 3 to 5 still happen, as
  /// they do in the `finally` of Pekko's `Mailbox.run`, and a run won in step 5
  /// goes to the dispatcher. The panic goes on to the caller.
  pub(crate) fn run(mut self, env: &mut C::Env<'_>, budget: Option<Throughput>) -> RunReport<C> {
    let mailbox = &*self.mailbox;
    let mut delivered = 0;
    match mailbox.acquire_cell_for_run() {
      | AcquireCell::Acquired(cell) => {
        let mut guard = RunGuard { mailbox: &self.mailbox, cell: ManuallyDrop::new(cell), finished: false };
        mailbox.process_all_system_messages(&mut guard.cell, env);
        if mailbox.runs_on_calling_thread()
          && !mailbox.is_suspended()
          && !mailbox.ctd_lock.is_held_by(mailbox.queue.calling_context_key())
        {
          mailbox.queue.gather_other_threads();
        }
        delivered = mailbox.process_mailbox(&mut guard.cell, env, budget);
        guard.finished = true;
      },
      | AcquireCell::Closed => {},
      | AcquireCell::Occupied => panic!("two runs of one mailbox at once (invariant I1)"),
    }
    mailbox.set_as_idle();
    let outcome = if mailbox.reserve() {
      self.number = None;
      RunOutcome::Again(self)
    } else {
      RunOutcome::Idle
    };
    RunReport { outcome, delivered }
  }
}

// How a mailbox hands its runs to the dispatcher, and what the system asks of
// a run that waits in it.
impl<C: MailboxCell> Mailbox<C> {
  /// Reserves the mailbox once without waiting on a calling-thread run.
  pub(super) fn schedule_once(mailbox: &Arc<Self>) -> bool {
    Self::try_schedule(mailbox).is_none_or(|run| mailbox.hand_over(ManualTask::Run(run)))
  }

  /// Reserves the mailbox and, when this call wins, hands the run to the
  /// dispatcher. Returns `false` when the dispatcher's executor refused the
  /// ticket of this call twice ([`hand_over`](Self::hand_over)).
  pub(crate) fn schedule(mailbox: &Arc<Self>) -> bool {
    if mailbox.runs_on_calling_thread() {
      return Self::dispatch_calling_thread(mailbox, mailbox.has_system_messages());
    }
    Self::schedule_once(mailbox)
  }

  /// Starts the actor on its dispatcher, once `Create` is queued: the mailbox
  /// joins its balancing team, if it has one, and is scheduled for its first
  /// run (`MessageDispatcher.attach`). Joining before `Create` is queued would
  /// let the team run it for a normal message first.
  ///
  /// Returns `false` when the dispatcher's executor refused the ticket twice
  /// (`Dispatcher.scala:146-171`).
  pub(crate) fn attach(mailbox: &Arc<Self>) -> bool {
    if let Some(team) = &mailbox.team {
      team.join(mailbox);
      // A close that came first found nobody to remove.
      if mailbox.is_closed() {
        team.leave(mailbox);
      }
    }
    Self::schedule(mailbox)
  }

  /// Reserves a run for a message just put on the queue: of this mailbox, or
  /// of an idle one of its balancing team when this one cannot be reserved
  /// (`BalancingDispatcher.dispatch`, `BalancingDispatcher.scala:106-109`).
  pub(crate) fn reserve_for_message(mailbox: &Arc<Self>) -> Option<MailboxRun<C>> {
    Self::try_schedule(mailbox).or_else(|| mailbox.reserve_teammate())
  }

  /// Reserves an idle mailbox of the balancing team when a message is left on
  /// its queue (`teamWork`). A mailbox without a team reserves nothing.
  pub(crate) fn reserve_teammate(&self) -> Option<MailboxRun<C>> {
    let team = self.team.as_ref()?;
    let executor = self.executor();
    let pool = executor.as_ref().and_then(|executor| executor.pool());
    team.reserve_idle(|| pool.zip(self.pool_slot).is_some_and(|(pool, slot)| pool.is_at_full_throttle(slot)))
  }

  /// Hands `task` to the dispatcher of this mailbox. Without one (the system
  /// is gone), the task is dropped here, outside every lock.
  ///
  /// Returns `false` when the dispatcher's executor refused the ticket of this
  /// call twice. The task itself may still run, when another ticket or the end of the
  /// system has taken it. A caller that sends for an actor cell then reports the
  /// receiver ([`SharedTables::report_rejected_send`]), as Pekko catches the
  /// rejection in `actor/dungeon/Dispatch.scala:136-179`.
  ///
  /// The run reserved at the end of another one has no sender, and
  /// [`ManualExecutor::submit_queued`] logs its rejection as uncaught.
  ///
  /// The start of an actor does not report it. Pekko does not catch it there
  /// (`actor/dungeon/Dispatch.scala:130-134`), so it fails the caller of
  /// `context.actorOf`, or the guardian after `system.actorOf`. That is not
  /// done here yet (#2483).
  ///
  /// [`SharedTables::report_rejected_send`]: crate::kernel::executor::SharedTables::report_rejected_send
  pub(crate) fn hand_over(&self, task: ManualTask<C>) -> bool {
    self.executor().is_none_or(|executor| executor.submit(task))
  }

  /// Returns the dispatcher of this mailbox, while its system is alive. The
  /// only place that follows the way back.
  pub(crate) fn executor(&self) -> Option<Arc<ManualExecutor<C>>> {
    self.executor.upgrade()
  }

  /// Lets the run of this mailbox wait in it from now on, as its actor comes
  /// into the table of the system.
  pub(crate) fn enter_table(&self) {
    self.waiting.enter_table();
  }

  /// Returns whether a run waits in the mailbox.
  pub(crate) fn has_waiting_run(&self) -> bool {
    self.waiting.is_waiting()
  }

  /// Takes the run that waits in `mailbox`, for the end of the system.
  pub(crate) fn take_waiting_run(mailbox: &Arc<Self>) -> Option<MailboxRun<C>> {
    mailbox.waiting.take_any().map(|number| MailboxRun::numbered(Arc::clone(mailbox), number))
  }
}

impl<C> Drop for MailboxRun<C> {
  fn drop(&mut self) {
    self.mailbox.release_reservation();
  }
}

// Ends the run when the actor panics out of it, as the `finally` of Pekko's
// `Mailbox.run` does, so that the next run does not find the slot empty and
// panic with I1, and the bit does not stay set.
struct RunGuard<'a, C: MailboxCell> {
  mailbox: &'a Arc<Mailbox<C>>,
  cell: ManuallyDrop<Box<C>>,
  finished: bool,
}

impl<C: MailboxCell> Drop for RunGuard<'_, C> {
  fn drop(&mut self) {
    // SAFETY: `drop` runs once and `self.cell` is never accessed after this take.
    let cell = unsafe { ManuallyDrop::take(&mut self.cell) };
    drop(self.mailbox.release_cell(cell));
    if !self.finished {
      self.mailbox.set_as_idle();
      // Queued, not run here: a calling-thread mailbox would otherwise run
      // again inside the unwind of the run that failed (#259).
      if let Some(run) = Mailbox::try_schedule(self.mailbox) {
        if let Some(executor) = self.mailbox.executor() {
          executor.submit_queued(ManualTask::Run(run));
        }
      }
    }
  }
}
