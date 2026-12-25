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

//! The dispatcher that runs mailboxes when a caller drives it by hand.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::ptr;

use super::manual_queue::ManualQueue;

use crate::kernel::actor::actor_ref::ActorRef;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::WaitDrivers;
use crate::kernel::dispatch::calling_thread::CallingThreadRunner;
use crate::kernel::dispatch::calling_thread::CountedTask;
use crate::kernel::dispatch::calling_thread::Handed;
use crate::kernel::dispatch::calling_thread::ManualTask;
use crate::kernel::dispatch::calling_thread::Queued;
use crate::kernel::dispatch::calling_thread::Turn;
use crate::kernel::dispatch::calling_thread::TurnOf;
use crate::kernel::dispatch::calling_thread::WorkShare;
use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::dispatch::mailbox::MailboxRun;
use crate::kernel::dispatch::mailbox::ReservationTracker;
use crate::kernel::dispatch::mailbox::RunName;
use crate::kernel::dispatch::pool::DispatcherPool;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Envelope;
use crate::kernel::sync::LockCell;
use crate::kernel::sync::SetOnce;
use crate::kernel::sync::{Arc, Weak};
use fraktor_actor_kernel_domain::dispatch::mailbox::RunNumber;
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::Runnable;
use fraktor_actor_port::WakeSignal;

#[cfg(test)]
#[path = "manual_executor_test.rs"]
mod tests;

/// The work of a dispatcher that runs only when its caller drives it
/// (`run_one`, `run_until_idle`), first in, first out.
///
/// Plays the part of Pekko's `CallingThreadDispatcher` for the hand-driven
/// system: a mailbox that wins its
/// scheduled bit is put here as a [`ManualTask::Run`], and the caller's thread
/// takes it out and runs it. A mailbox reaches this only through its `Weak`
/// back-edge (condition 2 of the ownership model's revision). Once its system
/// terminates, it takes no more work.
///
/// The run of a mailbox with an executor passes the list by (#105): it waits
/// in its mailbox, and the executor gets that mailbox (#2480). It comes
/// into the list only when its actor is not in the table of the system yet,
/// or once the end of the system has been asked for, so that a caller that
/// finishes the end finds it there and can run it.
pub(crate) struct ManualExecutor<C> {
  tasks: LockCell<Option<ManualQueue<C>>>,
  signal: Option<Arc<dyn WakeSignal>>,
  key: usize,
  /// The contexts whose blocking waits may drive the system, so that a wait
  /// for a reply from an actor of the system finds them.
  #[cfg(feature = "blocking-api")]
  wait_drivers: Option<Arc<WaitDrivers>>,
  /// The tables of the system this dispatcher belongs to, set once they exist.
  owner: Option<Arc<spin::Once<Weak<SharedTables>>>>,
  /// The dead letters of the system, which a message sent to one of its actors
  /// without a sender names as its sender.
  dead_letters: Weak<ActorRef>,
  /// The executors of the system's dispatchers and the way of their threads
  /// into the system, when its mailboxes run on pools (#256). Pool-backed mailbox runs
  /// wait directly in their mailboxes and never enter this list.
  pool: SetOnce<(DispatcherPool, SlotRunner<C>)>,
  /// Runs a run of a calling-thread mailbox on the thread that reserved it,
  /// or hands it back when that thread cannot hold the system's permit
  /// (#259).
  calling_thread: SetOnce<CallingThreadRunner<C>>,
  /// The count of the system's live work, in which each task that is not a
  /// run has a place from here until it has run.
  reservations: Option<Arc<ReservationTracker>>,
}

impl<C: MailboxCell> ManualExecutor<C> {
  /// Creates an empty dispatcher for the system whose shard key is `key`.
  /// `signal`, when given, is raised whenever the list of work stops being
  /// empty.
  pub(crate) fn new(key: usize, signal: Option<Arc<dyn WakeSignal>>, locks: &dyn LockFactory) -> Self {
    Self {
      tasks: LockCell::new(locks.new_lock(), "ManualExecutor::tasks", Some(ManualQueue::new())),
      signal,
      key,
      #[cfg(feature = "blocking-api")]
      wait_drivers: None,
      owner: None,
      dead_letters: Weak::new(),
      pool: SetOnce::new(),
      calling_thread: SetOnce::new(),
      reservations: None,
    }
  }

  /// Runs the runs of calling-thread mailboxes through `runner` from now on.
  pub(crate) fn install_calling_thread(&self, runner: CallingThreadRunner<C>) {
    drop(self.calling_thread.set(Box::new(runner)));
  }

  /// Returns whether a calling-thread runner has been installed.
  pub(crate) fn has_calling_thread_runner(&self) -> bool {
    self.calling_thread.get().is_some()
  }

  /// Runs the tasks on the executors of `pool` from now on, whose threads come
  /// into the system through `runner`.
  pub(crate) fn install_pool(&self, pool: DispatcherPool, runner: SlotRunner<C>) {
    drop(self.pool.set(Box::new((pool, runner))));
  }

  /// Returns the way from a thread of an executor into the system, when the
  /// system has executors.
  pub(crate) fn slot_runner(&self) -> Option<SlotRunner<C>> {
    self.pool.get().map(|(_, runner)| Arc::clone(runner))
  }

  /// Returns the executors of the system's dispatchers, when it has them.
  pub(crate) fn pool(&self) -> Option<&DispatcherPool> {
    self.pool.get().map(|(pool, _)| pool)
  }

  /// Returns the executor `task` runs on, or `None` when a caller runs it by
  /// hand.
  fn slot_of(&self, task: &ManualTask<C>) -> Option<usize> {
    let pool = self.pool()?;
    match task {
      | ManualTask::Run(run) => run.pool_slot(),
      | ManualTask::Envelope(_) => pool.default_slot(),
      | ManualTask::TerminationCallbacks(_) => None,
    }
  }

  /// The dispatcher, knowing the slot that will hold its system's tables.
  pub(crate) fn with_owner(mut self, owner: Arc<spin::Once<Weak<SharedTables>>>) -> Self {
    self.owner = Some(owner);
    self
  }

  /// The dispatcher, counting its tasks in the live work of its system.
  pub(crate) fn with_reservations(mut self, reservations: Arc<ReservationTracker>) -> Self {
    self.reservations = Some(reservations);
    self
  }

  /// Returns the tables of the system this dispatcher belongs to, while the
  /// system exists.
  pub(crate) fn system_tables(&self) -> Option<Arc<SharedTables>> {
    self.owner.as_ref()?.get()?.upgrade()
  }

  /// The dispatcher, knowing the contexts whose blocking waits may drive its
  /// system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn with_wait_drivers(mut self, wait_drivers: Arc<WaitDrivers>) -> Self {
    self.wait_drivers = Some(wait_drivers);
    self
  }

  /// The dispatcher, knowing the dead letters of its system.
  pub(crate) fn with_dead_letters(mut self, dead_letters: Weak<ActorRef>) -> Self {
    self.dead_letters = dead_letters;
    self
  }

  /// Returns the dead letters of the dispatcher's system, or `None` once the
  /// system is gone.
  pub(crate) fn dead_letters(&self) -> Option<ActorRef> {
    self.dead_letters.upgrade().map(|dead_letters| dead_letters.as_ref().clone())
  }

  /// Returns the contexts whose blocking waits may drive the dispatcher's
  /// system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn wait_drivers(&self) -> Option<Arc<WaitDrivers>> {
    self.wait_drivers.clone()
  }

  /// Returns the shard key of the system this dispatcher belongs to.
  pub(crate) fn key(&self) -> usize {
    self.key
  }

  /// Puts `task` at the end of the list, or hands it to its executor when it
  /// is a run that can wait in its mailbox. After the system has terminated,
  /// or when it is a run of a mailbox that has closed, the task is dropped,
  /// outside the lock.
  ///
  /// The closed check is inside the lock: a stop closes the mailbox and then
  /// takes its runs under the same lock, so a run reserved before the close
  /// and handed over after it cannot stay behind.
  ///
  /// A run of a calling-thread mailbox runs synchronously on this thread under
  /// that actor's per-actor `ctdLock` (`CallingThreadDispatcher.dispatch`,
  /// `CallingThreadDispatcher.scala:144-160`, `:232-246`, `:310-336`, #1831,
  /// #2224); a send from inside the actor's own run never gets here, because
  /// that run holds the mailbox's scheduled bit.
  ///
  /// Returns `false` when the executor refused the ticket of this call twice,
  /// where Pekko's `registerForExecution` throws to the sender
  /// (`Dispatcher.scala:146-171`). A ticket with nothing left to run, because
  /// its mailbox or the system has closed, is no loss, and this returns `true`
  /// for it: `registerForExecution` returns for a closed mailbox without
  /// asking the executor (`Mailbox.scala:255-260`).
  ///
  /// `holder` is the mailbox that the caller holds during this call. When the
  /// task is a run of it, the executor gets the only counted reference that the
  /// hand-over makes.
  pub(crate) fn submit_from(&self, task: ManualTask<C>, holder: Option<&Mailbox<C>>) -> bool {
    let task = match (task, self.calling_thread.get()) {
      // A direct receive (`TestActorRef.receive`) has the cell out on this
      // thread; its run is queued, and the direct receive schedules the
      // mailbox again once it puts the cell back.
      | (ManualTask::Run(run), Some(runner)) if run.mailbox().runs_on_calling_thread() && run.mailbox().has_cell() => {
        match runner.run(run) {
          | Some(run) => ManualTask::Run(run),
          | None => return true,
        }
      },
      | (task, _) => task,
    };
    // A task that the list does not take is dropped, and no executor refused it.
    self.enqueue(task, holder).unwrap_or(true)
  }

  /// Puts `envelope` at the end of the list, for a system whose default
  /// dispatcher has an executor, and hands that executor a ticket for it.
  ///
  /// When the executor refuses the ticket twice, the envelope stays in the
  /// list and the slot keeps the ticket. Only the refusal itself is reported
  /// (`docs/pekko-differences/2446-rejected-send-to-guardian.yaml`).
  ///
  /// # Errors
  ///
  /// Returns the task when the system has terminated, so the caller can send
  /// the envelope to dead letters.
  pub(crate) fn submit_envelope(&self, envelope: Envelope) -> Result<(), ManualTask<C>> {
    self.enqueue(ManualTask::Envelope(envelope), None).map(|_| ())
  }

  /// Puts `task` at the end of the list as [`submit_from`](Self::submit_from) does,
  /// but never runs a calling-thread mailbox on this thread. A run reserved at
  /// the end of another one, also of one that unwinds, goes here: running it
  /// at once would run inside the failure it follows.
  ///
  /// No sender waits for such a run. In Pekko a rejection leaves
  /// `Mailbox.run` (`Mailbox.scala:262-272`) and reaches the uncaught
  /// exception handler of the thread
  /// ([`SharedTables::report_uncaught_rejection`]).
  pub(crate) fn submit_queued(&self, task: ManualTask<C>) {
    if self.enqueue(task, None).unwrap_or(true) {
      return;
    }
    if let Some(shared) = self.system_tables() {
      shared.report_uncaught_rejection();
    }
  }

  /// Gives `task` its place in the count of the system's live work, before it
  /// enters the list. A run has its own already.
  ///
  /// # Errors
  ///
  /// Hands the task back once the end of the system waits for no new work.
  fn counted(&self, task: ManualTask<C>) -> Result<CountedTask<C>, ManualTask<C>> {
    let share = match (&task, &self.reservations) {
      | (ManualTask::Run(_), _) | (_, None) => None,
      | (_, Some(reservations)) => match WorkShare::take(reservations) {
        | None => return Err(task),
        | share => share,
      },
    };
    Ok(CountedTask::new(share, task))
  }

  /// Queues termination callbacks and final completion for a system whose
  /// default dispatcher has no pool executor.
  pub(crate) fn submit_termination_callbacks(
    &self,
    callbacks: Vec<Box<dyn FnOnce() + Send + 'static>>,
  ) -> Result<bool, ManualTask<C>> {
    let queued = self.queue(ManualTask::TerminationCallbacks(callbacks), None);
    self.follow_up(queued)
  }

  /// Returns whether the executor of `task` took it, `false` after it refused
  /// twice.
  ///
  /// A caller without the mailbox of the run at hand, such as a run that leaves
  /// messages, makes one more reference here for the case that the executor
  /// refuses.
  ///
  /// # Errors
  ///
  /// Returns `task` when the list does not take it. The caller drops it, or
  /// sends it elsewhere, outside the lock.
  fn enqueue(&self, task: ManualTask<C>, holder: Option<&Mailbox<C>>) -> Result<bool, ManualTask<C>> {
    let slot = self.slot_of(&task);
    let (run, slot) = match (task, slot) {
      | (ManualTask::Run(run), Some(slot)) => (run, slot),
      | (task, _) => return self.follow_up(self.queue(task, slot)),
    };
    match holder.filter(|mailbox| run.is_for(mailbox)) {
      | Some(mailbox) => self.enqueue_run(run, slot, mailbox),
      | None => {
        let mailbox = Arc::clone(run.mailbox());
        self.enqueue_run(run, slot, &mailbox)
      },
    }
  }

  /// Leaves `run` in its mailbox and hands the mailbox to the executor of
  /// `slot` (`Dispatcher.scala:146-171`). `mailbox` is the mailbox of the run,
  /// which the caller keeps for a refusal. A run that cannot wait in its
  /// mailbox goes to the list.
  ///
  /// # Errors
  ///
  /// As for [`enqueue`](Self::enqueue).
  fn enqueue_run(&self, run: MailboxRun<C>, slot: usize, mailbox: &Mailbox<C>) -> Result<bool, ManualTask<C>> {
    match Self::keep_in_mailbox(run) {
      | Ok((handed, number)) => {
        Ok(self.dispatch(slot, Some((RunName::new(mailbox, number), Mailbox::into_task(handed)))))
      },
      | Err(run) => self.follow_up(self.queue(ManualTask::Run(run), Some(slot))),
    }
  }

  /// Puts `envelope` at the end of the list, and returns what follows, which
  /// the caller hands to [`follow_up`](Self::follow_up).
  ///
  /// Only what follows calls out of the system. A caller that keeps other
  /// threads waiting lets them go in between (#2628).
  pub(crate) fn queue_envelope(&self, envelope: Envelope) -> Queued<C> {
    let task = ManualTask::Envelope(envelope);
    let slot = self.slot_of(&task);
    self.queue(task, slot)
  }

  fn queue(&self, task: ManualTask<C>, slot: Option<usize>) -> Queued<C> {
    let task = match self.counted(task) {
      | Ok(task) => task,
      | Err(refused) => return Queued::Refused(CountedTask::new(None, refused)),
    };
    self.tasks.with(|tasks| match tasks {
      | Some(_) if matches!(&*task, ManualTask::Run(run) if run.mailbox_is_closed()) => Queued::Refused(task),
      | Some(queue) => {
        let was_ready = slot.is_some() || self.drivable(queue);
        queue.push(task);
        Queued::taken(slot, !was_ready && self.drivable(queue))
      },
      | None => Queued::Refused(task),
    })
  }

  /// Hands the executor a ticket for the queued task, or wakes who waits for
  /// work to drive.
  ///
  /// Returns `false` when the executor refused the ticket twice, as
  /// [`submit_from`](Self::submit_from) does.
  ///
  /// # Errors
  ///
  /// Returns the task that the list has refused. The caller drops it, or sends
  /// it elsewhere.
  pub(crate) fn follow_up(&self, queued: Queued<C>) -> Result<bool, ManualTask<C>> {
    match queued {
      | Queued::Ticket(slot) => return Ok(self.dispatch(slot, None)),
      | Queued::Wake => self.notify(),
      | Queued::Nothing => self.wake_sleepers(),
      | Queued::Refused(task) => return Err(task.into_task()),
    }
    Ok(true)
  }

  /// Leaves `run` in its mailbox and returns the mailbox, for the executor, and
  /// the number of the run, or hands the run back when its mailbox has already
  /// closed.
  fn keep_in_mailbox(run: MailboxRun<C>) -> Result<(Arc<Mailbox<C>>, RunNumber), MailboxRun<C>> {
    let (mailbox, number) = run.leave_in_mailbox()?;
    Self::look_again(mailbox, number)
  }

  /// Looks at the close of the mailbox once more after the run `number` was
  /// left in `mailbox`. When the close has taken the run, the mailbox is
  /// returned all the same.
  fn look_again(mailbox: Arc<Mailbox<C>>, number: RunNumber) -> Result<(Arc<Mailbox<C>>, RunNumber), MailboxRun<C>> {
    if !mailbox.is_closed_after_leave() {
      return Ok((mailbox, number));
    }
    match Mailbox::claim(mailbox, number) {
      | Ok(run) => Err(run),
      | Err(mailbox) => Ok((mailbox, number)),
    }
  }

  /// Hands the executor of `slot` the mailbox `handed` with the name of its
  /// run, or a ticket for other work that waits in the list, and the parked
  /// tickets again, as the list may have changed. Returns `false` when the
  /// executor refused what waits from now on, as
  /// [`submit_from`](Self::submit_from) does.
  fn dispatch(&self, slot: usize, handed: Option<(RunName<'_, C>, Runnable)>) -> bool {
    let handed = self.hand_over(slot, handed);
    if handed == Handed::Taken {
      self.hand_parked_tickets_over();
    }
    self.wake_sleepers();
    handed != Handed::Refused
  }

  /// Hands the executor of `slot` one task, as [`dispatch`](Self::dispatch)
  /// does without handing the parked tickets over, and returns what became of
  /// it.
  ///
  /// When it refuses twice the refusal is reported, this call looks after the
  /// end of the system (`DispatcherPool::finish_rejection`), and the task the
  /// ticket was for loses its ticket. If the task is the run `named` and still
  /// waits, it is taken back and its mailbox's scheduled bit lowered, so that
  /// a later message can schedule it again, as Pekko's
  /// `Dispatcher.registerForExecution` sets the refused mailbox idle (I15).
  /// A run that is gone is left alone, and so is a newer one that waits instead
  /// (#1564). The slot then keeps the ticket it is owed, as it does for a
  /// refused ticket of the list, so that every task in the list keeps one.
  ///
  /// The refusal is not reported once the ticket has nothing left to run,
  /// because the mailbox of the run `named` or the whole list has closed. In
  /// Pekko an executor cannot refuse a closed mailbox: none is handed to it
  /// (`Mailbox.scala:255-260`), and one that was closes only in its own run
  /// (`dungeon/FaultHandling.scala:247-276`, `AbstractDispatcher.scala:279-285`).
  /// Here the end of the system takes over the runs that still wait for their
  /// tickets, and a fatal end closes the mailboxes itself (#2628). This call
  /// asks after the refusal, so a mailbox that closes in between is silent too.
  /// Whoever closes it takes care of what it holds.
  fn hand_over(&self, slot: usize, handed: Option<(RunName<'_, C>, Runnable)>) -> Handed {
    let Some((pool, runner)) = self.pool.get() else {
      return Handed::Unneeded;
    };
    let (named, task) = match handed {
      | Some((named, mailbox)) => (Some(named), mailbox),
      | None => {
        let runner = Arc::clone(runner);
        (None, Runnable::new(move || runner(slot, None)))
      },
    };
    let accepted = {
      let mut handing = RecoverHandOver { pool, slot, named, accepted: false, refused: false };
      handing.accepted = pool.dispatch(slot, task);
      handing.refused = !handing.accepted;
      handing.accepted
    };
    if accepted {
      return Handed::Taken;
    }
    let handed = if self.has_closed_for(named) { Handed::Unneeded } else { Handed::Refused };
    pool.finish_rejection(handed == Handed::Refused);
    handed
  }

  fn has_closed_for(&self, named: Option<RunName<'_, C>>) -> bool {
    named.is_some_and(|named| named.mailbox().is_closed_after_leave()) || self.tasks.with(|tasks| tasks.is_none())
  }

  /// Takes the first runnable task that no pool executor runs.
  pub(crate) fn pop(this: &Arc<Self>) -> Option<ReadyTask<C>> {
    Self::pop_where(this, Some(None), false)
  }

  /// Takes the first runnable task that no pool executor runs and that handles
  /// [work of the system](ManualTask::is_system_work), and leaves the tasks
  /// before it in the list.
  pub(crate) fn pop_system_work(this: &Arc<Self>) -> Option<ReadyTask<C>> {
    Self::pop_where(this, Some(None), true)
  }

  /// Takes the first runnable task, also one an executor of the pools runs,
  /// for a caller that must finish the work itself, as a termination does.
  pub(crate) fn pop_any(this: &Arc<Self>) -> Option<ReadyTask<C>> {
    Self::pop_where(this, None, false)
  }

  /// Returns whether [`pop_any`](Self::pop_any) finds a task now.
  pub(crate) fn has_any_runnable(&self) -> bool {
    let pooled = self.pool().is_some();
    self.tasks.with(|tasks| tasks.as_ref().is_some_and(|queue| queue.first_runnable(pooled).is_some()))
  }

  /// Takes the first runnable task of the executor `slot` of the pools, for a
  /// ticket of that executor.
  pub(crate) fn pop_for(this: &Arc<Self>, slot: usize) -> Option<ReadyTask<C>> {
    Self::pop_where(this, Some(Some(slot)), false)
  }

  /// Takes the first runnable task whose executor slot is `slot`, `Some(None)`
  /// selecting the tasks a caller drives by hand, or any task when `slot` is
  /// `None`. A system without pools has only tasks a caller drives.
  /// With `system_work_only`, a task that handles no work of the system is
  /// passed over.
  fn pop_where(this: &Arc<Self>, slot: Option<Option<usize>>, system_work_only: bool) -> Option<ReadyTask<C>> {
    let pooled = this.pool().is_some();
    let (task, turn) = this.tasks.with(|tasks| {
      let queue = tasks.as_mut()?;
      let index = match slot {
        | Some(slot) if pooled || system_work_only => queue
          .runnable_index_where(&|task| this.slot_of(task) == slot && (!system_work_only || task.is_system_work()))?,
        | _ => queue.first_runnable(pooled)?,
      };
      let task = queue.remove(index)?;
      let turn = ManualQueue::recipient_of(&task).filter(|_| this.slot_of(&task).is_some()).map(|recipient| {
        queue.busy_recipients.insert(recipient);
        TurnOf::Recipient(recipient)
      });
      Some((task, turn))
    })?;
    Some((task, turn.map(|of| Turn::new(this, of))))
  }

  /// Returns whether a task a caller can drive by hand is runnable.
  pub(crate) fn has_runnable(&self) -> bool {
    self.tasks.with(|tasks| tasks.as_ref().is_some_and(|queue| self.drivable(queue)))
  }

  /// Returns whether `queue` holds a runnable task no executor runs, the
  /// work a waiting caller is told about. Without pools every task is.
  fn drivable(&self, queue: &ManualQueue<C>) -> bool {
    if self.pool().is_none() {
      return queue.has_runnable();
    }
    queue.runnable_index_where(&|task| self.slot_of(task).is_none()).is_some()
  }

  pub(super) fn finish_turn(&self, of: TurnOf) -> bool {
    let ready = self.tasks.with(|tasks| {
      let Some(queue) = tasks else { return false };
      let was_ready = self.drivable(queue);
      let TurnOf::Recipient(recipient) = of;
      queue.busy_recipients.remove(&recipient);
      !was_ready && self.drivable(queue)
    });
    self.hand_parked_tickets_over();
    self.wake_sleepers();
    ready
  }

  pub(crate) fn notify(&self) {
    if let Some(signal) = &self.signal {
      signal.notify();
    }
    self.wake_sleepers();
    self.hand_parked_tickets_over();
  }

  /// Wakes the callers that wait for the end of the system.
  fn wake_sleepers(&self) {
    if let Some(reservations) = &self.reservations {
      reservations.wake();
    }
  }

  /// Hands the tickets that found nothing they could run to their
  /// executors again, one at a time in this loop and only for a slot that
  /// now has a runnable task (#256). A ticket stays kept until it is handed over, so
  /// one whose handing unwinds loses none of the others, and a slot with
  /// nothing runnable keeps its tickets instead of running them in vain.
  pub(crate) fn hand_parked_tickets_over(&self) {
    let Some(pool) = self.pool() else {
      return;
    };
    // Snapshot each slot's parked count so a ticket that defers and re-parks
    // itself on the same thread (#1630) cannot spin this loop.
    let mut remaining = pool.parked_counts();
    if remaining.is_empty() {
      return;
    }
    // A slot whose executor refuses keeps its ticket again; the pass goes on
    // with the other slots, and the next change hands that one over again.
    let mut refused = Vec::new();
    loop {
      let ready = self.tasks.with(|tasks| {
        let queue = tasks.as_ref()?;
        remaining.iter().find_map(|&(slot, left)| {
          (left > 0
            && !refused.contains(&slot)
            && queue.runnable_index_where(&|task| self.slot_of(task) == Some(slot)).is_some())
          .then_some(slot)
        })
      });
      let Some(slot) = ready.filter(|slot| pool.unpark(*slot)) else {
        return;
      };
      if let Some((_, left)) = remaining.iter_mut().find(|(s, _)| *s == slot) {
        *left -= 1;
      }
      if self.hand_over(slot, None) != Handed::Taken {
        refused.push(slot);
      }
    }
  }

  /// Keeps the ticket of `slot` that found nothing it could run while the
  /// list holds tasks of the slot, and hands it over again at once if one of
  /// them became runnable meanwhile.
  pub(crate) fn park_ticket(&self, slot: usize) {
    let Some(pool) = self.pool() else {
      return;
    };
    let queued = self.tasks.with(|tasks| {
      tasks.as_ref().is_some_and(|queue| queue.tasks.iter().any(|task| self.slot_of(task) == Some(slot)))
    });
    if !queued {
      return;
    }
    pool.park(slot);
    let runnable = self.tasks.with(|tasks| {
      tasks.as_ref().is_some_and(|queue| queue.runnable_index_where(&|task| self.slot_of(task) == Some(slot)).is_some())
    });
    if runnable {
      self.hand_parked_tickets_over();
    }
  }

  /// Gives a restarting parent's run priority at the front of the manual queue.
  pub(crate) fn prioritize_run(&self, mailbox: &Mailbox<C>) {
    self.tasks.with(|tasks| {
      let Some(queue) = tasks.as_mut().filter(|_| !mailbox.is_closed()) else { return };
      let Some(index) =
        queue.tasks.iter().position(|task| matches!(&**task, ManualTask::Run(run) if run.is_for(mailbox)))
      else {
        return;
      };
      if let Some(task) = queue.tasks.remove(index) {
        queue.tasks.push_front(task);
      }
    });
  }

  /// Takes the runs of `mailbox` that wait in the list, for a mailbox that
  /// has closed. The caller drops them outside the lock.
  ///
  /// The list is searched only when it holds a run of `mailbox`. An actor
  /// usually stops inside its own run, whose reservation is out of the list
  /// while it runs, so most stops find nothing to take and leave the list as
  /// it is without walking it.
  pub(crate) fn take_runs_of(&self, mailbox: &Mailbox<C>) -> Vec<CountedTask<C>> {
    self.tasks.with(|tasks| {
      let mut taken = Vec::new();
      let Some(queue) = tasks else {
        return taken;
      };
      if queue.queued_runs.remove(&mailbox_address(mailbox)).is_none() {
        return taken;
      }
      let tasks = &mut queue.tasks;
      let mut kept = VecDeque::with_capacity(tasks.len());
      for task in tasks.drain(..) {
        match &*task {
          | ManualTask::Run(run) if run.is_for(mailbox) => taken.push(task),
          | _ => kept.push_back(task),
        }
      }
      *tasks = kept;
      taken
    })
  }

  /// Returns whether `mailbox` currently has a run parked in the mailbox or in
  /// this executor's queue.
  pub(crate) fn has_queued_run_for(&self, mailbox: &Mailbox<C>) -> bool {
    mailbox.has_waiting_run()
      || self
        .tasks
        .with(|tasks| tasks.as_ref().is_some_and(|queue| queue.queued_runs.contains_key(&mailbox_address(mailbox))))
  }

  /// Takes every task and refuses any later one, for a system that
  /// terminates. The caller drops them outside the lock.
  pub(crate) fn close(&self) -> VecDeque<CountedTask<C>> {
    self.tasks.with(Option::take).map(|queue| queue.tasks).unwrap_or_default()
  }
}

/// Lets a thread of the executor of a slot into the system. It runs the run that
/// waits in the mailbox it brings. Without a mailbox, or when somebody else has
/// taken the run there, it runs the first runnable task of the slot in the list.
pub(crate) type SlotRunner<C> = Arc<dyn Fn(usize, Option<Arc<Mailbox<C>>>) + Send + Sync>;

/// Recovers a run when the executor refuses its mailbox or unwinds.
///
/// On a rejection (`refused == true`), taking back the named run calls
/// `set_as_idle()` to clear `SCHEDULED` so a later message can schedule the
/// mailbox again (`Dispatcher.scala:159-165`). When `execute` unwinds with
/// anything other than a rejection (`refused == false`), the run is taken back
/// and its reservation released *without* `set_as_idle()`, leaving the mailbox
/// scheduled just as Pekko's `Dispatcher.registerForExecution` does (`Dispatcher.scala:146-171`).
struct RecoverHandOver<'a, C: MailboxCell> {
  pool: &'a DispatcherPool,
  slot: usize,
  named: Option<RunName<'a, C>>,
  accepted: bool,
  refused: bool,
}

impl<C: MailboxCell> Drop for RecoverHandOver<'_, C> {
  fn drop(&mut self) {
    if self.accepted {
      return;
    }
    match self.named.filter(|named| named.claim()) {
      | Some(named) => {
        if self.refused {
          named.mailbox().set_as_idle();
        }
        named.mailbox().release_reservation();
      },
      | None => self.pool.park(self.slot),
    }
  }
}

/// Returns the address of `mailbox`, which tells it apart from every other
/// mailbox while a run in the list holds it alive.
fn mailbox_address<C>(mailbox: &Mailbox<C>) -> usize {
  ptr::from_ref(mailbox) as usize
}

/// A task taken out of the list, and the turn it has taken, if it runs in one.
pub(crate) type ReadyTask<C> = (CountedTask<C>, Option<Turn<C>>);
