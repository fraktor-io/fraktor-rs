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
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;
use core::ptr;

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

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
use crate::kernel::dispatch::mailbox::RunRef;
use crate::kernel::dispatch::pool::DispatcherPool;
use crate::kernel::dispatch::pool::Ticket;
use crate::kernel::executor::SettleAttention;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Envelope;
use crate::kernel::sync::LockCell;
use crate::kernel::sync::SetOnce;
use crate::kernel::sync::{Arc, Weak};
use fraktor_actor_port::sync::LockFactory;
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
/// in its mailbox, and the ticket this hands the executor names it. It comes
/// into the list only when its actor is not in the table of the system yet,
/// or once the end of the system has been asked for, so that a caller that
/// finishes the end finds it there and can run it.
pub(crate) struct ManualExecutor<C> {
  tasks: LockCell<Option<ManualQueue<C>>>,
  user_guardian: Option<(u64, u32)>,
  signal: Option<Arc<dyn WakeSignal>>,
  key: usize,
  pending_dwms: AtomicUsize,
  /// The contexts whose blocking waits may drive the system, so that a wait
  /// for a reply from an actor of the system finds them.
  #[cfg(feature = "blocking-api")]
  wait_drivers: Option<Arc<WaitDrivers>>,
  /// The tables of the system this dispatcher belongs to, set once they exist.
  owner: Option<Arc<spin::Once<Weak<SharedTables>>>>,
  /// The dead letters of the system, which a message sent to one of its actors
  /// without a sender names as its sender.
  dead_letters: Weak<ActorRef>,
  /// The executors of the system's dispatchers and how to make a ticket for
  /// them, when its mailboxes run on pools (#256). A task of theirs in this
  /// list is run by a ticket on its dispatcher's executor; a caller that
  /// drives the system by hand runs only the tasks of no executor.
  pool: SetOnce<(DispatcherPool, TicketMaker<C>)>,
  /// Runs a run of a calling-thread mailbox on the thread that reserved it,
  /// or hands it back when that thread cannot hold the system's permit
  /// (#259).
  calling_thread: SetOnce<CallingThreadRunner<C>>,
  /// Whether the end of the system has been asked for.
  attention: Arc<SettleAttention>,
  /// Set once the termination of the system drives the work of the
  /// executors by hand: a run an executor refuses then stays for it.
  driven_by_hand: AtomicBool,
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
      user_guardian: None,
      signal,
      key,
      pending_dwms: AtomicUsize::new(0),
      #[cfg(feature = "blocking-api")]
      wait_drivers: None,
      owner: None,
      dead_letters: Weak::new(),
      pool: SetOnce::new(),
      calling_thread: SetOnce::new(),
      attention: Arc::new(SettleAttention::new()),
      driven_by_hand: AtomicBool::new(false),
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

  /// Runs the tasks on the executors of `pool` from now on, by the tickets
  /// that `ticket` makes.
  pub(crate) fn install_pool(&self, pool: DispatcherPool, ticket: TicketMaker<C>) {
    drop(self.pool.set(Box::new((pool, ticket))));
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
      | _ => pool.default_slot(),
    }
  }

  /// The dispatcher, knowing the slot that will hold its system's tables.
  pub(crate) fn with_owner(mut self, owner: Arc<spin::Once<Weak<SharedTables>>>) -> Self {
    self.owner = Some(owner);
    self
  }

  /// The dispatcher, knowing where its system records that its end has been
  /// asked for.
  pub(crate) fn with_attention(mut self, attention: Arc<SettleAttention>) -> Self {
    self.attention = attention;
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

  pub(crate) fn with_user_guardian(mut self, guardian: (u64, u32)) -> Self {
    self.user_guardian = Some(guardian);
    self.tasks.with(|tasks| {
      if let Some(queue) = tasks {
        queue.user_guardian = Some(guardian);
      }
    });
    self
  }

  /// Returns the shard key of the system this dispatcher belongs to.
  pub(crate) fn key(&self) -> usize {
    self.key
  }

  /// Records one `DeathWatchNotification` enqueued into a mailbox this dispatcher runs.
  pub(crate) fn inc_pending_dwms(&self) {
    self.pending_dwms.fetch_add(1, Ordering::Relaxed);
  }

  /// Releases one pending `DeathWatchNotification` after it is handled or drained.
  pub(crate) fn dec_pending_dwms(&self) {
    self.pending_dwms.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| Some(n.saturating_sub(1))).ok();
  }

  /// Returns the number of `DeathWatchNotification`s currently queued for this dispatcher.
  pub(crate) fn pending_dwms(&self) -> usize {
    self.pending_dwms.load(Ordering::Relaxed)
  }

  /// Clears the pending `DeathWatchNotification` count when the system stops.
  pub(crate) fn clear_pending_dwms(&self) {
    self.pending_dwms.store(0, Ordering::Relaxed);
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
  pub(crate) fn submit(&self, task: ManualTask<C>) -> bool {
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
    self.enqueue(task).unwrap_or(true)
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
    self.enqueue(ManualTask::Envelope(envelope)).map(|_| ())
  }

  /// Puts `task` at the end of the list as [`submit`](Self::submit) does,
  /// but never runs a calling-thread mailbox on this thread. A run reserved at
  /// the end of another one, also of one that unwinds, goes here: running it
  /// at once would run inside the failure it follows.
  ///
  /// No sender waits for such a run. In Pekko a rejection leaves
  /// `Mailbox.run` (`Mailbox.scala:262-272`) and reaches the uncaught
  /// exception handler of the thread
  /// ([`SharedTables::report_uncaught_rejection`]).
  pub(crate) fn submit_queued(&self, task: ManualTask<C>) {
    if self.enqueue(task).unwrap_or(true) {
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

  /// Returns whether the executor of `task` took its ticket, `false` after it
  /// refused twice.
  ///
  /// # Errors
  ///
  /// Returns `task` when the list does not take it. The caller drops it, or
  /// sends it elsewhere, outside the lock.
  fn enqueue(&self, task: ManualTask<C>) -> Result<bool, ManualTask<C>> {
    let slot = self.slot_of(&task);
    let (task, named) = match (task, slot) {
      | (ManualTask::Run(run), Some(slot)) => match self.keep_in_mailbox(run) {
        | Ok(named) => {
          return Ok(self.dispatch(slot, Some(&named)));
        },
        | Err(mut run) => {
          let named = run.name();
          (ManualTask::Run(run), Some(named))
        },
      },
      | (task, _) => (task, None),
    };
    let queued = self.queue(task, slot);
    self.follow_up(queued, named.as_ref())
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

  /// Hands the executor a ticket for the queued task, the run `named` if it
  /// has a name, or wakes who waits for work to drive.
  ///
  /// Returns `false` when the executor refused the ticket twice, as
  /// [`submit`](Self::submit) does.
  ///
  /// # Errors
  ///
  /// Returns the task that the list has refused. The caller drops it, or sends
  /// it elsewhere.
  pub(crate) fn follow_up(&self, queued: Queued<C>, named: Option<&RunRef<C>>) -> Result<bool, ManualTask<C>> {
    match queued {
      | Queued::Ticket(slot) => return Ok(self.dispatch(slot, named)),
      | Queued::Wake => self.notify(),
      | Queued::Nothing => {},
      | Queued::Refused(task) => return Err(task.into_task()),
    }
    Ok(true)
  }

  /// Leaves `run` in its mailbox and returns its name for the ticket, or
  /// hands the run back when it has to wait in the list.
  fn keep_in_mailbox(&self, run: MailboxRun<C>) -> Result<RunRef<C>, MailboxRun<C>> {
    if self.attention.is_end_raised() {
      return Err(run);
    }
    self.look_again(run.leave_in_mailbox()?)
  }

  /// Looks at the close of the mailbox and at the end once more, after the
  /// run `named` was left in its mailbox.
  ///
  /// Whoever closes the mailbox or drives the end takes the run there, and
  /// records that it has begun before it looks. So when this call finds one
  /// of them begun and the run still in the mailbox, nobody else may come for
  /// it, and this call hands the run back. When the run is gone, its name is
  /// returned all the same, because the run may be in the list now and need
  /// the ticket.
  fn look_again(&self, named: RunRef<C>) -> Result<RunRef<C>, MailboxRun<C>> {
    if !named.mailbox_is_closed() && !self.attention.is_end_raised() {
      return Ok(named);
    }
    match named.claim() {
      | Ok(run) => Err(run),
      | Err(named) => Ok(named),
    }
  }

  /// Hands the executor of `slot` a ticket for a task that waits from now on,
  /// the run `named` if it has a name, and the parked tickets again, as the
  /// list may have changed. Returns `false` when the executor refused the
  /// ticket of the task that waits from now on, as [`submit`](Self::submit)
  /// does.
  fn dispatch(&self, slot: usize, named: Option<&RunRef<C>>) -> bool {
    let handed = self.hand_over(slot, named);
    if handed == Handed::Taken {
      self.hand_parked_tickets_over();
    }
    self.wake_sleepers();
    handed != Handed::Refused
  }

  /// Hands the executor of `slot` one ticket, as [`dispatch`](Self::dispatch)
  /// does without handing the parked tickets over, and returns what became of
  /// it.
  ///
  /// When it refuses twice the refusal is reported, this call looks after the
  /// end of the system (`DispatcherPool::finish_rejection`), and the task the
  /// ticket was for loses its ticket. If the task is the run `named` and still
  /// waits, it is taken back and its mailbox's scheduled bit lowered, so that
  /// a later message can schedule it again, as Pekko's
  /// `Dispatcher.registerForExecution` sets the refused mailbox idle (I15).
  /// Another ticket of the slot may have run it from the list already,
  /// though, and then the task left without a ticket is another one. The slot
  /// then keeps the ticket it is owed, as does a refused ticket that names no
  /// run and a refusal while the termination drives the list by hand, so that
  /// every waiting task keeps a ticket and no newer run is taken back (#1564).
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
  fn hand_over(&self, slot: usize, named: Option<&RunRef<C>>) -> Handed {
    let Some((pool, ticket)) = self.pool.get() else {
      return Handed::Unneeded;
    };
    let accepted = {
      let mut handing = RecoverHandOver { manual: self, pool, slot, named, accepted: false, refused: false };
      handing.accepted = pool.dispatch(slot, ticket(slot, named.cloned()));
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

  fn has_closed_for(&self, named: Option<&RunRef<C>>) -> bool {
    named.is_some_and(RunRef::mailbox_is_closed) || self.tasks.with(|tasks| tasks.is_none())
  }

  /// Lets every run an executor refuses stay in the list from now on, for
  /// the termination of the system, which drives them by hand.
  pub(crate) fn drive_by_hand(&self) {
    self.driven_by_hand.store(true, Ordering::Release);
  }

  /// Moves the runs that wait in `mailboxes` to the end of the list, for a
  /// caller that finishes the end of the system. A run leaves its mailbox and
  /// enters the list in one section, so nobody who reads the list misses it.
  ///
  /// Returns the runs the list refuses, those of a closed mailbox and every
  /// run once the list has closed. The caller drops them outside its locks.
  pub(crate) fn gather<'a>(&self, mailboxes: impl Iterator<Item = &'a Arc<Mailbox<C>>>) -> Vec<MailboxRun<C>>
  where
    C: 'a,
  {
    let mut refused = Vec::new();
    for mailbox in mailboxes.filter(|mailbox| mailbox.has_waiting_run()) {
      refused.extend(self.tasks.with(|tasks| {
        let run = Mailbox::take_waiting_run(mailbox)?;
        match tasks {
          | Some(queue) if !run.mailbox_is_closed() => {
            queue.push(run.into());
            None
          },
          | _ => Some(run),
        }
      }));
    }
    refused
  }

  /// Inserts a failed child's notice at its place among the guardian's turns.
  /// After the system has terminated, it is dropped, outside the lock.
  pub(crate) fn enqueue_user_failure(&self, task: ManualTask<C>) {
    let slot = self.slot_of(&task);
    let Ok(task) = self.counted(task) else { return };
    let refused = self.tasks.with(|tasks| match tasks {
      | Some(queue) => {
        queue.insert_user_task(task, self.user_guardian);
        None
      },
      | None => Some(task),
    });
    match (refused, slot) {
      | (None, Some(slot)) => {
        self.dispatch(slot, None);
      },
      | (refused, _) => drop(refused),
    }
  }

  /// Puts a top-level child's `Supervise` ahead of the normal messages the
  /// user guardian has yet to take, behind the work that precedes the first
  /// of them, as Pekko's system queue goes ahead of the normal one.
  ///
  /// A failure that arrived behind a normal message stays there, so the
  /// `Supervise` goes ahead of it too: the start of the new child keeps its
  /// place before the guardian's normal messages, which a `PoisonPill` among
  /// them would otherwise overtake.
  pub(crate) fn enqueue_user_supervise(&self, task: ManualTask<C>) {
    let slot = self.slot_of(&task);
    let Ok(task) = self.counted(task) else { return };
    let queued = self.tasks.with(|tasks| match tasks {
      | Some(queue) => {
        let was_ready = slot.is_some() || self.drivable(queue);
        let guardian = self.user_guardian;
        let index = match guardian {
          | Some(key) if queue.holds_envelopes_for(key) => {
            queue.tasks.iter().position(|waiting| waiting.is_user_envelope(guardian)).unwrap_or(queue.tasks.len())
          },
          | _ => queue.tasks.len(),
        };
        queue.count_in(&task);
        queue.tasks.insert(index, task);
        Queued::taken(slot, !was_ready && self.drivable(queue))
      },
      | None => Queued::Refused(task),
    });
    drop(self.follow_up(queued, None));
  }

  /// Puts a child's `Supervise` for the system guardian `guardian` ahead of
  /// the normal messages that guardian has yet to take, as Pekko's system
  /// queue goes ahead of the normal one.
  pub(crate) fn enqueue_system_supervise(&self, task: ManualTask<C>, guardian: (u64, u32)) {
    let slot = self.slot_of(&task);
    let Ok(task) = self.counted(task) else { return };
    let queued = self.tasks.with(|tasks| match tasks {
      | Some(queue) => {
        queue.system_guardian = Some(guardian);
        let was_ready = slot.is_some() || self.drivable(queue);
        let index = if queue.holds_envelopes_for(guardian) {
          queue.tasks.iter().position(|waiting| waiting.is_envelope_for(guardian)).unwrap_or(queue.tasks.len())
        } else {
          queue.tasks.len()
        };
        queue.count_in(&task);
        queue.tasks.insert(index, task);
        Queued::taken(slot, !was_ready && self.drivable(queue))
      },
      | None => Queued::Refused(task),
    });
    drop(self.follow_up(queued, None));
  }

  /// Takes the first runnable task and reserves the guardian's turn, if
  /// needed. A caller that drives a system on pools by hand gets only the
  /// tasks no executor runs, so that every other task runs on the thread of
  /// its dispatcher.
  pub(crate) fn pop(this: &Arc<Self>) -> Option<ReadyTask<C>> {
    Self::pop_where(this, Some(None))
  }

  /// Takes the first runnable task, also one an executor of the pools runs,
  /// for a caller that must finish the work itself, as a termination does.
  pub(crate) fn pop_any(this: &Arc<Self>) -> Option<ReadyTask<C>> {
    Self::pop_where(this, None)
  }

  /// Returns whether [`pop_any`](Self::pop_any) finds a task now.
  pub(crate) fn has_any_runnable(&self) -> bool {
    let pooled = self.pool().is_some();
    self.tasks.with(|tasks| tasks.as_ref().is_some_and(|queue| queue.first_runnable(pooled).is_some()))
  }

  /// Takes the first runnable task of the executor `slot` of the pools, for a
  /// ticket of that executor.
  pub(crate) fn pop_for(this: &Arc<Self>, slot: usize) -> Option<ReadyTask<C>> {
    Self::pop_where(this, Some(Some(slot)))
  }

  /// Takes the first runnable task whose executor slot is `slot`, `Some(None)`
  /// selecting the tasks a caller drives by hand, or any task when `slot` is
  /// `None`. A system without pools has only tasks a caller drives.
  fn pop_where(this: &Arc<Self>, slot: Option<Option<usize>>) -> Option<ReadyTask<C>> {
    let pooled = this.pool().is_some();
    let (task, turn) = this.tasks.with(|tasks| {
      let queue = tasks.as_mut()?;
      let index = match slot {
        | Some(slot) if pooled => queue.runnable_index_where(&|task| this.slot_of(task) == slot)?,
        | _ => queue.first_runnable(pooled)?,
      };
      let task = queue.remove(index)?;
      let turn = if task.is_user_turn(this.user_guardian) {
        queue.user_busy = true;
        Some(TurnOf::User)
      } else {
        // A caller that drives by hand takes one envelope at a time, and a
        // nested drive goes on with the next one, as it always has.
        queue.recipient_of(&task).filter(|_| this.slot_of(&task).is_some()).map(|recipient| {
          queue.busy_recipients.insert(recipient);
          TurnOf::Recipient(recipient)
        })
      };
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

  pub(crate) fn return_run(&self, returned: &AtomicBool) -> bool {
    let ready = self.tasks.with(|tasks| {
      let Some(queue) = tasks else { return false };
      let was_ready = self.drivable(queue);
      returned.store(true, Ordering::Relaxed);
      !was_ready && self.drivable(queue)
    });
    self.hand_parked_tickets_over();
    self.wake_sleepers();
    ready
  }

  pub(super) fn finish_turn(&self, of: TurnOf) -> bool {
    let ready = self.tasks.with(|tasks| {
      let Some(queue) = tasks else { return false };
      let was_ready = self.drivable(queue);
      match of {
        | TurnOf::User => queue.user_busy = false,
        | TurnOf::Recipient(recipient) => {
          queue.busy_recipients.remove(&recipient);
        },
      }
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

  /// Wakes the callers that wait for the end of the system. They run every
  /// task, those of the executors included: an executor whose tickets only the
  /// thread of such a caller runs leaves its tasks to it.
  fn wake_sleepers(&self) {
    if let Some(reservations) = &self.reservations {
      reservations.wake();
    }
  }

  /// Lets the end of the system go on, after a context has given its place in
  /// the count of the live work back without having done any work.
  ///
  /// A drive of the end that finds such a place leaves the end to whoever holds
  /// it. A run goes on with the end where it returns. A sender that has lost the
  /// bit of a mailbox, or whose run no executor takes, does not, because it must
  /// not run the work of the system.
  pub(crate) fn hand_end_on(&self) {
    if !self.reservations.as_ref().is_some_and(|reservations| reservations.end_is_left_alone()) {
      return;
    }
    if let Some(shared) = self.system_tables() {
      shared.hand_end_on();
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

  /// Gives a restarting parent's run priority behind earlier `/user` turns.
  pub(crate) fn prioritize_run(&self, mailbox: &Mailbox<C>) {
    self.tasks.with(|tasks| {
      let Some(queue) = tasks.as_mut().filter(|_| !mailbox.is_closed()) else { return };
      let Some(index) =
        queue.tasks.iter().position(|task| matches!(&**task, ManualTask::Run(run) if run.is_for(mailbox)))
      else {
        return;
      };
      let first =
        queue.tasks.range(..index).rposition(|task| task.is_user_turn(self.user_guardian)).map_or(0, |i| i + 1);
      if let Some(task) = queue.tasks.remove(index) {
        queue.tasks.insert(first, task);
      }
    });
  }

  /// Takes back the run `named`, whose ticket no executor took, wherever it
  /// waits. While the termination drives the list by hand, a run stays there.
  fn take_back(&self, named: &RunRef<C>) -> Option<MailboxRun<C>> {
    let named = match named.clone().claim() {
      | Ok(run) => return Some(run),
      | Err(named) => named,
    };
    if self.driven_by_hand.load(Ordering::Acquire) {
      return None;
    }
    let taken = self.tasks.with(|tasks| {
      let queue = tasks.as_mut()?;
      let index = queue.tasks.iter().position(|task| matches!(&**task, ManualTask::Run(run) if named.names(run)))?;
      queue.remove(index)
    });
    match taken.map(CountedTask::into_task) {
      | Some(ManualTask::Run(run)) => Some(run),
      | _ => None,
    }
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

/// Makes a ticket for the executor of a slot. A ticket that names a run takes
/// that run out of its mailbox. Without a name, or when somebody else has
/// taken the run there, it takes the first runnable task of the slot in the
/// list.
pub(crate) type TicketMaker<C> = Box<dyn Fn(usize, Option<RunRef<C>>) -> Ticket + Send + Sync>;

/// Recovers a ticket when the executor refuses it or unwinds.
///
/// On a rejection (`refused == true`), taking back the named run calls
/// `give_up()` to clear `SCHEDULED` so a later message can schedule the
/// mailbox again (`Dispatcher.scala:159-165`). When `execute` unwinds with
/// anything other than a rejection (`refused == false`), the run is taken back
/// and dropped *without* `set_as_idle()`, leaving the mailbox scheduled just
/// as Pekko's `Dispatcher.registerForExecution` does (`Dispatcher.scala:146-171`).
struct RecoverHandOver<'a, C: MailboxCell> {
  manual: &'a ManualExecutor<C>,
  pool: &'a DispatcherPool,
  slot: usize,
  named: Option<&'a RunRef<C>>,
  accepted: bool,
  refused: bool,
}

impl<C: MailboxCell> Drop for RecoverHandOver<'_, C> {
  fn drop(&mut self) {
    if self.accepted {
      return;
    }
    match self.named.and_then(|named| self.manual.take_back(named)) {
      | Some(run) => {
        if self.refused {
          run.give_up();
        } else {
          drop(run);
        }
        self.manual.hand_end_on();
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

struct ManualQueue<C> {
  tasks: VecDeque<CountedTask<C>>,
  user_busy: bool,
  /// How many runs of each mailbox the list holds, by the mailbox's
  /// address, so that a closing mailbox without a waiting run is told so
  /// without walking the list.
  queued_runs: BTreeMap<usize, usize>,
  /// How many envelopes the list holds for each recipient, so that a
  /// guardian's `Supervise` finds the guardian's first normal message
  /// without walking a list that holds none.
  queued_envelopes: BTreeMap<(u64, u32), usize>,
  /// The `/user` guardian whose turn the list keeps.
  user_guardian: Option<(u64, u32)>,
  /// How many tasks of the list run in the `/user` turn, so that whether
  /// any task can run is known without walking a list whose front waits
  /// for a busy turn.
  user_turn_tasks: usize,
  /// The `/system` guardian, once a child waits for it.
  system_guardian: Option<(u64, u32)>,
  /// The recipients, `/user` aside, to which a thread of the pool delivers
  /// now. A second thread leaves their envelopes in the list, so a recipient
  /// without a mailbox takes what it is sent one at a time and in order, as
  /// an actor does (#2395).
  busy_recipients: BTreeSet<(u64, u32)>,
}

impl<C: MailboxCell> ManualQueue<C> {
  fn new() -> Self {
    Self {
      tasks: VecDeque::new(),
      user_busy: false,
      queued_runs: BTreeMap::new(),
      queued_envelopes: BTreeMap::new(),
      user_guardian: None,
      user_turn_tasks: 0,
      system_guardian: None,
      busy_recipients: BTreeSet::new(),
    }
  }

  /// Returns the recipient without a mailbox whose turn `task` is, for a task
  /// that is not one of the `/user` guardian's.
  fn recipient_of(&self, task: &ManualTask<C>) -> Option<(u64, u32)> {
    match task {
      | ManualTask::Envelope(envelope) => envelope.recipient().map(ActorRef::key),
      | ManualTask::SystemGuardianSupervise(_) => self.system_guardian,
      | _ => None,
    }
  }

  /// Returns whether a thread already delivers to the recipient of `task`.
  fn is_recipient_busy(&self, task: &ManualTask<C>) -> bool {
    !self.busy_recipients.is_empty()
      && self.recipient_of(task).is_some_and(|recipient| self.busy_recipients.contains(&recipient))
  }

  /// Returns whether every task of the list waits for a turn that runs now,
  /// without walking the list.
  fn waits_for_turns(&self) -> bool {
    if self.busy_recipients.is_empty() {
      return false;
    }
    let of_recipients: usize = self.busy_recipients.iter().filter_map(|busy| self.queued_envelopes.get(busy)).sum();
    let of_user = if self.user_busy { self.user_turn_tasks } else { 0 };
    self.tasks.len() <= of_recipients + of_user
  }

  /// Puts `task` at the back of the list.
  fn push(&mut self, task: CountedTask<C>) {
    self.count_in(&task);
    self.tasks.push_back(task);
  }

  /// Takes the task at `index` out of the list.
  fn remove(&mut self, index: usize) -> Option<CountedTask<C>> {
    let task = self.tasks.remove(index)?;
    if task.is_user_turn(self.user_guardian) {
      self.user_turn_tasks -= 1;
    }
    match &*task {
      | ManualTask::Run(run) => Self::count_out(&mut self.queued_runs, run.mailbox_address()),
      | ManualTask::Envelope(envelope) => {
        if let Some(recipient) = envelope.recipient() {
          Self::count_out(&mut self.queued_envelopes, recipient.key());
        }
      },
      | _ => {},
    }
    Some(task)
  }

  fn count_out<K: Ord>(counts: &mut BTreeMap<K, usize>, key: K) {
    if let Some(count) = counts.get_mut(&key) {
      *count -= 1;
      if *count == 0 {
        counts.remove(&key);
      }
    }
  }

  fn count_in(&mut self, task: &ManualTask<C>) {
    if task.is_user_turn(self.user_guardian) {
      self.user_turn_tasks += 1;
    }
    match task {
      | ManualTask::Run(run) => *self.queued_runs.entry(run.mailbox_address()).or_insert(0) += 1,
      | ManualTask::Envelope(envelope) => {
        if let Some(recipient) = envelope.recipient() {
          *self.queued_envelopes.entry(recipient.key()).or_insert(0) += 1;
        }
      },
      | _ => {},
    }
  }

  fn holds_envelopes_for(&self, guardian: (u64, u32)) -> bool {
    self.queued_envelopes.contains_key(&guardian)
  }

  /// Returns whether the first task can be taken now.
  fn front_is_runnable(&self) -> bool {
    self
      .tasks
      .front()
      .is_some_and(|first| !first.is_user_turn(self.user_guardian) || (!self.user_busy && first.is_ready()))
  }

  /// Returns whether any task can be taken now, without walking the list.
  fn has_runnable(&self) -> bool {
    self.front_is_runnable() || self.tasks.len() > self.user_turn_tasks
  }

  fn insert_user_task(&mut self, task: CountedTask<C>, guardian: Option<(u64, u32)>) {
    let index = self.tasks.iter().rposition(|waiting| waiting.is_user_turn(guardian)).map_or(0, |i| i + 1);
    self.count_in(&task);
    self.tasks.insert(index, task);
  }

  /// The first runnable task that `wanted` accepts: a task that is not a
  /// turn of the guardian, or the guardian's first turn when it is ready and
  /// no turn runs. The guardian's turns keep their order among themselves,
  /// whoever runs them. What a busy recipient is sent waits for that delivery
  /// to end. The walk stops at the first match.
  fn runnable_index_where(&self, wanted: &dyn Fn(&ManualTask<C>) -> bool) -> Option<usize> {
    if self.waits_for_turns() {
      return None;
    }
    let mut seen_turn = false;
    for (index, task) in self.tasks.iter().enumerate() {
      let is_turn = task.is_user_turn(self.user_guardian);
      let free = if is_turn { !seen_turn && !self.user_busy && task.is_ready() } else { !self.is_recipient_busy(task) };
      if free && wanted(task) {
        return Some(index);
      }
      seen_turn |= is_turn;
    }
    None
  }

  /// The first task that a caller which runs every task can take now. Without a
  /// pool, only what is sent to `/user` waits for a delivery to end.
  fn first_runnable(&self, pooled: bool) -> Option<usize> {
    if pooled {
      self.runnable_index_where(&|_| true)
    } else if self.front_is_runnable() {
      Some(0)
    } else if self.tasks.len() > self.user_turn_tasks {
      self.tasks.iter().position(|task| !task.is_user_turn(self.user_guardian))
    } else {
      None
    }
  }
}

/// A task taken out of the list, and the turn it has taken, if it runs in one.
pub(crate) type ReadyTask<C> = (CountedTask<C>, Option<Turn<C>>);
