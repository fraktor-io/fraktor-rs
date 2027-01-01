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
use core::time::Duration;

use portable_atomic::{fence, AtomicUsize, Ordering};

use fraktor_actor_port::Runnable;

use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::dispatch::calling_thread::ManualTask;
use crate::kernel::dispatch::mailbox::own_queue::Seat;
use crate::kernel::dispatch::mailbox::AcquireCell;
use crate::kernel::dispatch::mailbox::HandledRun;
use crate::kernel::dispatch::mailbox::Mailbox;
use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::dispatch::mailbox::RunOutcome;
use crate::kernel::dispatch::mailbox::RunReport;
use crate::kernel::dispatch::message_queue::host_can_block;
use crate::kernel::dispatch::pool::{ExecutorLink, SecondRefusal};
use crate::kernel::dispatch::Throughput;
use crate::kernel::sync::{Arc, Entered, ReentrantCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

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
}

impl<C> MailboxRun<C> {
  /// Gives the reservation of the run up without releasing it.
  fn into_mailbox(self) -> Arc<Mailbox<C>> {
    let this = ManuallyDrop::new(self);
    // SAFETY: `this` is never dropped and never read again, so the mailbox
    // moves out once.
    unsafe { ptr::read(&this.mailbox) }
  }
}

impl<C: MailboxCell> MailboxRun<C> {
  pub(crate) fn new(mailbox: Arc<Mailbox<C>>) -> Self {
    Self { mailbox }
  }

  /// Leaves the run in its mailbox and makes that mailbox the task for its
  /// executor, which owns the run from now on. Returns `None` when the mailbox
  /// has closed, where nothing is left to run.
  pub(crate) fn into_task(self) -> Option<Runnable> {
    let mailbox = self.into_mailbox();
    mailbox.waiting.leave();
    if mailbox.is_closed_after_leave() {
      mailbox.give_run_up();
      return None;
    }
    Some(Mailbox::into_task(mailbox))
  }

  /// Hands the run to the dispatcher of its mailbox. Without a dispatcher (the
  /// system is gone), the run is dropped here, outside every lock.
  ///
  /// A mailbox that has been handed over before knows its executor
  /// ([`ExecutorLink`]). Any other one asks the dispatcher.
  ///
  /// Returns the second refusal when the dispatcher's executor refused the mailbox
  /// twice, which is where Pekko throws it (`Dispatcher.scala:159-165`).
  /// A caller that sends for an actor cell then reports the receiver
  /// ([`SharedTables::report_rejected_send`]), as Pekko catches the rejection in
  /// `actor/dungeon/Dispatch.scala:136-179`.
  ///
  /// The run reserved at the end of another one has no sender, and
  /// [`ManualExecutor::submit_queued`] logs its rejection as uncaught.
  ///
  /// The start of an actor does not report it. Pekko does not catch it there
  /// (`actor/dungeon/Dispatch.scala:130-134`), so it fails the caller of
  /// `context.actorOf`, or the guardian after `system.actorOf`.
  ///
  /// [`SharedTables::report_rejected_send`]: crate::kernel::executor::SharedTables::report_rejected_send
  pub(crate) fn hand_over(self) -> Option<SecondRefusal> {
    match self.mailbox.link() {
      | Some(link) => link.hand_over(self),
      | None => {
        let executor = self.mailbox.executor();
        executor.and_then(|executor| executor.submit(ManualTask::Run(self)))
      },
    }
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
  ///    after each one, until the actor yields. The first run of an actor whose
  ///    start is still under way takes no normal message, unless it is a member of a balancing
  ///    team. That one takes what is queued for its teammates, and what is for itself behind the
  ///    system messages of that time;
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
  pub(crate) fn run(self, env: &mut C::Env<'_>, budget: Option<Throughput>) -> RunReport<C> {
    let delivered = self.handle_messages(env, budget, |delivered| delivered);
    self.mailbox.set_as_idle();
    let outcome = if self.mailbox.reserve() { RunOutcome::Again(self) } else { RunOutcome::Idle };
    RunReport { outcome, delivered }
  }

  /// Does steps 1 to 3 of [`run`](Self::run) for a thread that got the mailbox
  /// from its executor, and leaves the mailbox scheduled. The thread does the
  /// rest once it has left the system ([`leave_idle`](Self::leave_idle)).
  ///
  /// `has_follow_up` tells whether the system has work that comes after the run.
  /// It is asked before step 3, so that the run ends as after a panic of the
  /// actor when it unwinds.
  pub(crate) fn handle(self, env: &mut C::Env<'_>, has_follow_up: impl FnOnce() -> bool) -> HandledRun<C> {
    let has_follow_up = self.handle_messages(env, None, |_| has_follow_up());
    HandledRun { run: self, has_follow_up }
  }

  /// Does steps 4 and 5 of [`run`](Self::run) for a thread that has left the
  /// system. Returns the run when it won the bit again, because messages are
  /// left.
  ///
  /// When the user's queue unwinds here, the system is told to end, as it is for
  /// a panic inside it.
  pub(crate) fn leave_idle(self) -> Option<Self> {
    let mut leaving = EndSystemOnUnwind(Some(self));
    let is_left = leaving.0.as_ref().is_some_and(|run| {
      run.mailbox.set_as_idle();
      run.mailbox.reserve()
    });
    leaving.0.take().filter(|_| is_left)
  }

  /// Does steps 1 to 3 of [`run`](Self::run), and asks `last` with the count of
  /// the normal messages at the end of step 2.
  fn handle_messages<R>(&self, env: &mut C::Env<'_>, budget: Option<Throughput>, last: impl FnOnce(usize) -> R) -> R {
    let mailbox = &*self.mailbox;
    match mailbox.acquire_cell_for_run() {
      | AcquireCell::Acquired(cell) => {
        let mut guard = RunGuard { mailbox: &self.mailbox, cell: ManuallyDrop::new(cell), finished: false };
        // Read ahead of the system messages. A run that finds the start at its end then also
        // finds every system message that came before that end, and takes it first
        // (`RepointableActorRef.scala:224-250`, `Mailbox.scala:262-270`, #3932).
        let is_started = mailbox.is_started();
        mailbox.process_all_system_messages(&mut guard.cell, env);
        if mailbox.runs_on_calling_thread()
          && !mailbox.is_suspended()
          && !mailbox.ctd_lock.is_held_by(mailbox.queue.calling_context_key())
        {
          mailbox.queue.gather_other_threads();
        }
        // A member of a balancing team takes what its team has left. What it keeps itself comes to
        // that queue before the start ends, and the run puts that behind the system messages.
        let takes_messages = is_started || mailbox.has_team();
        let delivered =
          if takes_messages { mailbox.process_mailbox(&mut guard.cell, env, budget, is_started) } else { 0 };
        let result = last(delivered);
        guard.finished = true;
        result
      },
      | AcquireCell::Closed => last(0),
      | AcquireCell::Occupied => panic!("two runs of one mailbox at once (invariant I1)"),
    }
  }
}

/// Whether the actor of a mailbox has started and, until then, how many sends have left
/// their messages in the mailbox without asking the dispatcher for a run.
///
/// Both are one word, so a send that meets the start either leaves its run to it or asks
/// for the run itself, and never does both. Pekko has the lock of the `UnstartedCell` for
/// this (`RepointableActorRef.scala:224-250`, `:267-304`).
///
/// Between the two the start hands these sends on. The actor counts as started for its runs
/// then, and the other contexts that send wait for the end of it (#3969).
pub(super) struct StartMark(AtomicUsize);

impl StartMark {
  /// Stands for the actor that has started, in place of a number of sends.
  const STARTED: usize = usize::MAX;

  /// Stands for the actor whose start still hands on what sends have left to it.
  const HANDING_ON: usize = usize::MAX - 1;

  /// The mark of an actor that starts at once.
  pub(super) const fn started() -> Self {
    Self(AtomicUsize::new(Self::STARTED))
  }

  pub(super) fn is_started(&self) -> bool {
    self.0.load(Ordering::Acquire) >= Self::HANDING_ON
  }

  /// Returns whether the start is over, so that a send has nothing to wait for.
  pub(super) fn is_over(&self) -> bool {
    self.0.load(Ordering::Acquire) == Self::STARTED
  }

  /// Returns whether the actor has started, for a run that has just cleared the scheduled
  /// bit. If not, the run leaves what waits to the start.
  ///
  /// The change of the mark then comes before the one of [`publish`](Self::publish). So the
  /// start, and every sender that finds the actor started, sees the cleared bit and can
  /// schedule the mailbox. After a plain load, such a sender could still see the bit set and
  /// leave its message to this run, and nobody would take it.
  pub(super) fn is_started_behind_run(&self) -> bool {
    self.is_started() || self.0.fetch_add(0, Ordering::AcqRel) >= Self::HANDING_ON
  }

  /// Marks the actor as one that has not started. One that is held already keeps the sends left
  /// to its start: whoever made them asks for no run, and there is one `UnstartedCell` from
  /// `initialize` until `point` replaces it (`RepointableActorRef.scala:95-104`, `:112-133`).
  pub(super) fn hold(&self) {
    let before = self.0.compare_exchange(Self::STARTED, 0, Ordering::AcqRel, Ordering::Acquire);
    debug_assert!(before != Err(Self::HANDING_ON), "nobody holds an actor whose start hands on");
  }

  /// Leaves the run for a send to the start of the actor. Returns `false` when the actor
  /// has started meanwhile, and the send asks for its run itself.
  #[cold]
  pub(super) fn leave_send(&self) -> bool {
    let leave = |sends: usize| (sends < Self::HANDING_ON).then(|| sends + 1);
    self.0.fetch_update(Ordering::AcqRel, Ordering::Acquire, leave).is_ok()
  }

  /// Marks the actor as started and returns how many sends have been left to its start.
  /// Their messages are on the queue for whoever reads it next.
  pub(super) fn publish(&self) -> usize {
    match self.0.swap(Self::STARTED, Ordering::AcqRel) {
      | Self::STARTED => 0,
      | sends => sends,
    }
  }

  /// Returns whether no send has been left to the start of the actor so far.
  fn has_no_send(&self) -> bool {
    self.0.load(Ordering::Acquire) == 0
  }

  /// Marks the actor as started unless a send has been left to its start, and returns
  /// whether it did.
  fn publish_if_nothing_waits(&self) -> bool {
    self.0.compare_exchange(0, Self::STARTED, Ordering::AcqRel, Ordering::Acquire).is_ok()
  }

  /// Does what [`publish`](Self::publish) does, but only for the runs of the actor. The start
  /// is not over yet.
  fn begin_handing_on(&self) -> usize {
    self.0.swap(Self::HANDING_ON, Ordering::AcqRel)
  }
}

/// Swaps the started cell in when the start stops handing on, as the `finally` of
/// `replaceWith` does (`RepointableActorRef.scala:247-249`).
struct PublishOnDrop<'a>(&'a StartMark);

impl Drop for PublishOnDrop<'_> {
  fn drop(&mut self) {
    self.0.publish();
  }
}

// How a mailbox hands its runs to the dispatcher, and what the system asks of
// a run that waits in it.
impl<C: MailboxCell> Mailbox<C> {
  /// Reserves the mailbox once without waiting on a calling-thread run.
  pub(super) fn schedule_once(mailbox: &Arc<Self>) -> Option<SecondRefusal> {
    Self::try_schedule(mailbox).and_then(MailboxRun::hand_over)
  }

  /// Ends the start of an actor whose dispatcher has taken its first run: calls `hand_on`
  /// for each send that was left to the start, while other contexts that send wait
  /// (`UnstartedCell.replaceWith`, `RepointableActorRef.scala:224-250`).
  ///
  /// The system messages come first (`:227-240`). Then `replace` hands on the messages that an
  /// attached actor has kept apart from its queue, one at a time (`:242-246`).
  ///
  /// `rest` is what the start of a router hands on besides, and is a part of it.
  pub(super) fn hand_on_sends(
    mailbox: &Arc<Self>,
    replace: impl FnOnce(),
    hand_on: impl Fn(&Arc<Self>),
    rest: Option<impl FnOnce()>,
  ) {
    if rest.is_none() && mailbox.ends_start_with_nothing_waiting() {
      return;
    }
    let _senders_wait = mailbox.enter_start_lock();
    let _started = PublishOnDrop(&mailbox.started);
    let sends = mailbox.started.begin_handing_on();
    let count_kept = || mailbox.unstarted_queue().map_or(0, |unstarted| unstarted.number_kept());
    let kept = if sends == 0 { 0 } else { count_kept() };
    for _ in kept..sends {
      hand_on(mailbox);
    }
    replace();
    if let Some(rest) = rest {
      rest();
    }
  }

  /// Ends the start here when nobody has sent anything to the actor yet, and returns whether it
  /// did. An attached actor takes the lock of the start once for that, as `replaceWith` does to
  /// find both queues of the `UnstartedCell` empty (`RepointableActorRef.scala:224-250`).
  fn ends_start_with_nothing_waiting(&self) -> bool {
    let publish = || self.started.publish_if_nothing_waits();
    match self.unstarted_queue().filter(|unstarted| !unstarted.is_settled()) {
      | Some(unstarted) => {
        self.started.has_no_send() && unstarted.settle_if_nothing_kept(|| self.status.is_closed(), publish)
      },
      | None => publish(),
    }
  }

  /// Does one `step` of a send while the start of this actor can neither begin nor go on
  /// handing on. The look at the start, the queue and the run that is left to the start are
  /// one step so, as under the lock of the `UnstartedCell` (`RepointableActorRef.scala:267-281`,
  /// #3969). Once the start is over, no send takes the lock.
  ///
  /// # Errors
  ///
  /// Hands `item` back, and does nothing with it, when another context holds the lock for
  /// longer than `pekko.actor.unstarted-push-timeout` (`:282-289`).
  pub(super) fn at_start<T, R>(&self, item: T, step: impl FnOnce(T) -> R) -> Result<R, T> {
    if self.started.is_over() {
      return Ok(step(item));
    }
    self.within_start_lock(item, step)
  }

  /// Does the same also when the start of this actor is over.
  #[cold]
  pub(crate) fn within_start_lock<T, R>(&self, item: T, step: impl FnOnce(T) -> R) -> Result<R, T> {
    let Some((lock, limit)) = self.start_lock() else {
      return Ok(step(item));
    };
    let Some(_entered) = lock.enter_within(limit) else {
      return Err(item);
    };
    Ok(step(item))
  }

  /// Takes the lock of the start, however long that takes, for the start itself and for a
  /// system message, which must not be lost (`RepointableActorRef.scala:224-250`, `:292-304`).
  /// Returns `None` on a host that cannot block, where nobody waits.
  pub(crate) fn enter_start_lock(&self) -> Option<Entered<'_, ()>> {
    self.start_lock().map(|(lock, _)| lock.enter())
  }

  /// Returns the lock of the start, and how long a sender waits for it. Whoever needs it first
  /// makes it, unless it came with the `unstarted` queue.
  fn start_lock(&self) -> Option<(&ReentrantCell<()>, Duration)> {
    if let Some(unstarted) = &self.unstarted {
      return unstarted.start_lock();
    }
    if self.start_lock.get().is_none() && host_can_block() {
      let lock = ReentrantCell::by_name(SpinLockFactory.new_lock(), "Mailbox::start_lock", ());
      drop(self.start_lock.set(Box::new(lock)));
    }
    self.start_lock.get().map(|lock| (lock, self.start_wait))
  }

  /// Reserves the mailbox and, when this call wins, hands the run to the
  /// dispatcher. Returns the refusal when the dispatcher's executor refused the
  /// ticket of this call twice ([`MailboxRun::hand_over`]).
  pub(crate) fn schedule(mailbox: &Arc<Self>) -> Option<SecondRefusal> {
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
  /// The caller starts the actor, which need not count as started yet.
  ///
  /// Returns the refusal when the dispatcher's executor refused the ticket twice
  /// (`Dispatcher.scala:146-171`).
  pub(crate) fn attach(mailbox: &Arc<Self>) -> Option<SecondRefusal> {
    if let Some(team) = &mailbox.team {
      team.join(mailbox);
      // A close that came first found nobody to remove.
      if mailbox.is_closed() {
        team.leave(mailbox);
      }
    }
    if mailbox.runs_on_calling_thread() {
      return Self::schedule(mailbox);
    }
    fence(Ordering::SeqCst);
    Self::reserve_run(mailbox).and_then(MailboxRun::hand_over)
  }

  /// Reserves a run for a message just put on the queue: of this mailbox, or
  /// of an idle one of its balancing team when this one cannot be reserved
  /// (`BalancingDispatcher.dispatch`, `BalancingDispatcher.scala:106-109`).
  pub(crate) fn reserve_for_message(mailbox: &Arc<Self>) -> Option<MailboxRun<C>> {
    Self::try_schedule(mailbox).or_else(|| mailbox.reserve_teammate())
  }

  /// Asks for the run of a message that has waited for the start, as a send does.
  pub(crate) fn schedule_for_message(mailbox: &Arc<Self>) -> Option<SecondRefusal> {
    if mailbox.runs_on_calling_thread() {
      return Self::schedule(mailbox);
    }
    Self::reserve_for_message(mailbox).and_then(MailboxRun::hand_over)
  }

  /// Reserves an idle mailbox of the balancing team when a message is left on
  /// its queue (`teamWork`). A mailbox without a team reserves nothing.
  pub(crate) fn reserve_teammate(&self) -> Option<MailboxRun<C>> {
    let team = self.team.as_ref()?;
    let executor = self.executor();
    let pool = executor.as_ref().and_then(|executor| executor.pool());
    team.reserve_idle(|| pool.zip(self.pool_slot).is_some_and(|(pool, slot)| pool.is_at_full_throttle(slot)))
  }

  /// Returns the dispatcher of this mailbox, while its system is alive.
  pub(crate) fn executor(&self) -> Option<Arc<ManualExecutor<C>>> {
    self.executor.upgrade()
  }

  /// Returns what the mailbox keeps of its executor, for one hand-over, or
  /// `None` before the first hand-over and once the mailbox has closed. Only the
  /// holder of the scheduled bit asks. A run on a thread of the executor has the
  /// link out until its mailbox becomes idle.
  pub(crate) fn link(&self) -> Option<Arc<ExecutorLink<C>>> {
    let AcquireCell::Acquired(kept) = self.link.acquire() else {
      return None;
    };
    let link = Arc::clone(&kept);
    // A mailbox that has closed meanwhile does not take it back.
    drop(self.link.release(kept));
    Some(link)
  }

  /// Keeps `link` in place of the one before. A closed mailbox keeps none.
  pub(crate) fn keep_link(&self, link: Arc<ExecutorLink<C>>) {
    let before = self.link.acquire();
    let unkept = self.link.release(Box::new(link));
    drop((before, unkept));
  }

  /// Returns whether a run may wait in the mailbox.
  pub(crate) fn is_in_table(&self) -> bool {
    self.waiting.is_in_table()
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

  /// Takes the run that waits in `mailbox`, for the thread whose task it is.
  /// Returns `None` when a close has taken it.
  pub(crate) fn claim_waiting(mailbox: Arc<Self>) -> Option<MailboxRun<C>> {
    let taken = mailbox.waiting.take();
    taken.then(|| MailboxRun::new(mailbox))
  }

  /// Returns whether the mailbox has closed, for the thread that has just left
  /// a run in it.
  pub(crate) fn is_closed_after_leave(&self) -> bool {
    self.status.is_closed_seq_cst()
  }
}

impl<C> Drop for MailboxRun<C> {
  fn drop(&mut self) {
    self.mailbox.release_reservation();
  }
}

// Tells the system to end when the user's queue unwinds in a thread that has left
// the system, as the thread's uncaught exception handler does in Pekko for a
// fatal error (`ActorSystem.scala:875-898`).
struct EndSystemOnUnwind<C: MailboxCell>(Option<MailboxRun<C>>);

impl<C: MailboxCell> Drop for EndSystemOnUnwind<C> {
  fn drop(&mut self) {
    let Some(run) = self.0.take() else { return };
    let system = run.mailbox.executor().and_then(|executor| executor.system_tables());
    // The run ends before the end is asked for, as after a panic of the actor.
    drop(run);
    if let Some(system) = system {
      system.end_for_escaped_panic();
    }
  }
}

// Ends the run when the actor panics out of it, as the `finally` of Pekko's
// `Mailbox.run` does, so that the next run does not find the slot empty and
// panic with I1, and the bit does not stay set.
//
// On a thread of an executor the link of the mailbox is out as well, and goes
// with the thread. The next hand-over learns the executor again, as the first
// one did.
struct RunGuard<'a, C: MailboxCell> {
  mailbox: &'a Arc<Mailbox<C>>,
  cell: ManuallyDrop<Box<Seat<C>>>,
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
