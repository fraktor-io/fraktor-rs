// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Failures whose `Drop` panics, at each place of the kernel where nobody is left to report them
//! (#3992).
//!
//! Every place is reached on the parts of a real system, whose executor answers as the test says. A
//! second panic in an unwind ends the process, so each case runs in a child process.

use alloc::boxed::Box;
use alloc::collections::{BTreeSet, VecDeque};
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::any::type_name;
use core::error::Error;
use core::fmt;
use core::time::Duration;
use std::env;
use std::io::{self, Write};
use std::panic::{panic_any, resume_unwind};
use std::process::Command;
use std::sync::Mutex;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{
  thread::NoThread, Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution,
  Runnable, WakeSignal,
};
use portable_atomic::{AtomicUsize, Ordering};
use serde::Deserialize;

use super::pooled_ticket_test::{executor_not_started, HeldPool};
use super::supervised_failure_drop_test;
use super::unreported_panic_sites_test;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{
  FnSchedulerTask, LightArrayRevolverScheduler, Scheduler, TaskExecutor, WeakScheduler,
};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::dispatch::calling_thread::{ManualExecutor, ManualTask};
use crate::kernel::dispatch::mailbox::{HandledRun, Mailbox, MailboxCell, MailboxRun, Next, ReservationTracker};
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::pool::{
  DispatcherPool, ExecutionContextExecutor, ExecutorLink, HandOverFailure, LazyDispatcherExecutor,
  LazyDispatcherPrerequisites, SlotRunner,
};
use crate::kernel::dispatch::{Dispatchers, RunLimits, SystemMessage, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::execution_context::Detour;
use crate::kernel::execution_host::catch_unwind;
use crate::kernel::executor::dispatcher_execution_context::DispatcherExecutionContext;
use crate::kernel::executor::internal_task_executor::InternalTaskExecutor;
use crate::kernel::executor::{Executor, SettleAttention};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use crate::kernel::tests::{ChannelBoundary, StdLockFactory};

/// The places where a failure is left that nobody reports.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
pub(super) enum Site {
  /// `report_failure_with_cause` of the internal tasks, whose system is gone.
  FailureBehindSystem,
  /// `report_task_failure` of them.
  TaskFailureBehindSystem,
  /// The pool refuses the ticket of an internal task.
  InternalTicketRefused,
  /// The pool panics as it gets that ticket.
  InternalTicketPanics,
  /// The pass over the parked tickets, where the executors of these slots refuse.
  ParkedPass(BTreeSet<usize>),
  /// A ticket is refused once the list of work has closed.
  TicketBehindEnd,
  /// A mailbox is refused once it has closed.
  MailboxBehindClose,
  /// No sender waits for the run of a mailbox that is refused, and its system is gone.
  RunWithoutSender,
  /// The executor takes a ticket at the second try.
  TicketRetry,
  /// The executor takes a mailbox at the second try.
  MailboxRetry,
  /// The execution context takes a task that waited at the second try.
  WaitingTaskRetry,
  /// The dispatcher takes a task at the second try.
  TaskRetry,
  /// The caller gets the second refusal of its task, and nobody the first one.
  TaskRefusedTwice,
  /// The termination task is refused twice. Only the first refusal is logged.
  TerminationTaskRefused,
  /// A task without a delay is refused. The caller gets the text of it.
  UndelayedTaskRefused,
  /// An executor keeps a ticket without a thread, and the list has closed.
  KeptTicketBehindEnd,
  /// An executor keeps a mailbox without a thread, and the system is gone.
  KeptMailboxBehindSystem,
  /// An executor gets no thread for a mailbox and lets go of it, and nobody else has it.
  LostMailbox,
  /// A detour asks whether an executor goes on without the system.
  DetourProbe,
  /// The handler of refusals has lost its system.
  RegistrationBehindSystem,
  /// The interceptor of a dispatcher fails at `register`, and then at the `unregister` behind it.
  UnregisterBehindRegister,
  /// An expiry fails as the system ends, and another one waits.
  DeadlineAtEnd,
  /// A watcher of a scatter-gather reply address fails at its notice, and another one waits.
  GatherNotice,
  /// The same at the reply address of a tail-chopping router.
  TailChopNotice,
  /// The log fails as it hears that the thread of the scheduler has failed.
  DriverLog,
  /// A task of a closing scheduler fails that has no log, and another one waits.
  CloseTaskWithoutLog,
  /// The same where the system that logs is gone.
  CloseTaskBehindSystem,
  /// The boundary fails as it closes. The log gets the text of it.
  BoundaryClose,
  /// The resizer of a pool fails as the pool gives back what it holds.
  HeldMessages,
  /// The queue of an actor fails, and `Create` carries another failure.
  CreationReplaced,
  /// One step of the stop of an actor fails, and then a later one.
  StopFailureReplaced,
  /// An actor fails as a test reads its snapshot.
  Snapshot,
  /// A machine fails as a test sets its state. The test gets the text of it.
  SetState,
  /// An actor panics, and its restart is the last one that has the value.
  RestartedByPanic,
  /// The same for an error that the actor returns.
  RestartedByError,
  /// The same for a restart that first waits for a child to stop.
  RestartedBehindChild,
}

/// What a place shows outside.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Shown {
  /// How many failures are gone.
  pub(super) dropped: usize,
  /// How much work still went on behind a failure.
  pub(super) handed_on: usize,
  pub(super) raised: Raised,
}

/// How the place ended.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
pub(super) enum Raised {
  NoPanic,
  /// The panic of a drop has left the place.
  ByDrop,
  /// The process has ended.
  Aborted,
}

/// The panic of a failure as it drops.
pub(super) struct DropPanic;

/// A failure of the user. It counts its drop, which may panic.
pub(super) struct Fault {
  dropped: Arc<AtomicUsize>,
  panics: bool,
}

impl Drop for Fault {
  fn drop(&mut self) {
    self.dropped.fetch_add(1, Ordering::SeqCst);
    if self.panics {
      panic_any(DropPanic);
    }
  }
}

impl fmt::Debug for Fault {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Fault")
  }
}

impl fmt::Display for Fault {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a fault of the user")
  }
}

impl Error for Fault {}

/// Makes the failures of a case, and hears of their drops and of the work that goes on.
#[derive(Clone)]
pub(super) struct Faults {
  dropped: Arc<AtomicUsize>,
  handed_on: Arc<AtomicUsize>,
  panics: bool,
}

impl Faults {
  pub(super) fn make(&self) -> Fault {
    Fault { dropped: Arc::clone(&self.dropped), panics: self.panics }
  }

  /// An executor that gives `answers`, and takes every task behind them.
  pub(super) fn executor(&self, answers: impl IntoIterator<Item = Answer>) -> Arc<Answering> {
    Arc::new(Answering { answers: Mutex::new(answers.into_iter().collect()), faults: self.clone() })
  }
}

impl WakeSignal for Faults {
  /// The system hears that a caller has work to do.
  fn notify(&self) {
    self.handed_on.fetch_add(1, Ordering::SeqCst);
  }

  fn wait(&self, _timeout: Duration) -> bool {
    false
  }
}

/// What an executor does with a task.
pub(super) enum Answer {
  /// It refuses the task, and does not say why.
  Refuse,
  /// It refuses the task because of a failure of the user.
  RefuseWithFault,
  /// It refuses the task for that reason, after something else has happened.
  RefuseBehind(Box<dyn FnOnce() + Send>),
  /// It gets no thread for the task because of a failure of the user, after something else has
  /// happened.
  KeepBehind(Box<dyn FnOnce() + Send>),
  /// It panics with a failure of the user.
  Panic,
  /// It runs the task in place.
  Run,
}

/// An executor, and an execution context, with answers for the first tasks.
pub(super) struct Answering {
  answers: Mutex<VecDeque<Answer>>,
  faults: Faults,
}

impl Answering {
  /// Gives these answers from now on, and forgets what has gone on so far.
  pub(super) fn answer(&self, answers: impl IntoIterator<Item = Answer>) {
    self.faults.handed_on.store(0, Ordering::SeqCst);
    self.answers.lock().unwrap().extend(answers);
  }
}

impl DispatcherExecutor for Answering {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let refuse = |task| {
      let cause = Box::new(self.faults.make());
      Err(RejectedExecution::new(task).with_cause(cause).into())
    };
    let answer = self.answers.lock().unwrap().pop_front();
    match answer {
      | None => {
        self.faults.handed_on.fetch_add(1, Ordering::SeqCst);
        Ok(())
      },
      | Some(Answer::Run) => {
        task.run();
        Ok(())
      },
      | Some(Answer::Refuse) => Err(RejectedExecution::new(task).into()),
      | Some(Answer::RefuseWithFault) => refuse(task),
      | Some(Answer::RefuseBehind(event)) => {
        event();
        refuse(task)
      },
      | Some(Answer::KeepBehind(event)) => {
        event();
        Err(NoThread::new(Box::new(self.faults.make())).into())
      },
      | Some(Answer::Panic) => panic_any(self.faults.make()),
    }
  }

  fn shutdown(&self) {}
}

impl TaskExecutor for Answering {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    DispatcherExecutor::execute(self, Runnable::from_boxed(task))
  }
}

/// Gives the one executor to a dispatcher.
struct Given(Arc<Answering>);

impl DispatcherExecutorFactory for Given {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Self(Arc::clone(&self.0)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

impl DispatcherExecutor for Given {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    DispatcherExecutor::execute(&*self.0, task)
  }

  fn shutdown(&self) {}
}

/// An actor that gets no message.
struct Probe;

impl MailboxCell for Probe {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

/// The way of the threads into a system that runs nothing.
struct Idle;

impl<C: MailboxCell> SlotRunner<C> for Idle {
  fn run_ticket(&self, _slot: usize) {}

  fn run_mailbox(&self, _run: MailboxRun<C>) -> Option<HandledRun<C>> {
    None
  }

  fn follow_up(&self, _again: Option<MailboxRun<C>>, _link: &ExecutorLink<C>) {}

  fn hold(&self) -> Option<Arc<dyn SlotRunner<C>>> {
    Some(Arc::new(Self))
  }
}

/// A list of work that nothing waits in.
fn empty_list() -> Arc<ManualExecutor<Probe>> {
  Arc::new(ManualExecutor::new(0, None, &SpinLockFactory))
}

/// Runs the work of `manual` on `executors` from now on, the first one being the default one.
fn install<C: MailboxCell>(manual: &ManualExecutor<C>, executors: &[Arc<Answering>]) {
  let slots = executors.iter().map(|executor| Arc::clone(executor) as Arc<dyn DispatcherExecutor>).collect();
  manual.install_pool(DispatcherPool::new(slots, Some(0), Box::new(|_| {}), &SpinLockFactory), Arc::new(Idle));
}

/// A mailbox whose actor is not in the table of its system yet, so that its run waits in the list.
fn mailbox(manual: &Arc<ManualExecutor<Probe>>, slot: usize) -> Arc<Mailbox<Probe>> {
  let limits = RunLimits::new(Throughput::new(5));
  let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
  let route = Mailbox::<Probe>::recording_refused_route();
  Arc::new(Mailbox::for_actor(queue, limits, Arc::downgrade(manual), route).with_pool_slot(Some(slot)))
}

fn run_of(mailbox: &Arc<Mailbox<Probe>>) -> ManualTask<Probe> {
  ManualTask::Run(MailboxRun::new(Arc::clone(mailbox)))
}

/// Hands a run that waits in the list over, whose executor gives `answers`.
fn hand_ticket_over(faults: &Faults, answers: impl FnOnce(&Arc<ManualExecutor<Probe>>) -> Vec<Answer>) {
  let manual = empty_list();
  let answers = answers(&manual);
  install(&manual, &[faults.executor(answers)]);
  drop(manual.submit(run_of(&mailbox(&manual, 0))));
}

/// Hands a mailbox over, whose executor gives `answers`.
fn hand_mailbox_over(faults: &Faults, answers: impl FnOnce(&Arc<Mailbox<Probe>>) -> Vec<Answer>) {
  let manual = empty_list();
  let mailbox = mailbox(&manual, 0);
  mailbox.enter_table();
  install(&manual, &[faults.executor(answers(&mailbox))]);
  drop(manual.submit(run_of(&mailbox)));
}

fn close_list(manual: &Arc<ManualExecutor<Probe>>) -> Box<dyn FnOnce() + Send> {
  let manual = Arc::clone(manual);
  Box::new(move || drop(manual.close()))
}

/// Parks a ticket of each slot, and then hands them over while the executors of `refusing` refuse.
fn pass_over_parked_tickets(faults: &Faults, refusing: &BTreeSet<usize>) {
  let manual = empty_list();
  let executors: Vec<_> = (0..SLOTS).map(|_| faults.executor([])).collect();
  install(&manual, &executors);
  let pool = manual.pool().expect("the list has executors");
  for slot in 0..SLOTS {
    assert!(manual.submit(run_of(&mailbox(&manual, slot))).is_none(), "the executor takes the first ticket");
  }
  (0..SLOTS).for_each(|slot| pool.park(slot));
  for (slot, executor) in executors.iter().enumerate() {
    executor
      .answer(refusing.contains(&slot).then_some([Answer::Refuse, Answer::RefuseWithFault]).into_iter().flatten());
  }
  manual.hand_parked_tickets_over();
  assert_eq!(pool.parked_slots(), Vec::from_iter(refusing.iter().copied()), "only a refused ticket stays parked");
}

/// Gives the ticket of an internal task to a pool that gives `answers`.
fn execute_internal_task(faults: &Faults, answers: impl IntoIterator<Item = Answer>) {
  let manual = Arc::new(ManualExecutor::new(0, Some(Arc::new(faults.clone())), &SpinLockFactory));
  install(&manual, &[faults.executor(answers)]);
  let reservations = Arc::new(ReservationTracker::new(&SpinLockFactory, Arc::new(SettleAttention::new())));
  let boundary = Arc::new(ChannelBoundary::new());
  let tasks = InternalTaskExecutor::new(boundary, Arc::downgrade(&manual), Weak::new(), reservations, &SpinLockFactory);
  assert!(tasks.execute(Box::new(|| {})).is_ok(), "the internal tasks take every task");
  assert!(tasks.has_pending(), "the task waits for a drive");
}

/// The internal tasks of a system that is gone.
fn tasks_behind_system() -> Arc<dyn TaskExecutor> {
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "gone")));
  Executor::new(root, Arc::new(ChannelBoundary::new())).internal_task_executor()
}

fn dispatcher(faults: &Faults, answers: impl IntoIterator<Item = Answer>) -> Arc<LazyDispatcherExecutor> {
  let prerequisites =
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory };
  let factory = Arc::new(Given(faults.executor(answers)));
  LazyDispatcherExecutor::new(String::from("test"), factory, Duration::from_secs(1), prerequisites)
}

fn execute_termination_task(faults: &Faults) {
  let sink = Arc::new(LockCell::new(SpinLockFactory.new_lock(), "test::event_sink", None));
  let factory = Arc::new(Given(faults.executor([Answer::Refuse, Answer::RefuseWithFault])));
  let scheduler = WeakScheduler::wheel(Weak::new());
  let name = String::from("test");
  let context = DispatcherExecutionContext::new(name, sink, Some(factory), scheduler, Arc::new(SpinLockFactory));
  assert!(!context.try_execute_termination_task(Box::new(|| {})), "the executor has refused the task");
}

fn submit_from_inside(faults: &Faults) {
  let context = faults.executor([Answer::Run, Answer::RefuseWithFault]);
  let executor = ExecutionContextExecutor::new(context, &SpinLockFactory);
  let inner = executor.clone();
  let outer = Runnable::new(move || assert!(inner.execute(Runnable::new(|| {})).is_ok(), "the task waits"));
  assert!(executor.execute(outer).is_ok(), "the context runs the outer task");
}

/// A clock that stands still.
struct Stopped;

impl Clock for Stopped {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

fn schedule_without_delay(faults: &Faults) {
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::defaults(), Arc::new(Stopped));
  let executor = faults.executor([Answer::RefuseWithFault]);
  let refused = scheduler.schedule_once(Duration::ZERO, Arc::new(FnSchedulerTask::new(|| {})), executor);
  assert!(refused.is_err(), "the caller hears of the refusal");
}

/// A mailbox that knows its executor, which gets no thread for it. The system is gone.
fn mailbox_behind_system(faults: &Faults) -> Arc<Mailbox<Probe>> {
  let manual = empty_list();
  let mailbox = mailbox(&manual, 0);
  mailbox.enter_table();
  let executor = faults.executor([]);
  install(&manual, &[Arc::clone(&executor)]);
  assert!(manual.submit(run_of(&mailbox)).is_none(), "the mailbox learns its executor");
  executor.answer([Answer::KeepBehind(Box::new(|| {}))]);
  mailbox
}

fn register_behind_system(faults: &Faults) {
  let boundary = Arc::new(ChannelBoundary::new());
  let dispatchers = Dispatchers::with_defaults().with_executor(
    DEFAULT_DISPATCHER_ID,
    Arc::new(HeldPool::default()),
    Throughput::new(5),
  );
  let setup = ActorSystemSetup::empty().with_setup(dispatchers);
  let executor = executor_not_started(None, "gone", &boundary, setup, Arc::new(StdLockFactory));
  let (manual, gate) = (Arc::clone(&executor.manual), Arc::downgrade(&executor));
  drop(executor);
  assert!(gate.upgrade().is_none(), "the system is gone");
  let kept = NoThread::new(Box::new(faults.make()));
  manual.pool().expect("the pool of the system").finish_rejection(Some(HandOverFailure::Kept(kept)));
}

/// How many slots have a parked ticket in [`Site::ParkedPass`].
pub(super) const SLOTS: usize = 3;

impl Site {
  /// Every place. The pass over the parked tickets comes with each set of slots that refuse.
  pub(super) fn all() -> Vec<Self> {
    let passes =
      (0..1 << SLOTS).map(|bits| Self::ParkedPass((0..SLOTS).filter(|slot| bits >> slot & 1 == 1).collect()));
    let others = [
      Self::FailureBehindSystem,
      Self::TaskFailureBehindSystem,
      Self::InternalTicketRefused,
      Self::InternalTicketPanics,
      Self::TicketBehindEnd,
      Self::MailboxBehindClose,
      Self::RunWithoutSender,
      Self::TicketRetry,
      Self::MailboxRetry,
      Self::WaitingTaskRetry,
      Self::TaskRetry,
      Self::TaskRefusedTwice,
      Self::TerminationTaskRefused,
      Self::UndelayedTaskRefused,
      Self::KeptTicketBehindEnd,
      Self::KeptMailboxBehindSystem,
      Self::LostMailbox,
      Self::DetourProbe,
      Self::RegistrationBehindSystem,
      Self::UnregisterBehindRegister,
      Self::DeadlineAtEnd,
      Self::GatherNotice,
      Self::TailChopNotice,
      Self::DriverLog,
      Self::CloseTaskWithoutLog,
      Self::CloseTaskBehindSystem,
      Self::BoundaryClose,
      Self::HeldMessages,
      Self::CreationReplaced,
      Self::StopFailureReplaced,
      Self::Snapshot,
      Self::SetState,
      Self::RestartedByPanic,
      Self::RestartedByError,
      Self::RestartedBehindChild,
    ];
    passes.chain(others).collect()
  }

  /// Brings the failures of this place about.
  fn fail(&self, faults: &Faults) {
    match self {
      | Self::FailureBehindSystem => {
        tasks_behind_system().report_failure_with_cause(None, type_name::<Fault>(), Some(Box::new(faults.make())));
      },
      | Self::TaskFailureBehindSystem => {
        tasks_behind_system().report_task_failure(None, type_name::<Fault>(), Some(Box::new(faults.make())));
      },
      | Self::InternalTicketRefused => execute_internal_task(faults, [Answer::Refuse, Answer::RefuseWithFault]),
      | Self::InternalTicketPanics => execute_internal_task(faults, [Answer::Panic]),
      | Self::ParkedPass(refusing) => pass_over_parked_tickets(faults, refusing),
      | Self::TicketBehindEnd => {
        hand_ticket_over(faults, |manual| [Answer::Refuse, Answer::RefuseBehind(close_list(manual))].into());
      },
      | Self::MailboxBehindClose => hand_mailbox_over(faults, |mailbox| {
        let mailbox = Arc::clone(mailbox);
        [Answer::Refuse, Answer::RefuseBehind(Box::new(move || drop(mailbox.close())))].into()
      }),
      | Self::RunWithoutSender => {
        let manual = empty_list();
        install(&manual, &[faults.executor([Answer::Refuse, Answer::RefuseWithFault])]);
        manual.submit_queued(run_of(&mailbox(&manual, 0)));
      },
      | Self::TicketRetry => hand_ticket_over(faults, |_| [Answer::RefuseWithFault].into()),
      | Self::MailboxRetry => hand_mailbox_over(faults, |_| [Answer::RefuseWithFault].into()),
      | Self::WaitingTaskRetry => submit_from_inside(faults),
      | Self::TaskRetry => {
        let taken = dispatcher(faults, [Answer::RefuseWithFault]).execute(Runnable::new(|| {}));
        assert!(taken.is_ok(), "the executor takes the task at the second try");
      },
      | Self::TaskRefusedTwice => {
        let taken = dispatcher(faults, [Answer::RefuseWithFault, Answer::Refuse]).execute(Runnable::new(|| {}));
        assert!(taken.is_err(), "the caller gets the second refusal");
      },
      | Self::TerminationTaskRefused => execute_termination_task(faults),
      | Self::UndelayedTaskRefused => schedule_without_delay(faults),
      | Self::KeptTicketBehindEnd => {
        hand_ticket_over(faults, |manual| [Answer::KeepBehind(close_list(manual))].into());
      },
      | Self::KeptMailboxBehindSystem => {
        let mailbox = mailbox_behind_system(faults);
        assert!(MailboxRun::new(Arc::clone(&mailbox)).hand_over().is_none(), "no sender hears of it");
      },
      | Self::LostMailbox => {
        let mailbox = mailbox_behind_system(faults);
        let left = Arc::downgrade(&mailbox);
        assert!(MailboxRun::new(mailbox).hand_over().is_none(), "no sender hears of it");
        assert!(left.upgrade().is_none(), "nobody has the mailbox");
      },
      | Self::DetourProbe => {
        let executor: Arc<dyn TaskExecutor> = faults.executor([Answer::RefuseWithFault]);
        assert!(!Detour::new(None, true, Weak::new()).outlives_system(&executor), "the executor takes no task");
      },
      | Self::RegistrationBehindSystem => register_behind_system(faults),
      | Self::UnregisterBehindRegister => unreported_panic_sites_test::unregister_behind_register(faults),
      | Self::DeadlineAtEnd => unreported_panic_sites_test::end_deadlines(faults),
      | Self::GatherNotice => unreported_panic_sites_test::end_gathered_reply(faults),
      | Self::TailChopNotice => unreported_panic_sites_test::end_tail_reply(faults),
      | Self::DriverLog => unreported_panic_sites_test::log_failed_driver(faults),
      | Self::CloseTaskWithoutLog => unreported_panic_sites_test::close_scheduler_without_log(faults),
      | Self::CloseTaskBehindSystem => unreported_panic_sites_test::close_scheduler_behind_system(faults),
      | Self::BoundaryClose => unreported_panic_sites_test::close_boundary(faults),
      | Self::HeldMessages => unreported_panic_sites_test::return_held_messages(faults),
      | Self::CreationReplaced => unreported_panic_sites_test::replace_creation_failure(faults),
      | Self::StopFailureReplaced => unreported_panic_sites_test::replace_stop_failure(faults),
      | Self::Snapshot => unreported_panic_sites_test::take_snapshot(faults),
      | Self::SetState => unreported_panic_sites_test::set_state(faults),
      | Self::RestartedByPanic => supervised_failure_drop_test::restart_by_panic(faults),
      | Self::RestartedByError => supervised_failure_drop_test::restart_by_error(faults),
      | Self::RestartedBehindChild => supervised_failure_drop_test::restart_behind_child(faults),
    }
  }

  /// Fails at this place, and notes what came of it. The drop of a failure may panic.
  fn show(&self, drop_panics: bool) -> Shown {
    let faults = Faults { dropped: Arc::default(), handed_on: Arc::default(), panics: drop_panics };
    let raised = match catch_unwind(|| self.fail(&faults)) {
      | Ok(()) => Raised::NoPanic,
      | Err(payload) if payload.is::<DropPanic>() => Raised::ByDrop,
      | Err(payload) => resume_unwind(payload),
    };
    let count = |counter: &AtomicUsize| counter.load(Ordering::SeqCst);
    Shown { dropped: count(&faults.dropped), handed_on: count(&faults.handed_on), raised }
  }

  /// Does [`show`](Self::show) in a child process. One that aborts, or that the kernel ends, shows
  /// nothing but its end.
  pub(super) fn show_in_a_child(&self, drop_panics: bool) -> Shown {
    let place = Self::all().iter().position(|site| site == self).expect("the test knows every place of the model");
    let (_, module) = module_path!().split_once("::").expect("the module has a crate before it");
    let output = Command::new(env::current_exe().expect("the path of this test binary"))
      .args(["--exact", &format!("{module}::{ONE_CASE}"), "--nocapture"])
      .env(IN_CHILD, format!("{place} {drop_panics}"))
      .output()
      .expect("the test binary runs again");
    let text = String::from_utf8_lossy(&output.stdout);
    let errors = String::from_utf8_lossy(&output.stderr);
    if !matches!(output.status.code(), Some(0 | TEST_FAILED)) {
      return Shown { dropped: 0, handed_on: 0, raised: Raised::Aborted };
    }
    assert!(output.status.success(), "{self:?} ended with {}:\n{text}\n{errors}", output.status);
    let line = text.split(SHOWN).nth(1).and_then(|rest| rest.lines().next());
    let words: Vec<_> = line.unwrap_or_else(|| panic!("{self:?} has shown nothing:\n{text}")).split(' ').collect();
    let [dropped, handed_on, raised] = words[..] else { panic!("{self:?} has shown {words:?}") };
    let count = |word: &str| word.parse().expect("a count");
    let raised = if raised == "ByDrop" { Raised::ByDrop } else { Raised::NoPanic };
    Shown { dropped: count(dropped), handed_on: count(handed_on), raised }
  }
}

const IN_CHILD: &str = "FRAKTOR_UNREPORTED_FAILURE_DROP_CHILD";
/// The test that fails at one place as a child of another one.
const ONE_CASE: &str = "a_child_tells_its_parent_what_a_place_has_shown";
/// The exit code of a test binary in which a test has failed.
const TEST_FAILED: i32 = 101;
/// What stands before the result of a child in its output.
const SHOWN: &str = "the place has shown: ";

#[test]
fn a_child_tells_its_parent_what_a_place_has_shown() {
  let Ok(told) = env::var(IN_CHILD) else {
    let pass = Site::ParkedPass([0].into());
    return assert_eq!(pass.show_in_a_child(false), contained(1, 2));
  };
  let (place, drop_panics) = told.split_once(' ').expect("a place, and whether the drop panics");
  let site = &Site::all()[place.parse::<usize>().expect("the number of a place")];
  let Shown { dropped, handed_on, raised } = site.show(drop_panics == true.to_string());
  writeln!(io::stdout(), "\n{SHOWN}{dropped} {handed_on} {raised:?}").expect("the parent reads the output");
}

const fn contained(dropped: usize, handed_on: usize) -> Shown {
  Shown { dropped, handed_on, raised: Raised::NoPanic }
}

/// Each place drops its failures once and goes on, whether their drops panic or not.
fn assert_contained(cases: impl IntoIterator<Item = (Site, Shown)>) {
  let mut differences = Vec::new();
  for (site, expected) in cases {
    for drop_panics in [false, true] {
      let shown = site.show_in_a_child(drop_panics);
      if shown != expected {
        differences.push(format!("{site:?}, the drop panics: {drop_panics}: {shown:?} instead of {expected:?}"));
      }
    }
  }
  assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// `InternalTaskExecutor` outlives the system that logs its failures.
#[test]
fn a_failure_whose_reporter_is_gone_fails_nobody() {
  assert_contained([(Site::FailureBehindSystem, contained(1, 0)), (Site::TaskFailureBehindSystem, contained(1, 0))]);
}

/// A slot whose executor refuses keeps its ticket, and the pass goes on with the other slots.
#[test]
fn a_pass_over_the_parked_tickets_goes_on_behind_a_refusal() {
  let passes = Site::all().into_iter().filter_map(|site| match &site {
    | Site::ParkedPass(refusing) => Some((site.clone(), contained(refusing.len(), SLOTS - refusing.len()))),
    | _ => None,
  });
  assert_contained(passes);
}

/// `Dispatcher.scala:103-118, 146-171`: the second try follows the exception of the first one,
/// which only a log line would name.
#[test]
fn a_refusal_that_is_followed_by_a_second_try_fails_nobody() {
  assert_contained([
    (Site::TicketRetry, contained(1, 1)),
    (Site::MailboxRetry, contained(1, 1)),
    (Site::WaitingTaskRetry, contained(1, 1)),
    (Site::TaskRetry, contained(1, 1)),
    (Site::TaskRefusedTwice, contained(1, 0)),
  ]);
}

/// The other places of the kernel where nobody hears why an executor failed.
#[test]
fn a_failure_of_an_executor_that_nobody_hears_of_fails_nobody() {
  assert_contained([
    (Site::InternalTicketRefused, contained(1, 1)),
    (Site::InternalTicketPanics, contained(1, 1)),
    (Site::TicketBehindEnd, contained(1, 0)),
    (Site::MailboxBehindClose, contained(1, 0)),
    (Site::RunWithoutSender, contained(1, 0)),
    (Site::TerminationTaskRefused, contained(1, 0)),
    (Site::UndelayedTaskRefused, contained(1, 0)),
    (Site::KeptTicketBehindEnd, contained(1, 0)),
    (Site::KeptMailboxBehindSystem, contained(1, 0)),
    (Site::LostMailbox, contained(1, 0)),
    (Site::DetourProbe, contained(1, 0)),
    (Site::RegistrationBehindSystem, contained(1, 0)),
  ]);
}

/// A panic of the user that the kernel has caught, and that nobody hears of.
#[test]
fn a_caught_panic_that_nobody_hears_of_fails_nobody() {
  assert_contained([
    (Site::UnregisterBehindRegister, contained(1, 0)),
    (Site::DeadlineAtEnd, contained(1, 1)),
    (Site::GatherNotice, contained(1, 1)),
    (Site::TailChopNotice, contained(1, 1)),
    (Site::DriverLog, contained(1, 1)),
    (Site::CloseTaskWithoutLog, contained(1, 1)),
    (Site::CloseTaskBehindSystem, contained(1, 1)),
    (Site::BoundaryClose, contained(1, 0)),
    (Site::HeldMessages, contained(1, 1)),
    (Site::CreationReplaced, contained(1, 0)),
    (Site::StopFailureReplaced, contained(1, 0)),
    (Site::Snapshot, contained(1, 0)),
    (Site::SetState, contained(1, 0)),
  ]);
}

/// `dungeon/FaultHandling.scala:92-119, 278-303`: a failed actor restarts and takes its next message.
/// The exception has been logged then, and the restart is the last one that has it.
#[test]
fn a_failure_that_a_restart_has_dealt_with_fails_nobody() {
  assert_contained([
    (Site::RestartedByPanic, contained(1, 1)),
    (Site::RestartedByError, contained(1, 1)),
    (Site::RestartedBehindChild, contained(1, 1)),
  ]);
}
