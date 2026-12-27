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

//! The tests of [`ManualExecutor`](super::ManualExecutor).

use alloc::{boxed::Box, vec, vec::Vec};
use core::mem;

use fraktor_actor_port::{DispatcherExecutor, RejectedExecution, Runnable};

use crate::kernel::dispatch::calling_thread::{ManualExecutor, ManualTask};
use crate::kernel::dispatch::mailbox::{HandledRun, Mailbox, MailboxCell, MailboxRun, Next};
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::pool::{DispatcherPool, ExecutorLink, SlotRunner};
use crate::kernel::dispatch::{RunLimits, SystemMessage, Throughput};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, SpinLockFactory};

struct Probe;

impl MailboxCell for Probe {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

fn mailbox(manual: &Arc<ManualExecutor<Probe>>) -> Arc<Mailbox<Probe>> {
  Arc::new(
    Mailbox::for_actor(
      Arc::new(UnboundedQueue::new(&SpinLockFactory)),
      RunLimits::new(Throughput::new(5)),
      Arc::downgrade(manual),
      Mailbox::<Probe>::recording_refused_route(),
    )
    .with_pool_slot(Some(0)),
  )
}

impl<C: MailboxCell> ManualExecutor<C> {
  /// Returns what the list holds, in order, for a replay that compares it
  /// with its model: the mailbox's address for runs, and `None` for other work.
  /// A closed list answers `None`.
  pub(crate) fn list_for_replay(&self) -> Option<Vec<Option<usize>>> {
    let entry = |task: &ManualTask<C>| match task {
      | ManualTask::Run(run) => Some(run.mailbox_address()),
      | _ => None,
    };
    self.tasks.with(|tasks| tasks.as_ref().map(|queue| queue.tasks.iter().map(|task| entry(task)).collect()))
  }

  /// Returns whether no task waits.
  pub(crate) fn is_empty(&self) -> bool {
    self.tasks.with(|tasks| tasks.as_ref().is_none_or(|queue| queue.tasks.is_empty()))
  }

  /// Takes the first runnable task, when it is a run that takes no turn of
  /// the user guardian.
  pub(crate) fn pop_run(this: &Arc<Self>) -> Option<MailboxRun<C>> {
    let (task, turn) = Self::pop(this)?;
    match (task.into_parts(), turn) {
      | ((_, ManualTask::Run(run)), None) => Some(run),
      | _ => None,
    }
  }

  /// Returns what `read` finds in each envelope of the list, in order. A
  /// closed list answers `None`.
  pub(crate) fn envelopes_for_replay<T>(&self, read: impl Fn(&Envelope) -> T) -> Option<Vec<T>> {
    let entry = |task: &ManualTask<C>| match task {
      | ManualTask::Envelope(envelope) => Some(read(envelope)),
      | _ => None,
    };
    self.tasks.with(|tasks| tasks.as_ref().map(|queue| queue.tasks.iter().filter_map(|task| entry(task)).collect()))
  }
}

/// An executor that keeps every task and runs none by itself.
#[derive(Default)]
struct Taking(spin::Mutex<Vec<Runnable>>);

impl DispatcherExecutor for Taking {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    self.0.lock().push(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

/// Keeps the runs that the threads of the executor bring.
struct Claims(Arc<spin::Mutex<Vec<MailboxRun<Probe>>>>);

impl SlotRunner<Probe> for Claims {
  fn run_ticket(&self, _slot: usize) {}

  fn run_mailbox(&self, run: MailboxRun<Probe>) -> Option<HandledRun<Probe>> {
    self.0.lock().push(run);
    None
  }

  fn follow_up(&self, _again: Option<MailboxRun<Probe>>, _link: &ExecutorLink<Probe>) {
    panic!("no run is handled")
  }

  fn hold(&self) -> Option<Arc<dyn SlotRunner<Probe>>> {
    Some(Arc::new(Self(Arc::clone(&self.0))))
  }
}

/// Hands a run of `mailbox` over.
fn submit(mailbox: &Arc<Mailbox<Probe>>) {
  assert!(MailboxRun::new(Arc::clone(mailbox)).hand_over().is_none());
}

/// A list of work whose executor keeps what it gets.
struct Bench {
  manual: Arc<ManualExecutor<Probe>>,
  executor: Arc<Taking>,
  /// The runs that the threads of the executor found waiting.
  claimed: Arc<spin::Mutex<Vec<MailboxRun<Probe>>>>,
}

impl Bench {
  fn new() -> Self {
    let manual = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
    let executor = Arc::new(Taking::default());
    let claimed = Arc::new(spin::Mutex::new(Vec::new()));
    let slots = vec![Arc::clone(&executor) as Arc<dyn DispatcherExecutor>];
    manual.install_pool(
      DispatcherPool::new(slots, None, Box::new(|_| {}), &SpinLockFactory),
      Arc::new(Claims(Arc::clone(&claimed))),
    );
    Self { manual, executor, claimed }
  }

  /// A mailbox whose actor is in the table of its system.
  fn mailbox(&self) -> Arc<Mailbox<Probe>> {
    let mailbox = mailbox(&self.manual);
    mailbox.enter_table();
    mailbox
  }

  /// Returns how many tasks the executor holds.
  fn held(&self) -> usize {
    self.executor.0.lock().len()
  }

  /// Runs what the executor holds, first in, first out.
  fn run_held(&self) {
    let held = mem::take(&mut *self.executor.0.lock());
    held.into_iter().for_each(Runnable::run);
  }
}

/// The executor gets the mailbox itself, not a task that names a run
/// (`Dispatcher.scala:146-171`). A sender that holds the mailbox adds no
/// reference but the one that the run already has.
#[test]
fn the_executor_gets_the_mailbox_itself() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  let before = Arc::strong_count(&mailbox);

  let run = MailboxRun::new(Arc::clone(&mailbox));
  assert!(run.hand_over().is_none());

  assert_eq!(bench.executor.0.lock()[0].data(), Arc::as_ptr(&mailbox).cast::<()>());
  assert_eq!(Arc::strong_count(&mailbox), before + 1);
  bench.run_held();
  assert!(bench.claimed.lock().pop().is_some_and(|run| run.is_for(&mailbox)));
  assert_eq!(Arc::strong_count(&mailbox), before);
}

/// An executor may drop a mailbox without a run. That releases its reference
/// and gives the run up, as the task owned it.
#[test]
fn a_mailbox_that_the_executor_drops_is_released_with_its_run() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  let before = Arc::strong_count(&mailbox);
  submit(&mailbox);
  assert!(mailbox.has_waiting_run());

  bench.executor.0.lock().clear();

  assert_eq!(Arc::strong_count(&mailbox), before);
  assert!(!mailbox.has_waiting_run());
}

/// A mailbox asks the pool for its executor once. After that it hands itself
/// over without the pool, here one whose slot has left.
#[test]
fn a_mailbox_that_knows_its_executor_does_not_ask_the_pool() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  submit(&mailbox);
  bench.executor.0.lock().clear();
  bench.manual.pool().expect("the pool is installed").remove(0);

  submit(&mailbox);

  assert_eq!(bench.held(), 1);
}

/// A mailbox keeps its executor and its system until it closes, and nothing
/// that hands it over later brings them back (#101).
#[test]
fn a_closed_mailbox_keeps_neither_its_executor_nor_its_system() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  submit(&mailbox);
  bench.executor.0.lock().clear();
  let (executor, system) = (Arc::downgrade(&bench.executor), Arc::downgrade(&bench.claimed));
  bench.manual.pool().expect("the pool is installed").remove(0);
  assert_eq!((executor.strong_count(), system.strong_count()), (2, 3), "the mailbox keeps one of each");

  drop(mailbox.close());
  assert!(MailboxRun::new(Arc::clone(&mailbox)).hand_over().is_none());

  assert_eq!(bench.held(), 0, "a closed mailbox is not handed over");
  assert_eq!((executor.strong_count(), system.strong_count()), (1, 2));
  drop(bench);
  assert!(executor.upgrade().is_none() && system.upgrade().is_none(), "the mailbox outlives both");
  assert_eq!((Arc::strong_count(&mailbox), Arc::weak_count(&mailbox)), (1, 0));
}

/// A run that the system refuses, because it has ended, leaves the mailbox with
/// neither its executor nor its system. The next hand-over learns both again.
#[test]
fn a_run_that_the_system_refuses_gives_the_executor_up() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  let executor = bench.manual.pool().expect("the pool is installed").executor(0).expect("the dispatcher makes one");
  let holders = || (Arc::strong_count(&executor), Arc::strong_count(&bench.claimed));
  let unlinked = holders();
  submit(&mailbox);
  assert_eq!(holders(), (unlinked.0 + 1, unlinked.1 + 1), "the mailbox keeps one of each");

  bench.run_held();

  assert_eq!(holders(), unlinked);
  submit(&mailbox);
  assert_eq!(bench.held(), 1);
}

/// A run of a mailbox outside the table does not wait in the mailbox, where
/// the end of the system would not find it.
#[test]
fn the_run_of_an_actor_outside_the_table_is_not_left_in_its_mailbox() {
  let bench = Bench::new();
  let outside = mailbox(&bench.manual);

  bench.manual.submit(ManualTask::Run(MailboxRun::new(Arc::clone(&outside))));

  assert!(!outside.has_waiting_run());
}
