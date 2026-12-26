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

use fraktor_actor_kernel_domain::dispatch::mailbox::RunNumber;
use fraktor_actor_port::{DispatcherExecutor, RejectedExecution, Runnable};

use crate::kernel::dispatch::calling_thread::{ManualExecutor, ManualTask};
use crate::kernel::dispatch::mailbox::{Mailbox, MailboxCell, MailboxRun, Next, RunName};
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::pool::DispatcherPool;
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
  /// Hands `task` over for a caller that holds no mailbox during the call.
  pub(crate) fn submit(&self, task: ManualTask<C>) -> bool {
    self.submit_from(task, None)
  }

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
    let claims = Arc::clone(&claimed);
    let slots = vec![Arc::clone(&executor) as Arc<dyn DispatcherExecutor>];
    manual.install_pool(
      DispatcherPool::new(slots, None, Box::new(|_| {}), &SpinLockFactory),
      Arc::new(move |_, mailbox: Option<Arc<Mailbox<Probe>>>| {
        claims.lock().extend(mailbox.and_then(Mailbox::claim_waiting));
      }),
    );
    Self { manual, executor, claimed }
  }

  /// A mailbox whose actor is in the table of its system.
  fn mailbox(&self) -> Arc<Mailbox<Probe>> {
    let mailbox = mailbox(&self.manual);
    mailbox.enter_table();
    mailbox
  }

  /// Hands a run of `mailbox` over and returns its number.
  fn submit(&self, mailbox: &Arc<Mailbox<Probe>>) -> RunNumber {
    self.manual.submit(ManualTask::Run(MailboxRun::new(Arc::clone(mailbox))));
    mailbox.last_number_for_replay()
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
  assert!(mailbox.hand_over(ManualTask::Run(run)));

  assert_eq!(bench.executor.0.lock()[0].data(), Arc::as_ptr(&mailbox).cast::<()>());
  assert_eq!(Arc::strong_count(&mailbox), before + 1);
  bench.run_held();
  assert!(bench.claimed.lock().pop().is_some_and(|run| run.is_for(&mailbox)));
  assert_eq!(Arc::strong_count(&mailbox), before);
}

/// An executor may drop a mailbox without a run. That releases its reference
/// and leaves the run where the end of the system finds it.
#[test]
fn a_mailbox_that_the_executor_drops_is_released_and_keeps_its_run() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  let before = Arc::strong_count(&mailbox);
  bench.submit(&mailbox);

  bench.executor.0.lock().clear();

  assert_eq!(Arc::strong_count(&mailbox), before);
  assert!(mailbox.has_waiting_run());
}

/// The executor holds a mailbox twice after its first run was taken elsewhere.
/// The first of the two runs the one that waits, and the other finds none.
#[test]
fn a_mailbox_that_the_executor_holds_twice_runs_once() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  let first = bench.submit(&mailbox);
  assert!(RunName::new(&mailbox, first).claim());
  bench.submit(&mailbox);

  bench.run_held();

  assert_eq!(bench.claimed.lock().len(), 1);
  assert!(!mailbox.has_waiting_run());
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

/// The executor refuses the mailbox of a run. Before the sender takes the run
/// back, somebody else takes it and the mailbox gets a newer run. The refused
/// sender leaves that newer run alone.
#[test]
fn a_refused_sender_takes_back_its_own_run_and_no_newer_one() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  let refused = bench.submit(&mailbox);
  assert!(RunName::new(&mailbox, refused).claim(), "its own run, from the mailbox");

  let newer = bench.submit(&mailbox);
  assert!(!RunName::new(&mailbox, refused).claim());
  assert!(mailbox.has_waiting_run(), "the newer run still waits in the mailbox");
  assert!(RunName::new(&mailbox, newer).claim(), "the newer run is claimed by its own name");
}

/// A sender leaves its run in a mailbox that closes, and the close takes the
/// run before the sender looks again. The sender still hands the mailbox over
/// without claiming anything stale.
#[test]
fn a_sender_whose_run_is_gone_still_hands_its_mailbox_over() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  let Ok((left, number)) = MailboxRun::new(Arc::clone(&mailbox)).leave_in_mailbox() else {
    panic!("the actor is in the table");
  };
  drop(mailbox.close());

  assert!(ManualExecutor::look_again(left, number).is_ok());
}
