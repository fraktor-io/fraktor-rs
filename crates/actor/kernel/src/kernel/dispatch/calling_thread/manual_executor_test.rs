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

use fraktor_actor_port::{DispatcherExecutor, RejectedExecution, Runnable};

use crate::kernel::dispatch::calling_thread::{ManualExecutor, ManualTask};
use crate::kernel::dispatch::mailbox::{Mailbox, MailboxCell, MailboxRun, Next, RunRef};
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::pool::{DispatcherPool, Ticket};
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

/// An executor that takes every ticket and runs none.
struct Taking;

impl DispatcherExecutor for Taking {
  fn execute(&self, _ticket: Ticket) -> Result<(), RejectedExecution> {
    Ok(())
  }

  fn shutdown(&self) {}
}

/// A list of work whose tickets the test knows by the runs they name.
struct Bench {
  manual: Arc<ManualExecutor<Probe>>,
  named: Arc<spin::Mutex<Vec<RunRef<Probe>>>>,
}

impl Bench {
  fn new() -> Self {
    let manual = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
    let named = Arc::new(spin::Mutex::new(Vec::new()));
    let tickets = Arc::clone(&named);
    let pool = DispatcherPool::new(vec![Arc::new(Taking)], None, Box::new(|_| {}));
    manual.install_pool(
      pool,
      Box::new(move |_, run| {
        tickets.lock().extend(run);
        Runnable::new(|| {})
      }),
    );
    Self { manual, named }
  }

  /// A mailbox whose actor is in the table of its system.
  fn mailbox(&self) -> Arc<Mailbox<Probe>> {
    let mailbox = mailbox(&self.manual);
    mailbox.enter_table();
    mailbox
  }

  /// Hands a run of `mailbox` over and returns the name its ticket has.
  fn submit(&self, mailbox: &Arc<Mailbox<Probe>>) -> RunRef<Probe> {
    self.manual.submit(ManualTask::Run(MailboxRun::new(Arc::clone(mailbox))));
    self.named.lock().pop().expect("the executor takes a ticket")
  }
}

/// A run of a mailbox outside the table is dropped instead of parking a stale
/// `RunRef` without a mailbox entry.
#[test]
fn the_run_of_an_actor_outside_the_table_is_not_left_in_its_mailbox() {
  let bench = Bench::new();
  let outside = mailbox(&bench.manual);

  bench.manual.submit(ManualTask::Run(MailboxRun::new(Arc::clone(&outside))));

  assert!(!outside.has_waiting_run());
}

/// The executor refuses the ticket of a run. Before the sender takes the run
/// back, another ticket runs it and the mailbox gets a newer run, which has a
/// ticket of its own. The refused sender leaves that newer run alone.
#[test]
fn a_refused_sender_takes_back_its_own_run_and_no_newer_one() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  let refused = bench.submit(&mailbox);
  assert!(ManualExecutor::take_back(&refused).is_some(), "its own run, from the mailbox");

  let newer = bench.submit(&mailbox);
  assert!(ManualExecutor::take_back(&refused).is_none());
  assert!(mailbox.has_waiting_run(), "the newer run still waits in the mailbox");
  assert!(ManualExecutor::take_back(&newer).is_some(), "the newer run is claimed by its own Ref");
}

/// A sender leaves its run in a mailbox that closes, and the close takes the
/// run before the sender looks again. The sender still hands its ticket over
/// cleanly without claiming anything stale.
#[test]
fn a_sender_whose_run_is_gone_still_hands_its_ticket_over() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  let Ok(named) = MailboxRun::new(Arc::clone(&mailbox)).leave_in_mailbox() else {
    panic!("the actor is in the table");
  };
  drop(mailbox.close());

  assert!(ManualExecutor::look_again(named).is_ok());
}
