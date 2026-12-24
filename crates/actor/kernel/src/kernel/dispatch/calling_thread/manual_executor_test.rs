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
use crate::kernel::dispatch::mailbox::{Mailbox, MailboxCell, MailboxRun, RunRef};
use crate::kernel::dispatch::pool::{DispatcherPool, Ticket};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, SpinLockFactory};
use dispatcher_tickets_mbt_test::{mailbox, Probe};

// Replays specs/dispatcher_tickets.qnt traces on the list and a pool (#1564).
mod dispatcher_tickets_mbt_test;

impl<C: MailboxCell> ManualExecutor<C> {
  /// Returns what the list holds, in order, for a replay that compares it
  /// with its model: the mailbox's address and the number of each run, and
  /// `None` for other work. A closed list answers `None`.
  pub(crate) fn list_for_replay(&self) -> Option<Vec<Option<(usize, u64)>>> {
    let entry = |task: &ManualTask<C>| match task {
      | ManualTask::Run(run) => Some((run.mailbox_address(), run.number_for_replay()?)),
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

  /// Returns how many tasks wait, for a replay that follows a drive step by
  /// step (`executor/reserved_end_waits_mbt_test.rs`).
  pub(crate) fn waiting_tasks(&self) -> usize {
    self.tasks.with(|tasks| tasks.as_ref().map_or(0, |queue| queue.tasks.len()))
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

  /// The second look of a sender, for a test that puts a step of another
  /// thread before it.
  pub(crate) fn look_again_for_replay(&self, named: RunRef<C>) -> Result<RunRef<C>, MailboxRun<C>> {
    self.look_again(named)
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

  fn listed(&self) -> Vec<Option<(usize, u64)>> {
    self.manual.list_for_replay().expect("the list is open")
  }
}

fn address(mailbox: &Arc<Mailbox<Probe>>) -> usize {
  Arc::as_ptr(mailbox) as usize
}

/// The end of the system looks for waiting runs in the mailboxes of its table.
/// A run of an actor that is not there yet waits in the list, where the end
/// looks too.
#[test]
fn the_run_of_an_actor_outside_the_table_waits_in_the_list() {
  let bench = Bench::new();
  let outside = mailbox(&bench.manual);

  bench.submit(&outside);

  assert!(!outside.has_waiting_run());
  assert_eq!(bench.listed(), [Some((address(&outside), 1))]);
}

/// A close marks its mailbox before it takes the waiting run. The end may move
/// the runs in between. It keeps the run of a closed mailbox out of the list,
/// where the close has looked already.
#[test]
fn a_move_hands_back_the_run_of_a_closed_mailbox() {
  let bench = Bench::new();
  let (open, closed) = (bench.mailbox(), bench.mailbox());
  bench.submit(&open);
  bench.submit(&closed);
  closed.status_for_replay().become_closed();

  let refused = bench.manual.gather([&open, &closed].into_iter());

  assert!(!open.has_waiting_run() && !closed.has_waiting_run(), "both runs have left their mailboxes");
  assert_eq!(bench.listed(), [Some((address(&open), 1))]);
  assert_eq!(refused.iter().map(MailboxRun::mailbox_address).collect::<Vec<_>>(), [address(&closed)]);
}

#[test]
fn a_closed_list_hands_every_moved_run_back() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  bench.submit(&mailbox);
  drop(bench.manual.close());

  let refused = bench.manual.gather([&mailbox].into_iter());

  assert!(!mailbox.has_waiting_run());
  assert_eq!(refused.len(), 1);
}

/// The executor refuses the ticket of a run. Before the sender takes the run
/// back, the end moves it into the list, another ticket runs it there, and the
/// mailbox has a newer run, which has a ticket of its own. The refused sender
/// leaves that one alone, wherever it waits.
#[test]
fn a_refused_sender_takes_back_its_own_run_and_no_newer_one() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  let refused = bench.submit(&mailbox);
  drop(bench.manual.gather([&mailbox].into_iter()));
  assert!(bench.manual.take_back(&refused).is_some(), "its own run, from the list");

  bench.submit(&mailbox);
  assert!(bench.manual.take_back(&refused).is_none());
  assert!(mailbox.has_waiting_run(), "the newer run still waits in the mailbox");

  drop(bench.manual.gather([&mailbox].into_iter()));
  assert!(bench.manual.take_back(&refused).is_none());
  assert_eq!(bench.listed(), [Some((address(&mailbox), 2))], "the newer run still waits in the list");
}

/// A sender leaves its run in a mailbox that closes, and the close takes the
/// run before the sender looks again. The run may as well have moved into the
/// list, so the sender hands its ticket over all the same.
#[test]
fn a_sender_whose_run_is_gone_still_hands_its_ticket_over() {
  let bench = Bench::new();
  let mailbox = bench.mailbox();
  let Ok(named) = MailboxRun::new(Arc::clone(&mailbox)).leave_in_mailbox() else {
    panic!("the actor is in the table");
  };
  mailbox.status_for_replay().become_closed();
  drop(Mailbox::take_waiting_run(&mailbox));

  assert!(bench.manual.look_again(named).is_ok());
}
