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

//! #1564: replays `crates/actor/kernel/specs/impl/dispatcher_tickets_impl.qnt` traces
//! (written by scripts/quint_run_fixtures.py) on a real list
//! ([`ManualExecutor`]) and pool ([`DispatcherPool`]) whose one executor
//! keeps the tickets it takes, so that the replay runs them when the trace
//! says.
//!
//! A reservation puts its run in the list and hands the executor a ticket in
//! one call. The trace may do other steps between the two (`sendA`, then
//! `refuseA` some steps later), so the replay does those steps inside the
//! executor's first `execute` of that call, where the run is already in the
//! list and the ticket not yet taken or refused.

use alloc::{
  boxed::Box,
  collections::{BTreeMap, VecDeque},
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use serde::Deserialize;
use std::panic::{catch_unwind, AssertUnwindSafe};

use crate::kernel::{
  actor::actor_path::{ActorPath, RootActorPath},
  actor::actor_ref::next_actor_ref,
  actor::scheduler::WeakScheduler,
  dispatch::{
    calling_thread::{ManualExecutor, ManualTask, ReadyTask},
    mailbox::{Mailbox, MailboxCell, MailboxRun, Next},
    message_queue::UnboundedQueue,
    pool::{DispatcherPool, LazyDispatcherExecutor},
    RunLimits, SystemMessage, Throughput, DEFAULT_SHUTDOWN_TIMEOUT,
  },
  executor::NoOpBoundary,
  message::Envelope,
  sync::{Arc, SpinLockFactory, Weak},
};
use fraktor_actor_kernel_domain::actor::Address;

/// The actor of a replayed mailbox; the replay never runs it.
use alloc::vec;
use core::mem;
pub(super) struct Probe;

impl MailboxCell for Probe {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

type Task = Runnable;

/// The executor of the slot: it keeps the tickets it takes while it is open
/// and refuses them while it is shut, and runs the hook it is given before it
/// decides on the next ticket.
#[derive(Default)]
struct Keeper {
  open: AtomicBool,
  kept: spin::Mutex<VecDeque<Task>>,
  hook: spin::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl DispatcherExecutor for Keeper {
  fn execute(&self, task: Task) -> Result<(), RejectedExecution> {
    let hook = self.hook.lock().take();
    if let Some(hook) = hook {
      hook();
    }
    if self.open.load(Ordering::Acquire) {
      self.kept.lock().push_back(task);
      Ok(())
    } else {
      Err(RejectedExecution::new(task))
    }
  }

  fn shutdown(&self) {
    self.open.store(false, Ordering::Release);
  }
}

#[derive(Default)]
struct FailsOnFirstCreate(AtomicBool);

impl DispatcherExecutorFactory for FailsOnFirstCreate {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    assert!(self.0.swap(true, Ordering::AcqRel), "executor factory failed");
    Box::new(Keeper { open: AtomicBool::new(true), ..Keeper::default() })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

#[test]
fn a_panicking_lazy_factory_keeps_the_mailbox_scheduled_as_in_pekko() {
  let dispatcher = LazyDispatcherExecutor::new(
    "pool".into(),
    Arc::new(FailsOnFirstCreate::default()),
    DEFAULT_SHUTDOWN_TIMEOUT,
    WeakScheduler::wheel(Weak::new()),
  );
  let manual = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
  let pool = DispatcherPool::with_dispatchers(vec![dispatcher], Some(0), None, Box::new(|_| {}));
  manual.install_pool(pool, Box::new(|_, _| Runnable::new(|| {})));
  let mailbox = mailbox(&manual);
  let submit = || {
    assert!(mailbox.status_for_replay().set_as_scheduled(), "the mailbox can reserve a new run");
    manual.submit(ManualTask::Run(MailboxRun::new(Arc::clone(&mailbox))));
  };

  let failed = catch_unwind(AssertUnwindSafe(submit));
  assert!(failed.is_err());
  assert!(manual.is_empty(), "the failed handover took back its run");
  assert!(
    mailbox.status_for_replay().is_scheduled(),
    "a panicking executor leaves the mailbox scheduled as in Pekko (Dispatcher.scala:146-171)"
  );
  assert!(!mailbox.status_for_replay().set_as_scheduled(), "a second reservation must not overlap");
}

#[derive(Deserialize, Debug, Clone)]
struct ModelState {
  action: String,
  queued: BTreeMap<String, i64>,
  sched: BTreeMap<String, bool>,
  tickets: i64,
  parked: i64,
  running: String,
  reported: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  #[serde(default)]
  taken_reservation_keeps_a_ticket_test: Option<Vec<ModelState>>,
  #[serde(default)]
  refused_reservation_is_taken_back_test: Option<Vec<ModelState>>,
  #[serde(default)]
  refused_notice_keeps_a_ticket_test: Option<Vec<ModelState>>,
  #[serde(default)]
  refusal_while_terminating_keeps_the_run_test: Option<Vec<ModelState>>,
}

impl Traces {
  fn runs(self) -> Vec<(&'static str, Vec<ModelState>)> {
    [
      ("takenReservationKeepsATicketTest", self.taken_reservation_keeps_a_ticket_test),
      ("refusedReservationIsTakenBackTest", self.refused_reservation_is_taken_back_test),
      ("refusedNoticeKeepsATicketTest", self.refused_notice_keeps_a_ticket_test),
      ("refusalWhileTerminatingKeepsTheRunTest", self.refusal_while_terminating_keeps_the_run_test),
    ]
    .into_iter()
    .filter_map(|(run, states)| states.map(|states| (run, states)))
    .collect()
  }
}

/// What the replay compares after each step.
#[derive(PartialEq, Debug)]
struct Seen {
  list: Vec<String>,
  sched_a: bool,
  sched_b: bool,
  tickets: i64,
  parked: i64,
  running: String,
  reported: i64,
}

impl Seen {
  fn of(state: &ModelState) -> Self {
    Self {
      list: {
        // The numbers grow with each reservation, so their order is the list's.
        let mut waiting: Vec<(&i64, &String)> =
          state.queued.iter().filter(|(_, number)| **number != 0).map(|(owner, number)| (number, owner)).collect();
        waiting.sort();
        waiting.into_iter().map(|(_, owner)| owner.clone()).collect()
      },
      sched_a: state.sched["a"],
      sched_b: state.sched["b"],
      tickets: state.tickets,
      parked: state.parked,
      running: state.running.clone(),
      reported: state.reported,
    }
  }
}

/// The real list, pool and mailboxes the trace drives.
struct Bench {
  manual: Arc<ManualExecutor<Probe>>,
  keeper: Arc<Keeper>,
  reported: Arc<AtomicI64>,
  a: Arc<Mailbox<Probe>>,
  b: Arc<Mailbox<Probe>>,
  /// The task the last ticket took, and the name of what it runs.
  taken: Arc<spin::Mutex<Option<ReadyTask<Probe>>>>,
  running: spin::Mutex<String>,
  work: spin::Mutex<BTreeMap<String, i64>>,
  differences: spin::Mutex<Vec<String>>,
}

pub(super) fn mailbox(manual: &Arc<ManualExecutor<Probe>>) -> Arc<Mailbox<Probe>> {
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

impl Bench {
  fn new() -> Arc<Self> {
    let manual = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
    let keeper = Arc::new(Keeper { open: AtomicBool::new(true), ..Keeper::default() });
    let reported = Arc::new(AtomicI64::new(0));
    let taken: Arc<spin::Mutex<Option<ReadyTask<Probe>>>> = Arc::new(spin::Mutex::new(None));
    let weak: Weak<ManualExecutor<Probe>> = Arc::downgrade(&manual);
    let into = Arc::clone(&taken);
    let counted = Arc::clone(&reported);
    let pool = DispatcherPool::new(
      vec![Arc::clone(&keeper) as Arc<dyn DispatcherExecutor>],
      Some(0),
      Box::new(move |report| {
        counted.fetch_add(i64::from(report), Ordering::Relaxed);
      }),
    );
    manual.install_pool(
      pool,
      Box::new(move |slot, _| {
        let weak = weak.clone();
        let into = Arc::clone(&into);
        Runnable::new(move || {
          if let Some(manual) = weak.upgrade() {
            match ManualExecutor::pop_for(&manual, slot) {
              | Some(task) => *into.lock() = Some(task),
              | None => manual.park_ticket(slot),
            }
          }
        })
      }),
    );
    let (a, b) = (mailbox(&manual), mailbox(&manual));
    Arc::new(Self {
      manual,
      keeper,
      reported,
      a,
      b,
      taken,
      running: spin::Mutex::new(String::new()),
      work: spin::Mutex::new(BTreeMap::from([("a".to_string(), 0), ("b".to_string(), 0)])),
      differences: spin::Mutex::new(Vec::new()),
    })
  }

  fn mailbox(&self, name: &str) -> &Arc<Mailbox<Probe>> {
    if name == "a" {
      &self.a
    } else {
      &self.b
    }
  }

  fn name_of(&self, task: &ManualTask<Probe>) -> String {
    match task {
      | ManualTask::Run(run) if run.is_for(&self.a) => "a".to_string(),
      | ManualTask::Run(run) if run.is_for(&self.b) => "b".to_string(),
      | ManualTask::Run(_) => "?".to_string(),
      | _ => "g".to_string(),
    }
  }

  fn seen(&self) -> Seen {
    let list = self.manual.tasks.with(|tasks| {
      tasks.as_ref().map(|queue| queue.tasks.iter().map(|task| self.name_of(task)).collect()).unwrap_or_default()
    });
    let pool = self.manual.pool().expect("the bench has a pool");
    Seen {
      list,
      sched_a: self.a.status_for_replay().is_scheduled(),
      sched_b: self.b.status_for_replay().is_scheduled(),
      tickets: i64::try_from(self.keeper.kept.lock().len()).expect("a few tickets"),
      parked: i64::from(pool.parked_slots().contains(&0)),
      running: self.running.lock().clone(),
      reported: self.reported.load(Ordering::Relaxed),
    }
  }

  fn compare(&self, state: &ModelState) {
    assert!(state.parked <= 1, "the replay sees whether the slot keeps a ticket, not how many");
    let seen = self.seen();
    let model = Seen::of(state);
    if seen != model {
      self
        .differences
        .lock()
        .push(format!("after {}: the trace has {model:?}, the list and pool {seen:?}", state.action));
    }
  }

  fn submit(&self, task: ManualTask<Probe>) {
    self.manual.submit(task);
  }

  /// Does the steps `states[from..]` up to the end, or up to the step that
  /// hands over or refuses the ticket of `until`, and returns the index of
  /// the step it stopped at.
  fn play(self: &Arc<Self>, states: &Arc<Vec<ModelState>>, from: usize, until: Option<&str>) -> usize {
    let mut at = from;
    while at < states.len() {
      let action = states[at].action.clone();
      if let Some(who) = until {
        if action.strip_prefix("hand").or_else(|| action.strip_prefix("refuse")).map(str::to_lowercase).as_deref()
          == Some(who)
        {
          return at;
        }
      }
      at = self.step(states, at);
    }
    at
  }

  /// Does the step at `at` and returns the index of the next one.
  fn step(self: &Arc<Self>, states: &Arc<Vec<ModelState>>, at: usize) -> usize {
    let state = &states[at];
    match state.action.as_str() {
      | "init" => {},
      | "sendA" | "sendB" => {
        let name = if state.action == "sendA" { "a" } else { "b" };
        *self.work.lock().entry(name.to_string()).or_default() += 1;
        if self.mailbox(name).status_for_replay().set_as_scheduled() {
          let task = ManualTask::Run(MailboxRun::new(Arc::clone(self.mailbox(name))));
          return self.reserve(states, at, name, task);
        }
      },
      | "notice" => {
        let root = RootActorPath::new(Address::new("fraktor", "dispatcher-tickets-mbt"));
        let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
        return self.reserve(states, at, "g", ManualTask::UserGuardianSupervise(actor));
      },
      | "take" => {
        let ticket = self.keeper.kept.lock().pop_front().expect("the trace takes a ticket the executor kept");
        ticket.run();
        let taken = self.taken.lock().take().expect("the ticket took a task");
        let name = self.name_of(&taken.0);
        if name != "g" {
          self.work.lock().insert(name.clone(), 0);
        }
        *self.running.lock() = name;
        *self.taken.lock() = Some(taken);
      },
      | "finish" => {
        let name = mem::take(&mut *self.running.lock());
        let task = self.taken.lock().take().expect("a task runs");
        drop(task);
        if name != "g" {
          let mailbox = Arc::clone(self.mailbox(&name));
          mailbox.status_for_replay().set_as_idle();
          if self.work.lock()[&name] > 0 && mailbox.status_for_replay().set_as_scheduled() {
            self.submit(ManualTask::Run(MailboxRun::new(mailbox)));
          }
        }
      },
      | "unpark" => self.manual.hand_parked_tickets_over(),
      | "closeExecutor" => self.keeper.open.store(false, Ordering::Release),
      | "reopenExecutor" => self.keeper.open.store(true, Ordering::Release),
      | "terminate" => self.manual.drive_by_hand(),
      | "idle" => {},
      | other => panic!("the replay has no action {other}"),
    }
    self.compare(state);
    at + 1
  }

  /// Submits the reservation made at `at` for `who`. The steps up to the one
  /// that hands over or refuses its ticket run inside the executor's first
  /// `execute`, where the run is in the list and the ticket not yet decided.
  fn reserve(self: &Arc<Self>, states: &Arc<Vec<ModelState>>, at: usize, who: &str, task: ManualTask<Probe>) -> usize {
    let bench = Arc::clone(self);
    let shared = Arc::clone(states);
    let who_owned = who.to_string();
    let decided = Arc::new(spin::Mutex::new(states.len()));
    let into = Arc::clone(&decided);
    *self.keeper.hook.lock() = Some(Box::new(move || {
      bench.compare(&shared[at]);
      let stop = bench.play(&shared, at + 1, Some(&who_owned));
      *into.lock() = stop;
    }));
    self.submit(task);
    let decided = *decided.lock();
    assert!(decided < states.len(), "the trace hands over or refuses the ticket of {who}");
    self.compare(&states[decided]);
    decided + 1
  }
}

fn replay(fixture: &str) -> Vec<(&'static str, Vec<String>)> {
  let traces: Traces = itf::from_str(fixture).expect("decode the dispatcher ticket traces");
  traces
    .runs()
    .into_iter()
    .map(|(run, states)| {
      let bench = Bench::new();
      let states = Arc::new(states);
      bench.play(&states, 0, None);
      let differences = bench.differences.lock().clone();
      (run, differences)
    })
    .collect()
}

#[test]
fn dispatcher_tickets_replay() {
  for (run, differences) in replay(include_str!("../../../../../bundle/tests/dispatcher_tickets_traces.json")) {
    assert!(differences.is_empty(), "{run}: {differences:?}");
  }
}

// Negative controls: the mutants, written by scripts/quint_run_fixtures.py,
// take back the runs of the refused mailbox whatever reservation they stand
// for and keep no ticket (as before #1564), or take back a refused run while
// the termination drives the work by hand; the real list and pool are not
// their runs.
#[test]
fn dispatcher_tickets_replay_rejects_the_takes_by_mailbox_mutant() {
  let differences = replay(include_str!("../../../../../bundle/tests/dispatcher_tickets_takes_by_mailbox_traces.json"));
  for (run, differences) in differences {
    assert!(differences.first().is_some_and(|text| text.starts_with("after refuseA")), "{run}: {differences:?}");
  }
}

#[test]
fn dispatcher_tickets_replay_rejects_the_takes_back_while_terminating_mutant() {
  let differences =
    replay(include_str!("../../../../../bundle/tests/dispatcher_tickets_takes_back_while_terminating_traces.json"));
  for (run, differences) in differences {
    assert!(differences.first().is_some_and(|text| text.starts_with("after refuseA")), "{run}: {differences:?}");
  }
}

/// A slot whose executor refuses the tickets it kept does not hold back the
/// kept tickets of another slot: the pass hands those over (#1564).
#[test]
fn a_refusing_slot_does_not_hold_back_the_tickets_of_another() {
  let manual: Arc<ManualExecutor<Probe>> = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
  let shut = Arc::new(Keeper::default());
  let other = Arc::new(Keeper::default());
  let executors: Vec<Arc<dyn DispatcherExecutor>> = vec![Arc::clone(&shut) as _, Arc::clone(&other) as _];
  let pool = DispatcherPool::new(executors, None, Box::new(|_| {}));
  manual.install_pool(pool, Box::new(|_, _| Runnable::new(|| {})));
  // The termination keeps the refused runs in the list, so each slot keeps
  // the ticket it is owed.
  manual.drive_by_hand();
  for slot in [0, 1] {
    let mailbox = Arc::new(
      Mailbox::for_actor(
        Arc::new(UnboundedQueue::new(&SpinLockFactory)),
        RunLimits::new(Throughput::new(5)),
        Arc::downgrade(&manual),
        Mailbox::<Probe>::recording_refused_route(),
      )
      .with_pool_slot(Some(slot)),
    );
    assert!(mailbox.status_for_replay().set_as_scheduled());
    manual.submit(ManualTask::Run(MailboxRun::new(mailbox)));
  }
  let pool = manual.pool().expect("the list has a pool");
  assert_eq!(pool.parked_slots(), alloc::vec![0, 1], "both refused tickets are kept");
  other.open.store(true, Ordering::Release);
  manual.hand_parked_tickets_over();
  assert_eq!(other.kept.lock().len(), 1, "the slot whose executor takes tickets is handed its ticket");
  assert_eq!(pool.parked_slots(), alloc::vec![0], "the refusing slot keeps its ticket");
}
