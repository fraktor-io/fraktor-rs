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

//! Replays `crates/actor/kernel/specs/impl/settle_ticket_impl.qnt` on a real
//! executor (#2889).
//!
//! Each call of a walk runs on a thread of its own and stays inside the offer
//! of its ticket until the walk says how the pool answers. A ticket runs on
//! another thread, which stops between its start and its look at the tables in
//! a task that waits in the queue of the internal tasks. So the walk decides
//! the order of the steps that race in a running system.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::String;
use core::{mem, result};
use std::io;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle, ThreadId};

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::pooled_ticket_test::executor_on;
use super::{dilated, Arc, ChannelBoundary, Duration, Executor, Mutex, Vec};
use crate::kernel::dispatch::Throughput;
use crate::kernel::tests::{assert_rejects_mutants_with_start, pick_i64, run_mbt, StdLockFactory, TraceMutant};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/settle_ticket_impl.qnt";
const SEED: &str = "0x2889";
const SAMPLES: usize = 400;
const STEPS: usize = 14;
const CALLS: [i64; 3] = [1, 2, 3];

/// What a walk tells a thread that offers a ticket.
enum Answer {
  Accept,
  Refuse,
  /// Run the ticket on the offering thread, and wait for the answer.
  RunHere,
}

/// What a thread tells the walk.
#[derive(Debug, PartialEq, Eq)]
enum Heard {
  Offered(i64),
  RanHere(i64),
  Returned(i64),
  /// The thread that runs the ticket has started it.
  Started(i64),
}

struct Call {
  heard: Sender<Heard>,
  answers: Receiver<Answer>,
}

#[derive(Default)]
struct PoolState {
  /// The threads that make a call. Every other thread is refused, except
  /// while the system starts.
  calls: BTreeMap<String, i64>,
  lines: BTreeMap<i64, Call>,
  refused: BTreeSet<i64>,
  tickets: BTreeMap<i64, Runnable>,
  starting: Option<Vec<Runnable>>,
}

/// A pool whose answers the walk gives.
#[derive(Clone, Default)]
struct AskedPool(Arc<Mutex<PoolState>>);

impl AskedPool {
  fn key(id: ThreadId) -> String {
    format!("{id:?}")
  }

  fn take(&self, call: i64) -> Option<Runnable> {
    self.0.lock().unwrap().tickets.remove(&call)
  }
}

impl DispatcherExecutor for AskedPool {
  fn execute(&self, ticket: Runnable) -> result::Result<(), RejectedExecution> {
    let mut state = self.0.lock().unwrap();
    if let Some(starting) = &mut state.starting {
      starting.push(ticket);
      return Ok(());
    }
    let call = state.calls.get(&Self::key(thread::current().id())).copied();
    // The kernel offers a refused ticket once more.
    let Some(call) = call.filter(|call| !state.refused.contains(call)) else {
      return Err(RejectedExecution::new(ticket));
    };
    state.tickets.insert(call, ticket);
    let line = state.lines.remove(&call).expect("a call offers one ticket");
    drop(state);
    line.heard.send(Heard::Offered(call)).expect("the walk listens");
    loop {
      match line.answers.recv() {
        | Ok(Answer::Accept) => return Ok(()),
        | Ok(Answer::RunHere) => {
          self.take(call).expect("the pool has the ticket").run();
          line.heard.send(Heard::RanHere(call)).expect("the walk listens");
        },
        | Ok(Answer::Refuse) | Err(_) => {
          self.0.lock().unwrap().refused.insert(call);
          return self.take(call).map_or(Ok(()), |ticket| Err(RejectedExecution::new(ticket)));
        },
      }
    }
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for AskedPool {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

/// What a user, a caller that looks for work, or the pool can see.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct SettleTicketState {
  calls: BTreeMap<i64, String>,
  work: BTreeMap<i64, String>,
  settling: BTreeMap<i64, bool>,
  marked: bool,
}

/// The threads on which the pool runs work.
type PoolThreads = Arc<Mutex<BTreeSet<String>>>;

struct SettleTicketDriver {
  executor: Arc<Executor>,
  pool: AskedPool,
  pool_threads: PoolThreads,
  /// Who ran each piece of work, as often as it ran.
  ran: Arc<Mutex<BTreeMap<i64, Vec<&'static str>>>>,
  heard: Receiver<Heard>,
  tells: Sender<Heard>,
  answers: BTreeMap<i64, Sender<Answer>>,
  threads: Vec<JoinHandle<()>>,
  /// Lets a started ticket look at the tables.
  gates: BTreeMap<i64, (Sender<()>, JoinHandle<()>)>,
  calls: BTreeMap<i64, String>,
  left: BTreeSet<i64>,
}

impl Default for SettleTicketDriver {
  fn default() -> Self {
    let pool = AskedPool::default();
    pool.0.lock().unwrap().starting = Some(Vec::new());
    let boundary = Arc::new(ChannelBoundary::new());
    let locks = Arc::new(StdLockFactory);
    let executor = executor_on("SettleTicket", &boundary, Arc::new(pool.clone()), Throughput::new(5), locks);
    loop {
      let tickets = pool.0.lock().unwrap().starting.as_mut().map(mem::take).unwrap_or_default();
      if tickets.is_empty() {
        break;
      }
      tickets.into_iter().for_each(Runnable::run);
    }
    pool.0.lock().unwrap().starting = None;
    let (tells, heard) = mpsc::channel();
    Self {
      executor,
      pool,
      pool_threads: Arc::default(),
      ran: Arc::default(),
      heard,
      tells,
      answers: BTreeMap::new(),
      threads: Vec::new(),
      gates: BTreeMap::new(),
      calls: CALLS.map(|call| (call, String::from("NotYet"))).into(),
      left: BTreeSet::new(),
    }
  }
}

impl SettleTicketDriver {
  /// Puts the callback `call` where the close of the system puts it.
  fn leave(executor: &Executor, call: i64, ran: Arc<Mutex<BTreeMap<i64, Vec<&'static str>>>>, pool: PoolThreads) {
    let callback = Box::new(move || {
      let on_pool = pool.lock().unwrap().contains(&AskedPool::key(thread::current().id()));
      ran.lock().unwrap().entry(call).or_default().push(if on_pool { "ByPool" } else { "ByCaller" });
    });
    executor.settle_attention.raise_end();
    executor.inner.with(|s| s.drained_system_callbacks.push(callback));
  }

  fn hear(&self) -> Result<Heard> {
    let heard = self.heard.recv_timeout(dilated(Duration::from_secs(10)));
    heard.map_err(|_| io::Error::other("a thread of the walk does not come to its next step").into())
  }

  fn expect(&self, expected: &Heard) -> Result<()> {
    match self.hear()? {
      | heard if heard == *expected => Ok(()),
      | heard => Err(io::Error::other(format!("{heard:?} instead of {expected:?}")).into()),
    }
  }

  /// Makes `call` on a thread of its own, until it offers a ticket or returns.
  fn call(&mut self, call: i64, offers: &str, work: impl FnOnce(&Arc<Executor>) + Send + 'static) -> Result<()> {
    let (answers, line) = mpsc::channel();
    let (executor, pool, tells) = (Arc::clone(&self.executor), self.pool.clone(), self.tells.clone());
    self.answers.insert(call, answers);
    self.threads.push(thread::spawn(move || {
      {
        let mut state = pool.0.lock().unwrap();
        state.calls.insert(AskedPool::key(thread::current().id()), call);
        state.lines.insert(call, Call { heard: tells.clone(), answers: line });
      }
      work(&executor);
      drop(executor);
      tells.send(Heard::Returned(call)).ok();
    }));
    let now = match self.hear()? {
      | Heard::Offered(offered) if offered == call => offers,
      | Heard::Returned(returned) if returned == call => "Returned",
      | heard => return Err(io::Error::other(format!("{heard:?} in call {call}")).into()),
    };
    self.calls.insert(call, String::from(now));
    Ok(())
  }

  fn leaves_the_end(&mut self, call: i64) -> Result<()> {
    self.left.insert(call);
    let (ran, pool) = (Arc::clone(&self.ran), Arc::clone(&self.pool_threads));
    self.call(call, "Leaves", move |executor| {
      Executor::lend(executor, |executor| Self::leave(executor, call, ran, pool));
    })
  }

  /// What `ActorSystem::terminate` does once the coordinated shutdown has started.
  fn asks_only(&mut self, call: i64) -> Result<()> {
    self.call(call, "Asks", |executor| {
      if !executor.try_hand_end_to_pool() {
        executor.drain_internal_tasks();
      }
    })
  }

  /// What `EndWait::drive` does.
  fn drives_the_end(&mut self, call: i64) -> Result<()> {
    self.left.insert(call);
    let (ran, pool) = (Arc::clone(&self.ran), Arc::clone(&self.pool_threads));
    self.call(call, "Leaves", move |executor| {
      executor.take_left_settle();
      executor.drain_internal_tasks();
      Executor::lend_for_end_drive(executor, |executor| Self::leave(executor, call, ran, pool));
    })
  }

  /// A run of the default dispatcher whose actor was the last.
  fn runs_a_default_ticket(&mut self, call: i64) -> Result<()> {
    self.left.insert(call);
    let (ran, pool) = (Arc::clone(&self.ran), Arc::clone(&self.pool_threads));
    let is_default = |slot: &usize| self.executor.manual.pool().is_some_and(|pool| pool.is_default_slot(*slot));
    let slot = (0..64).find(is_default).ok_or_else(|| io::Error::other("the pool has a default slot"))?;
    self.call(call, "Leaves", move |executor| {
      pool.lock().unwrap().insert(AskedPool::key(thread::current().id()));
      Self::leave(executor, call, ran, pool);
      Executor::run_pooled_ticket(executor, slot, None);
    })
  }

  fn answer(&mut self, call: i64, answer: Answer) -> Result<()> {
    let line = self.answers.get(&call).ok_or_else(|| io::Error::other("the call has not begun"))?;
    let expected = if matches!(answer, Answer::RunHere) { Heard::RanHere(call) } else { Heard::Returned(call) };
    line.send(answer).map_err(io::Error::other)?;
    self.expect(&expected)?;
    if expected == Heard::Returned(call) {
      self.calls.insert(call, String::from("Returned"));
    }
    Ok(())
  }

  fn starts(&mut self, call: i64) -> Result<()> {
    let ticket = self.pool.take(call).ok_or_else(|| io::Error::other("the pool has no such ticket"))?;
    let (open, gate) = mpsc::channel::<()>();
    let tells = self.tells.clone();
    // The pool refuses this thread, so the task waits in the queue for the ticket.
    let is_handed = self.executor.internal_task_executor.try_execute_async(Box::new(move || {
      tells.send(Heard::Started(call)).ok();
      gate.recv().ok();
    }));
    assert!(!is_handed, "the pool refuses the thread of the walk");
    let pool_threads = Arc::clone(&self.pool_threads);
    let runs = thread::spawn(move || {
      pool_threads.lock().unwrap().insert(AskedPool::key(thread::current().id()));
      ticket.run();
    });
    self.gates.insert(call, (open, runs));
    self.expect(&Heard::Started(call))
  }

  fn settles(&mut self, call: i64) -> Result<()> {
    let (open, runs) = self.gates.remove(&call).ok_or_else(|| io::Error::other("the ticket has not started"))?;
    drop(open);
    runs.join().map_err(|_| io::Error::other("the ticket panics").into())
  }

  fn loses(&mut self, call: i64) -> Result<()> {
    let ticket = self.pool.take(call).ok_or_else(|| io::Error::other("the pool has no such ticket"))?;
    drop(ticket);
    Ok(())
  }
}

impl Drop for SettleTicketDriver {
  fn drop(&mut self) {
    // A thread that still offers its ticket hears that the walk is over.
    self.answers.clear();
    for (_, (open, runs)) in mem::take(&mut self.gates) {
      drop(open);
      runs.join().ok();
    }
    for call in self.threads.drain(..) {
      call.join().ok();
    }
    self.pool.0.lock().unwrap().tickets.clear();
  }
}

impl Driver for SettleTicketDriver {
  type State = SettleTicketState;

  fn step(&mut self, step: &Step) -> Result<()> {
    let call = || pick_i64(step, "n");
    match step.action_taken.as_str() {
      | "init" | "initWith" => {
        *self = Self::default();
        Ok(())
      },
      | "over" => Ok(()),
      | "leavesTheEnd" => self.leaves_the_end(call()?),
      | "asksOnly" => self.asks_only(call()?),
      | "accepts" => self.answer(call()?, Answer::Accept),
      | "refuses" => self.answer(call()?, Answer::Refuse),
      | "starts" => self.starts(call()?),
      | "settles" => self.settles(call()?),
      | "losesTheTicket" => self.loses(call()?),
      | "runsOnItsOfferer" => self.answer(call()?, Answer::RunHere),
      | "drivesTheEnd" => self.drives_the_end(call()?),
      | "runsADefaultTicket" => self.runs_a_default_ticket(call()?),
      | other => Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
  }
}

impl State<SettleTicketDriver> for SettleTicketState {
  fn from_driver(driver: &SettleTicketDriver) -> Result<Self> {
    let ran = driver.ran.lock().unwrap();
    let work = |call: i64| match ran.get(&call).map(Vec::as_slice) {
      | None if driver.left.contains(&call) => String::from("Left"),
      | None => String::from("None"),
      | Some(by) => by.join(" and "),
    };
    Ok(Self {
      calls: driver.calls.clone(),
      work: CALLS.map(|call| (call, work(call))).into(),
      settling: CALLS.map(|call| (call, driver.gates.contains_key(&call))).into(),
      marked: driver.executor.has_internal_tasks(),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn settle_ticket_matches_quint_spec() {
  let name = stringify!(settle_ticket_matches_quint_spec);
  run_mbt(name, SPEC, None, SEED, SAMPLES, STEPS, SettleTicketDriver::default());
}

type Mutant = TraceMutant<'static, SettleTicketState>;

/// The calls that differ, each with what the model and the kernel say of it.
fn parted_calls<'a>(model: &'a SettleTicketState, kernel: &'a SettleTicketState) -> Vec<(&'a str, &'a str)> {
  let pairs = model.calls.values().zip(kernel.calls.values());
  pairs.filter(|(model, kernel)| model != kernel).map(|(model, kernel)| (model.as_str(), kernel.as_str())).collect()
}

/// The pieces of work that differ, each with what the model and the kernel say of it.
fn parted_work<'a>(model: &'a SettleTicketState, kernel: &'a SettleTicketState) -> Vec<(&'a str, &'a str)> {
  let pairs = model.work.values().zip(kernel.work.values());
  pairs.filter(|(model, kernel)| model != kernel).map(|(model, kernel)| (model.as_str(), kernel.as_str())).collect()
}

/// The model relies on a ticket on which the kernel does not.
fn relies_too_early(model: &SettleTicketState, kernel: &SettleTicketState) -> bool {
  matches!(parted_calls(model, kernel)[..], [("Returned", "Leaves" | "Asks")])
    && model.work == kernel.work
    && model.marked == kernel.marked
}

/// The model offers a ticket although another one waits.
fn offers_one_more(model: &SettleTicketState, kernel: &SettleTicketState) -> bool {
  matches!(parted_calls(model, kernel)[..], [("Leaves" | "Asks", "Returned")])
    && model.work == kernel.work
    && model.marked == kernel.marked
}

/// The model leaves work behind that the kernel does in the same call.
fn leaves_work_behind(model: &SettleTicketState, kernel: &SettleTicketState) -> bool {
  let parted = parted_work(model, kernel);
  model.calls == kernel.calls
    && !parted.is_empty()
    && parted.iter().all(|parts| matches!(parts, ("Left", "ByCaller" | "ByPool")))
}

/// The model tells no caller that the ticket is lost.
fn hides_the_loss(model: &SettleTicketState, kernel: &SettleTicketState) -> bool {
  !model.marked && kernel.marked && model.calls == kernel.calls && model.work == kernel.work
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn settle_ticket_rejects_each_broken_rule() {
  macro_rules! broken {
    ($rule:literal, $differs:expr) => {
      Mutant {
        name: $rule,
        from: "action init = initWith(\"kernel\")",
        to: concat!("action init = initWith(\"", $rule, "\")"),
        differs: $differs,
      }
    };
  }
  assert_rejects_mutants_with_start(
    stringify!(settle_ticket_rejects_each_broken_rule),
    SPEC,
    (SEED, SAMPLES, STEPS),
    &[
      broken!("reliesOnAnOffer", relies_too_early),
      broken!("offersEachTime", offers_one_more),
      broken!("forgetsAnEarlyStart", relies_too_early),
      broken!("keepsAStartedTicket", relies_too_early),
      broken!("servesALostOffer", leaves_work_behind),
      broken!("hidesALoss", hides_the_loss),
      broken!("handsTheDriveOver", leaves_work_behind),
    ],
    |step| matches!(step.action_taken.as_str(), "init" | "initWith"),
    SettleTicketDriver::default,
  );
}
