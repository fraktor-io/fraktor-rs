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

//! 1:1 model-based tests replaying `specs/pooled_boundary_delivery.qnt`
//! against a real [`Executor`] whose default dispatcher has an executor
//! (#2395).
//!
//! The pool keeps its tickets until the replay takes one, so each step of the
//! model is one call of the code the system runs:
//!
//! - `check(e)`: reads the gate. A closed one makes the whole send, which goes
//!   through `BoundaryGate::post`.
//! - `submit(e)`: the whole send through `BoundaryGate::post` while the gate is
//!   open. When the routes have closed since the `check`, what that send does
//!   past the gate it read open (`SharedTables::deliver_on_pool`).
//! - `takeTicket(t)`: the first half of `SharedTables::run_ticket`, which takes
//!   the first task that can run (`ManualExecutor::pop_for`) or keeps the
//!   ticket (`park_ticket`).
//! - `finish(t)`: the second half, `SharedTables::run_ticket_task`.
//! - `takeForEnd`, `runForEnd`: the two halves of the drive of a caller that
//!   finishes the end itself (`SharedTables::run_end_until_idle`),
//!   `SharedTables::take_task` and `SharedTables::run_task`.
//! - `closeRoutes`: the section of `SharedTables::finish_if_ready` that closes
//!   the routes, which needs that no run is active.
//! - `closeList`: `SharedTables::finish_termination`, which follows it.
//!
//! What becomes of an envelope is read from the event stream: both guardians
//! leave the message unhandled when it is delivered, and a dead letter carries
//! it when it is not. The tickets, the parked tickets, the envelopes in
//! delivery, the closed gate and the boundary are read from the executor and
//! its pool. Only which envelopes were sent is the driver's bookkeeping.
//!
//! The two halves of `run_ticket` are called apart so that two deliveries can
//! overlap on one test thread. That the ticket itself runs them, on two real
//! threads, is checked by `crates/actor/bundle/tests/pooled_boundary_delivery_test.rs`.

use alloc::{collections::BTreeMap, format, string::String, vec::Vec};
use core::mem;

use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::pooled_ticket_test::{pooled_executor, HeldPool};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::UnhandledMessage;
use crate::kernel::dispatch::calling_thread::{ManualExecutor, ManualTask, ReadyTask};
use crate::kernel::event::{EventClass, EventStream};
use crate::kernel::executor::executor_value::{
  ActorCell, ActorRef, DrivenTasks, Executor, InRunGuard, Message, TakenTask,
};
use crate::kernel::executor::{FunctionBoundary, ShardBoundary};
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_mutants, pick_i64, run_mbt, ChannelBoundary, StdLockFactory, TraceMutant};

use std::io;
use std::sync::Mutex;
const SPEC: &str = "../../crates/actor/bundle/specs/pooled_boundary_delivery.qnt";
const SEED: &str = "0x2395";
const SAMPLES: usize = 1000;
const STEPS: usize = 14;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PooledBoundaryDeliveryState {
  at: BTreeMap<i64, String>,
  tickets: i64,
  parked: i64,
  holding: BTreeMap<i64, i64>,
  for_end: i64,
  closed: bool,
  last_action: String,
}

/// The number of an envelope of the model.
#[derive(Clone, Copy, Debug)]
struct Number(i64);

/// What the event stream said of each envelope.
type Outcomes = Arc<Mutex<BTreeMap<i64, Vec<&'static str>>>>;

/// What the caller that finishes the end has taken, and the context of the run
/// it entered with it. The run stays active in the executor meanwhile.
struct TakenForEnd {
  number: i64,
  ready: ReadyTask<ActorCell>,
  run_of: Option<usize>,
}

struct PooledBoundaryDeliveryDriver {
  executor: Arc<Executor>,
  boundary: Arc<ChannelBoundary>,
  pool: HeldPool,
  outcomes: Outcomes,
  sent: BTreeMap<i64, &'static str>,
  holding: BTreeMap<i64, (i64, ReadyTask<ActorCell>)>,
  for_end: Option<TakenForEnd>,
  last_action: &'static str,
}

/// Records what each number becomes, on the thread that publishes it.
fn listen(executor: &Arc<Executor>) -> Outcomes {
  let outcomes: Outcomes = Arc::default();
  let seen = Arc::clone(&outcomes);
  let record = Arc::new(move |_: &ActorRef, event: Message| {
    let dead = event.downcast_ref::<DeadLetter>().map(|letter| (letter.message().clone(), "dead"));
    let unhandled = event.downcast_ref::<UnhandledMessage>().map(|found| (found.message().clone(), "delivered"));
    let Some((message, outcome)) = dead.or(unhandled) else {
      return;
    };
    if let Some(Number(number)) = message.downcast_ref::<Number>() {
      seen.lock().unwrap().entry(*number).or_default().push(outcome);
    }
  });
  let listener = next_actor_ref(executor.root.with_child("outcomes"), Arc::new(FunctionBoundary::new(record)));
  let system = WeakActorSystem::new(
    String::from("PooledBoundaryDelivery"),
    Arc::downgrade(executor),
    Arc::downgrade(&executor.boundary),
    executor.dead_letters_weak(),
    executor.scheduler_weak(),
    executor.default_task_executor_weak(),
  );
  let stream = EventStream::new(system, false);
  assert!(stream.subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>()));
  assert!(stream.subscribe(Some(listener), EventClass::of::<UnhandledMessage>()));
  executor.set_dead_letter_bus(stream.downgrade());
  executor.set_event_stream(stream);
  outcomes
}

impl Default for PooledBoundaryDeliveryDriver {
  fn default() -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let pool = HeldPool::default();
    let executor = pooled_executor("PooledBoundaryDelivery", &boundary, &pool, Arc::new(StdLockFactory));
    let outcomes = listen(&executor);
    while pool.run_next() {}
    Self {
      executor,
      boundary,
      pool,
      outcomes,
      sent: (1..=3).map(|number| (number, "unsent")).collect(),
      holding: BTreeMap::new(),
      for_end: None,
      last_action: "init",
    }
  }
}

/// Returns the number of the envelope that `ready` delivers.
fn number_of(ready: &ReadyTask<ActorCell>) -> Result<i64> {
  let number = match &ready.0 {
    | ManualTask::Envelope(envelope) => envelope.message().downcast_ref::<Number>().map(|number| number.0),
    | _ => None,
  };
  Ok(number.ok_or_else(|| io::Error::other("the task is other work than an envelope"))?)
}

impl PooledBoundaryDeliveryDriver {
  fn recipient(&self, number: i64) -> ActorRef {
    if number == 3 {
      self.executor.root_guardian.clone()
    } else {
      self.executor.system_guardian.clone()
    }
  }

  fn slot(&self) -> usize {
    self.executor.manual.pool().and_then(|pool| pool.default_slot()).expect("the default dispatcher has an executor")
  }

  fn check(&mut self, number: i64) {
    if self.executor.is_terminated() {
      let recipient = self.recipient(number);
      recipient.tell(Number(number), recipient.no_sender());
      self.sent.insert(number, "submitted");
    } else {
      self.sent.insert(number, "checked");
    }
  }

  fn submit(&mut self, number: i64) {
    let recipient = self.recipient(number);
    let sender = recipient.no_sender();
    if self.executor.is_terminated() {
      let left = self.executor.deliver_on_pool(Envelope::new(recipient, Message::new(Number(number)), sender));
      assert!(left.is_none(), "a system with a pool leaves no envelope to the boundary");
    } else {
      recipient.tell(Number(number), sender);
    }
    self.sent.insert(number, "submitted");
  }

  fn take_ticket(&mut self, thread: i64) -> Result<()> {
    if !self.pool.take_ticket() {
      return Err(io::Error::other("the pool holds no ticket").into());
    }
    match ManualExecutor::pop_for(&self.executor.manual, self.slot()) {
      | Some(ready) => {
        self.holding.insert(thread, (number_of(&ready)?, ready));
      },
      | None => self.executor.manual.park_ticket(self.slot()),
    }
    Ok(())
  }

  fn finish(&mut self, thread: i64) -> Result<()> {
    let (_, ready) = self.holding.remove(&thread).ok_or_else(|| io::Error::other("the thread delivers nothing"))?;
    let in_run = InRunGuard::try_enter(&self.executor).ok_or_else(|| io::Error::other("the system has closed"))?;
    self.executor.run_ticket_task(in_run, ready);
    Ok(())
  }

  /// Finding nothing that can run leaves `for_end` empty, so a caller that
  /// ignored the turns, in the model or in the executor, shows in the state.
  fn take_for_end(&mut self) -> Result<()> {
    if let Some(TakenTask { task: ready, in_run }) = self.executor.take_task(DrivenTasks::All) {
      let run_of = in_run.map(|guard| {
        let context = guard.context;
        // The run goes on until `run_for_end` leaves it.
        mem::forget(guard);
        context
      });
      self.for_end = Some(TakenForEnd { number: number_of(&ready)?, ready, run_of });
    }
    Ok(())
  }

  fn run_for_end(&mut self) -> Result<()> {
    let taken = self.for_end.take().ok_or_else(|| io::Error::other("the caller has taken nothing"))?;
    let in_run = taken.run_of.map(|context| InRunGuard { shared: &self.executor, context, left: false });
    self.executor.run_task(TakenTask { task: taken.ready, in_run }, None);
    Ok(())
  }

  fn close_routes(&self) -> Result<()> {
    let refused = self.executor.inner.with(|s| (s.active_runs == 0).then(|| self.executor.close_routes(s)));
    drop(refused.ok_or_else(|| io::Error::other("a run is active"))?);
    Ok(())
  }

  /// Returns where envelope `number` is.
  fn place(&self, number: i64) -> String {
    let outcomes = self.outcomes.lock().unwrap().get(&number).cloned().unwrap_or_default();
    let place = match outcomes.as_slice() {
      | [outcome] => *outcome,
      | [] if self.holding.values().any(|(held, _)| *held == number) => "delivering",
      | [] if self.for_end.as_ref().is_some_and(|taken| taken.number == number) => "taken",
      | [] if self.sent[&number] != "submitted" => self.sent[&number],
      | [] if self.boundary.has_pending() => "boundary",
      | [] if self.executor.manual.is_empty() => "lost",
      | [] => "list",
      | _ => "delivered twice",
    };
    String::from(place)
  }
}

impl Driver for PooledBoundaryDeliveryDriver {
  type State = PooledBoundaryDeliveryState;

  fn step(&mut self, step: &Step) -> Result<()> {
    self.last_action = match step.action_taken.as_str() {
      | "init" | "initWith" => {
        *self = Self::default();
        return Ok(());
      },
      | "check" => {
        self.check(pick_i64(step, "e")?);
        "check"
      },
      | "submit" => {
        self.submit(pick_i64(step, "e")?);
        "submit"
      },
      | "takeTicket" => {
        self.take_ticket(pick_i64(step, "t")?)?;
        "takeTicket"
      },
      | "finish" => {
        self.finish(pick_i64(step, "t")?)?;
        "finish"
      },
      | "takeForEnd" => {
        self.take_for_end()?;
        "takeForEnd"
      },
      | "runForEnd" => {
        self.run_for_end()?;
        "runForEnd"
      },
      | "closeRoutes" => {
        self.close_routes()?;
        "closeRoutes"
      },
      | "closeList" => {
        self.executor.finish_termination();
        "closeList"
      },
      | "stutter" => "stutter",
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    };
    Ok(())
  }
}

impl State<PooledBoundaryDeliveryDriver> for PooledBoundaryDeliveryState {
  fn from_driver(driver: &PooledBoundaryDeliveryDriver) -> Result<Self> {
    let closed = driver.executor.is_terminated();
    let count = |n: usize| i64::try_from(n).expect("a count of tickets");
    let parked = driver.executor.manual.pool().map_or(0, |pool| pool.parked_counts().iter().map(|(_, n)| n).sum());
    Ok(Self {
      at: (1..=3).map(|number| (number, driver.place(number))).collect(),
      // The tickets left after the routes have closed do nothing.
      tickets: if closed { 0 } else { count(driver.pool.held()) },
      parked: if closed { 0 } else { count(parked) },
      holding: (1..=2).map(|thread| (thread, driver.holding.get(&thread).map_or(0, |(number, _)| *number))).collect(),
      for_end: driver.for_end.as_ref().map_or(0, |taken| taken.number),
      closed,
      last_action: String::from(driver.last_action),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pooled_boundary_delivery_matches_quint_spec() {
  run_mbt(
    stringify!(pooled_boundary_delivery_matches_quint_spec),
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    PooledBoundaryDeliveryDriver::default(),
  );
}

type Mutant = TraceMutant<'static, PooledBoundaryDeliveryState>;

/// Whether an envelope is at `model` in the model and at `rust` in the
/// executor.
fn placed(states: (&PooledBoundaryDeliveryState, &PooledBoundaryDeliveryState), model: &str, rust: &str) -> bool {
  states.0.at.iter().any(|(number, place)| place == model && states.1.at[number] == rust)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn pooled_boundary_delivery_rejects_each_mutant() {
  const FIXED: &str = "action init = initWith(\"fixed\")";
  assert_rejects_mutants(
    stringify!(pooled_boundary_delivery_matches_quint_spec),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant {
        name: "leave-at-boundary",
        from: FIXED,
        to: "action init = initWith(\"leaveAtBoundary\")",
        differs: |model, rust| {
          // Once the routes have closed, the list still takes the envelope,
          // but no ticket counts.
          model.last_action == "submit"
            && placed((model, rust), "boundary", "list")
            && (model.closed || rust.tickets > model.tickets)
        },
      },
      Mutant {
        name: "no-turns",
        from: FIXED,
        to: "action init = initWith(\"noTurns\")",
        differs: |model, rust| match model.last_action.as_str() {
          | "takeTicket" => placed((model, rust), "delivering", "list"),
          | "takeForEnd" => placed((model, rust), "taken", "list"),
          | _ => false,
        },
      },
      Mutant {
        name: "drop-parked",
        from: FIXED,
        to: "action init = initWith(\"dropParked\")",
        differs: |model, rust| {
          matches!(model.last_action.as_str(), "finish" | "runForEnd")
            && model.parked > rust.parked
            && rust.tickets > model.tickets
        },
      },
      Mutant {
        name: "drop-at-close",
        from: FIXED,
        to: "action init = initWith(\"dropAtClose\")",
        differs: |model, rust| model.last_action == "closeList" && placed((model, rust), "lost", "dead"),
      },
      Mutant {
        name: "drop-refused",
        from: FIXED,
        to: "action init = initWith(\"dropRefused\")",
        differs: |model, rust| model.last_action == "submit" && placed((model, rust), "lost", "dead"),
      },
      Mutant {
        name: "drop-taken",
        from: FIXED,
        to: "action init = initWith(\"dropTaken\")",
        differs: |model, rust| model.last_action == "runForEnd" && placed((model, rust), "lost", "dead"),
      },
    ],
    PooledBoundaryDeliveryDriver::default,
  );
}
