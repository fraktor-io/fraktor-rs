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

//! Model-based tests that replay `specs/set_once.qnt` traces against a real
//! [`SetOnce`] via `quint-connect` (#2535).
//!
//! Each of the model's two contexts is a worker thread. It makes its value in
//! the argument of [`SetOnce::set`], as the kernel's callers do, and stops in
//! the middle of that for as long as the trace says. So a put and a look of
//! one context meet a maker of the other one that is not done, and a maker
//! that fails unwinds out of the argument. A put that gives no answer while
//! that maker stops counts as waiting.
//!
//! After each step the driver reads the slot itself, and compares what it
//! keeps with the model, what each context saw and got back, and how often
//! each value was dropped, which the values count themselves.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use core::time::Duration;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::SetOnce;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_mutants, dilated, pick_value, run_mbt, TraceMutant};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/set_once_impl.qnt";
const SEED: &str = "0x2535";
const SAMPLES: usize = 200;
const STEPS: usize = 16;
const CONTEXTS: [&str; 2] = ["A", "B"];
const NO_VALUE: i64 = 0;
const MAX_VALUES: i64 = 4;

/// How long an answer that must come may take.
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SetOnceState {
  making: BTreeSet<String>,
  waiting: BTreeSet<String>,
  finished: i64,
  kept: i64,
  handed_back: BTreeMap<String, i64>,
  seen: BTreeMap<String, i64>,
  drops: BTreeMap<i64, i64>,
  open: bool,
}

/// How often each value was dropped, from the value 1 on.
struct Drops(Vec<AtomicI64>);

struct Value {
  number: i64,
  drops: Arc<Drops>,
}

impl Drop for Value {
  fn drop(&mut self) {
    self.drops.0[self.number as usize - 1].fetch_add(1, Ordering::Relaxed);
  }
}

enum Cmd {
  BeginMaking,
  Fail,
  Finish(Value),
  Look,
  DropHandedBack,
  LetGoOfTheSlot,
}

#[derive(Debug, PartialEq, Eq)]
enum Ack {
  Making,
  Failed,
  Kept(i64),
  HandedBack(i64),
  Saw(i64),
  Done,
}

/// The payload of a maker's panic. It is raised with `resume_unwind`, which
/// skips the panic hook.
struct Unwinding;

fn number_in(slot: &SetOnce<Value>) -> i64 {
  slot.get().map_or(NO_VALUE, |value| value.number)
}

fn make(cmds: &Receiver<Cmd>, acks: &Sender<Ack>) -> Value {
  drop(acks.send(Ack::Making));
  match cmds.recv() {
    | Ok(Cmd::Finish(value)) => value,
    | Ok(Cmd::Fail) | Err(_) => panic::resume_unwind(Box::new(Unwinding)),
    | Ok(_) => panic!("a context that is making a value takes no other step"),
  }
}

fn serve(slot: Arc<SetOnce<Value>>, cmds: &Receiver<Cmd>, acks: &Sender<Ack>) {
  let mut slot = Some(slot);
  let mut handed_back = None;
  let held = |slot: &Option<Arc<SetOnce<Value>>>| slot.clone().expect("the context holds on to the slot");
  while let Ok(cmd) = cmds.recv() {
    let ack = match cmd {
      | Cmd::BeginMaking => {
        let slot = held(&slot);
        let put = panic::catch_unwind(AssertUnwindSafe(|| match slot.set(Box::new(make(cmds, acks))) {
          | Ok(kept) => (Ack::Kept(kept.number), None),
          | Err(value) => (Ack::HandedBack(value.number), Some(value)),
        }));
        match put {
          | Ok((ack, value)) => {
            handed_back = value;
            ack
          },
          | Err(payload) if payload.is::<Unwinding>() => Ack::Failed,
          | Err(payload) => panic::resume_unwind(payload),
        }
      },
      | Cmd::Look => Ack::Saw(number_in(&held(&slot))),
      | Cmd::DropHandedBack => {
        drop(handed_back.take());
        Ack::Done
      },
      | Cmd::LetGoOfTheSlot => {
        drop(slot.take());
        Ack::Done
      },
      | Cmd::Fail | Cmd::Finish(_) => panic!("the context is not making a value"),
    };
    drop(acks.send(ack));
  }
}

struct Worker {
  cmds: Sender<Cmd>,
  acks: Receiver<Ack>,
}

impl Worker {
  // The thread is left behind, not joined: closing its command channel ends
  // it, in the middle of a value too.
  fn spawn(slot: Arc<SetOnce<Value>>) -> Self {
    let (cmd_tx, cmd_rx) = mpsc::channel();
    let (ack_tx, ack_rx) = mpsc::channel();
    thread::spawn(move || serve(slot, &cmd_rx, &ack_tx));
    Self { cmds: cmd_tx, acks: ack_rx }
  }
}

fn mismatch(message: String) -> io::Error {
  io::Error::other(message)
}

// How often a replay took the steps that the slot is for. The traces are
// random, so the replay counts only when it took them.
#[derive(Default)]
struct Reached {
  puts_beside_a_maker: AtomicUsize,
  looks_beside_a_maker: AtomicUsize,
  puts_after_a_failed_maker: AtomicUsize,
  values_handed_back: AtomicUsize,
  slots_dropped_with_a_value: AtomicUsize,
  slots_dropped_empty: AtomicUsize,
}

struct SetOnceDriver {
  reached: Arc<Reached>,
  slot: Option<Arc<SetOnce<Value>>>,
  drops: Arc<Drops>,
  workers: BTreeMap<String, Worker>,
  making: BTreeSet<String>,
  waiting: BTreeSet<String>,
  finished: i64,
  failed: bool,
  handed_back: BTreeMap<String, i64>,
  seen: BTreeMap<String, i64>,
}

impl Default for SetOnceDriver {
  fn default() -> Self {
    let slot = Arc::new(SetOnce::new());
    let nothing: BTreeMap<String, i64> = CONTEXTS.iter().map(|c| ((*c).to_string(), NO_VALUE)).collect();
    Self {
      reached: Arc::new(Reached::default()),
      drops: Arc::new(Drops((0..MAX_VALUES).map(|_| AtomicI64::new(0)).collect())),
      workers: CONTEXTS.iter().map(|c| ((*c).to_string(), Worker::spawn(Arc::clone(&slot)))).collect(),
      slot: Some(slot),
      making: BTreeSet::new(),
      waiting: BTreeSet::new(),
      finished: 0,
      failed: false,
      handed_back: nothing.clone(),
      seen: nothing,
    }
  }
}

impl SetOnceDriver {
  // Sends `cmd` to the context and returns its answer, or `None` when it
  // gives none.
  fn ask(&self, c: &str, cmd: Cmd) -> Result<Option<Ack>> {
    let worker = self.workers.get(c).ok_or_else(|| mismatch(format!("unknown context {c}")))?;
    worker.cmds.send(cmd).map_err(|_| mismatch(format!("the worker of {c} is gone")))?;
    match worker.acks.recv_timeout(dilated(PATIENCE)) {
      | Ok(ack) => Ok(Some(ack)),
      | Err(RecvTimeoutError::Timeout) => Ok(None),
      | Err(RecvTimeoutError::Disconnected) => Err(mismatch(format!("the worker of {c} ended")).into()),
    }
  }

  fn expect(&self, c: &str, cmd: Cmd, expected: Ack) -> Result {
    match self.ask(c, cmd)? {
      | Some(ack) if ack == expected => Ok(()),
      | other => Err(mismatch(format!("{c} answered {other:?}, not {expected:?}")).into()),
    }
  }

  fn reach(&self, counter: fn(&Reached) -> &AtomicUsize, reached: bool) {
    counter(&self.reached).fetch_add(usize::from(reached), Ordering::Relaxed);
  }

  fn put_value(&mut self, c: &str) -> Result {
    self.making.remove(c);
    self.finished += 1;
    let number = self.finished;
    self.reach(|reached| &reached.puts_beside_a_maker, !self.making.is_empty());
    self.reach(|reached| &reached.puts_after_a_failed_maker, self.failed);
    match self.ask(c, Cmd::Finish(Value { number, drops: Arc::clone(&self.drops) }))? {
      | Some(Ack::Kept(kept)) if kept == number => {},
      | Some(Ack::HandedBack(back)) => {
        self.reach(|reached| &reached.values_handed_back, true);
        self.handed_back.insert(c.to_string(), back);
      },
      | Some(ack) => return Err(mismatch(format!("{c} put the value {number} and answered {ack:?}")).into()),
      | None => {
        self.waiting.insert(c.to_string());
      },
    }
    Ok(())
  }

  fn look(&mut self, c: &str) -> Result {
    self.reach(|reached| &reached.looks_beside_a_maker, !self.making.is_empty());
    match self.ask(c, Cmd::Look)? {
      | Some(Ack::Saw(number)) => self.seen.insert(c.to_string(), number),
      | other => return Err(mismatch(format!("{c} looked and answered {other:?}")).into()),
    };
    Ok(())
  }

  fn drop_slot(&mut self) -> Result {
    for c in CONTEXTS {
      self.expect(c, Cmd::LetGoOfTheSlot, Ack::Done)?;
    }
    let slot = self.slot.take().ok_or_else(|| mismatch("the slot is gone already".to_string()))?;
    let slot = Arc::into_inner(slot).ok_or_else(|| mismatch("a context still holds on to the slot".to_string()))?;
    let set = slot.get().is_some();
    self.reach(|reached| &reached.slots_dropped_with_a_value, set);
    self.reach(|reached| &reached.slots_dropped_empty, !set);
    drop(slot);
    Ok(())
  }
}

impl State<SetOnceDriver> for SetOnceState {
  fn from_driver(driver: &SetOnceDriver) -> Result<Self> {
    Ok(Self {
      making: driver.making.clone(),
      waiting: driver.waiting.clone(),
      finished: driver.finished,
      kept: driver.slot.as_ref().map_or(NO_VALUE, |slot| number_in(slot)),
      handed_back: driver.handed_back.clone(),
      seen: driver.seen.clone(),
      drops: (1..).zip(driver.drops.0.iter().map(|count| count.load(Ordering::Relaxed))).collect(),
      open: driver.slot.is_some(),
    })
  }
}

impl ReplayDriver for SetOnceDriver {
  type State = SetOnceState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let c = || pick_value::<String>(step, "c");
    match step.action_taken() {
      | "init" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::default() };
      },
      | "beginMaking" => {
        self.expect(&c()?, Cmd::BeginMaking, Ack::Making)?;
        self.making.insert(c()?);
      },
      | "failMaking" => {
        self.expect(&c()?, Cmd::Fail, Ack::Failed)?;
        self.making.remove(&c()?);
        self.failed = true;
      },
      | "putValue" => self.put_value(&c()?)?,
      | "look" => self.look(&c()?)?,
      | "dropHandedBack" => {
        self.expect(&c()?, Cmd::DropHandedBack, Ack::Done)?;
        self.handed_back.insert(c()?, NO_VALUE);
      },
      | "dropSlot" => self.drop_slot()?,
      | action => return Err(mismatch(format!("unexpected action `{action}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SetOnceDriver {
  type State = SetOnceState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn set_once_mbt() {
  let driver = SetOnceDriver::default();
  let reached = Arc::clone(&driver.reached);
  run_mbt("set_once_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
  for (step, count) in [
    ("put a value while the other context was making one", &reached.puts_beside_a_maker),
    ("looked while the other context was making a value", &reached.looks_beside_a_maker),
    ("put a value after a maker failed", &reached.puts_after_a_failed_maker),
    ("got a value back", &reached.values_handed_back),
    ("dropped a slot with a value", &reached.slots_dropped_with_a_value),
    ("dropped an empty slot", &reached.slots_dropped_empty),
  ] {
    assert!(count.load(Ordering::Relaxed) > 0, "no trace {step}");
  }
}

type Mutant = TraceMutant<'static, SetOnceState>;

// Negative controls: each mutant is a slot that breaks one of its promises,
// and the real slot rejects its traces at the first state that differs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn set_once_mbt_rejects_each_mutant() {
  assert_rejects_mutants(
    "set_once_mbt",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      // As `spin::Once` did: a put waits while the other context makes its
      // value.
      Mutant {
        name: "put-waits-for-a-maker",
        from: "      waiting' = waiting,\n      finished' = value,",
        to: "      waiting' = if (making.exclude(Set(c)) == Set()) waiting else waiting.union(Set(c)),\n      finished' = value,",
        differs: |model, rust| model.waiting != rust.waiting,
      },
      // The value that was put last wins.
      Mutant {
        name: "put-replaces-the-value",
        from: "kept' = if (taken) value else kept,",
        to: "kept' = value,",
        differs: |model, rust| model.kept != rust.kept,
      },
      // The context that comes second does not get its value back.
      Mutant {
        name: "put-keeps-the-lost-value",
        from: "handedBack' = if (taken) handedBack else handedBack.set(c, value),",
        to: "handedBack' = handedBack,",
        differs: |model, rust| model.handed_back != rust.handed_back,
      },
      // A look does not see the value that the slot keeps.
      Mutant {
        name: "look-misses-the-value",
        from: "seen' = seen.set(c, kept),",
        to: "seen' = seen.set(c, NO_VALUE),",
        differs: |model, rust| model.seen != rust.seen,
      },
      // The slot goes without dropping the value it keeps.
      Mutant {
        name: "slot-leaks-its-value",
        from: "drops' = if (kept == NO_VALUE) drops else drops.setBy(kept, n => n + 1),",
        to: "drops' = drops,",
        differs: |model, rust| model.drops != rust.drops,
      },
    ],
    SetOnceDriver::default,
  );
}
