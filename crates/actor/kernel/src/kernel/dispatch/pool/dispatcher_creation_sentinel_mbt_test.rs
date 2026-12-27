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

//! Replays `crates/actor/kernel/specs/boundary/dispatcher_creation_sentinel_boundary.qnt` on a
//! real [`LazyDispatcherExecutor`](super::super::LazyDispatcherExecutor) whose callers run on a
//! host that answers `Some(usize::MAX)` when it is asked for the calling context (#2456).
//!
//! | spec | the dispatcher |
//! |---|---|
//! | `firstAsks`, `secondAsks` | `executor()` on a thread of its own, which the factory holds |
//! | `factoryCallsBack` | `executor()` from inside the factory, on the thread of `first` |
//! | `firstReturns`, `secondReturns` | the factory lets the caller go |
//!
//! After each action the driver waits until every caller is at rest: in the factory, waiting for
//! the creation, or done. So a comparison never depends on how fast a thread runs.

use alloc::{
  format,
  rc::Rc,
  string::{String, ToString},
  sync::Arc as StdArc,
};
use core::cell::Cell;
use core::ptr;
use std::io;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::thread_local;
use std::time::Instant;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::*;
use crate::kernel::tests::{assert_all_rejected, rejected_as_named, spawn_on_a_host_that_answers_usize_max};
use fraktor_actor_port::execution_host;

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/dispatcher_creation_sentinel_boundary.qnt";
const SEED: &str = "0x2456";
const SAMPLES: usize = 60;
const STEPS: usize = 7;

/// How long a caller may take to come to rest.
const LIMIT: Duration = Duration::from_secs(10);

const FIRST: usize = 0;
const SECOND: usize = 1;

/// Where a call for the executor is.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Call {
  NotAsked,
  InFactory,
  Waiting,
  Got,
  Refused,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  first: Call,
  second: Call,
  call_back: Call,
  is_live: bool,
  calls: usize,
  shutdowns: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  state: Observed,
}

/// What the factory does next with the caller it holds.
enum Order {
  Return,
  CallBack,
}

thread_local! {
  /// Which caller of the model the thread is. The factory holds it once.
  static HELD_AS: Cell<Option<usize>> = const { Cell::new(None) };
}

/// What a call for the executor gave.
type Answer = Option<Arc<dyn DispatcherExecutor>>;

/// A caller on a thread of its own.
struct Caller {
  thread: JoinHandle<Answer>,
  orders: Sender<Order>,
  in_factory: bool,
}

/// A dispatcher that an actor is attached to, and its two callers.
struct Creation {
  callers: [Option<Caller>; 2],
  answers: [Call; 2],
  call_back: Call,
  /// The callers that entered the factory.
  entered: Receiver<usize>,
  /// What the call back from the factory got.
  called_back: Receiver<bool>,
  orders: StdArc<[Mutex<Option<Receiver<Order>>>; 2]>,
  _attachment: PoolAttachment,
  rig: Rig,
}

impl Creation {
  fn new() -> Self {
    let rig = Rig::new();
    let (enter, entered) = mpsc::channel();
    let (answer, called_back) = mpsc::channel();
    let orders: StdArc<[Mutex<Option<Receiver<Order>>>; 2]> = StdArc::new([Mutex::new(None), Mutex::new(None)]);
    let held = StdArc::clone(&orders);
    let dispatcher = Arc::downgrade(&rig.dispatcher);
    let gate = Mutex::new((enter, answer));
    *rig.factory.gate.lock() = Some(Arc::new(move || {
      let Some(caller) = HELD_AS.take() else {
        return;
      };
      let (enter, answer) = gate.lock().clone();
      let orders = held[caller].lock().take().expect("a caller is held once");
      enter.send(caller).expect("the replay listens");
      // A walk that ends early drops the sender, which lets the caller go.
      while let Ok(Order::CallBack) = orders.recv() {
        let got = dispatcher.upgrade().and_then(|dispatcher| dispatcher.executor());
        answer.send(got.is_some()).expect("the replay listens");
      }
    }));
    let _attachment = PoolAttachment::shared(&rig.dispatcher);
    Self {
      callers: [None, None],
      answers: [Call::NotAsked; 2],
      call_back: Call::NotAsked,
      entered,
      called_back,
      orders,
      _attachment,
      rig,
    }
  }

  fn ask(&mut self, caller: usize) -> MbtResult {
    let (orders, held) = mpsc::channel();
    *self.orders[caller].lock() = Some(held);
    let dispatcher = Arc::clone(&self.rig.dispatcher);
    let thread = spawn_on_a_host_that_answers_usize_max(move || {
      assert_eq!(execution_host().context_id(), Some(usize::MAX), "the caller runs on the host of the model");
      HELD_AS.set(Some(caller));
      dispatcher.executor()
    });
    self.callers[caller] = Some(Caller { thread, orders, in_factory: false });
    self.come_to_rest()
  }

  fn order(&mut self, caller: usize, order: Order) -> MbtResult {
    let held = self.callers[caller].as_mut().ok_or_else(|| io::Error::other("the caller has not asked"))?;
    held.in_factory = matches!(order, Order::CallBack);
    held.orders.send(order)?;
    Ok(())
  }

  fn let_go(&mut self, caller: usize) -> MbtResult {
    self.order(caller, Order::Return)?;
    self.come_to_rest()
  }

  fn call_back(&mut self) -> MbtResult {
    self.order(FIRST, Order::CallBack)?;
    let got = self.called_back.recv_timeout(dilated(LIMIT))?;
    self.call_back = if got { Call::Got } else { Call::Refused };
    Ok(())
  }

  /// Waits until each caller is in the factory, waits for the creation, or is done.
  fn come_to_rest(&mut self) -> MbtResult {
    let deadline = Instant::now() + dilated(LIMIT);
    loop {
      while let Ok(caller) = self.entered.try_recv() {
        self.callers[caller].as_mut().expect("the caller has asked").in_factory = true;
      }
      let waiting = self.rig.dispatcher.creation_waiters().is_some_and(|waiters| waiters > 0);
      let mut moving = false;
      for caller in [FIRST, SECOND] {
        match &self.callers[caller] {
          | None => {},
          | Some(held) if held.in_factory => self.answers[caller] = Call::InFactory,
          | Some(held) if held.thread.is_finished() => self.answers[caller] = self.answer_of(caller)?,
          | Some(_) if waiting => self.answers[caller] = Call::Waiting,
          | Some(_) => moving = true,
        }
      }
      if !moving {
        return Ok(());
      }
      if Instant::now() >= deadline {
        return Err(io::Error::other(format!("a caller does not come to rest: {:?}", self.answers)).into());
      }
      thread::yield_now();
    }
  }

  /// The answer of a caller that is done. The executor it got is the one of the dispatcher.
  fn answer_of(&mut self, caller: usize) -> MbtResult<Call> {
    let done = self.callers[caller].take().expect("the caller has asked");
    let Some(got) = done.thread.join().map_err(|_| io::Error::other("the caller panics"))? else {
      return Ok(Call::Refused);
    };
    let kept = self.rig.dispatcher.current_executor();
    if kept.is_some_and(|kept| ptr::addr_eq(Arc::as_ptr(&kept), Arc::as_ptr(&got))) {
      Ok(Call::Got)
    } else {
      Err(io::Error::other("the caller got an executor that the dispatcher does not keep").into())
    }
  }
}

/// How often the walks raced and called back while no executor was there.
#[derive(Clone, Copy, Debug, Default)]
struct Walked {
  races: usize,
  call_backs: usize,
}

#[derive(Default)]
struct CreationDriver {
  creation: Option<Creation>,
  walked: Rc<Cell<Walked>>,
}

impl State<CreationDriver> for Seen {
  fn from_driver(driver: &CreationDriver) -> MbtResult<Self> {
    let creation = driver.creation.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    let state = Observed {
      first: creation.answers[FIRST],
      second: creation.answers[SECOND],
      call_back: creation.call_back,
      is_live: creation.rig.dispatcher.current_executor().is_some(),
      calls: creation.rig.factory.made(),
      shutdowns: creation.rig.factory.shutdowns(),
    };
    Ok(Self { state })
  }
}

impl ReplayDriver for CreationDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    let action = step.action_taken();
    if action == "init" {
      self.creation = Some(Creation::new());
      return Ok(());
    }
    let creation = self.creation.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    let mut walked = self.walked.get();
    let is_made = creation.rig.dispatcher.current_executor().is_some();
    match action {
      | "firstAsks" => creation.ask(FIRST)?,
      | "secondAsks" | "mutantSecondIsRefused" => {
        walked.races += usize::from(!is_made);
        creation.ask(SECOND)?;
      },
      | "factoryCallsBack" | "mutantCallBackIsRefused" => {
        walked.call_backs += usize::from(!is_made);
        creation.call_back()?;
      },
      | "firstReturns" => creation.let_go(FIRST)?,
      | "secondReturns" => creation.let_go(SECOND)?,
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    self.walked.set(walked);
    Ok(())
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for CreationDriver {
  type State = Seen;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the model that take `step`.
fn replay<D>(step: &str, driver: D, mode: ReplayMode) -> MbtResult
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let gen_config = RunConfig {
    spec: SPEC.to_string(),
    main: Some(String::from("dispatcher_creation_sentinel_boundary")),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_string(),
  };
  let config = Config { test_name: format!("dispatcher_creation_sentinel {step}"), gen_config };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  let driver = CreationDriver::default();
  let walked = Rc::clone(&driver.walked);
  let outcome = replay("step", driver, mode);
  assert!(outcome.is_ok(), "the dispatcher leaves the model: {:#}", outcome.unwrap_err());
  let walked = walked.get();
  assert!(walked.races > 0 && walked.call_backs > 0, "both changed answers are walked: {walked:?}");
}

/// In the model `usize::MAX` names the creator, as it did before #2456, and the call is refused.
/// The dispatcher makes another executor at that action.
fn rejects_each_mutant(mode: ReplayMode) {
  let races: fn(&Seen, &Seen) -> bool = |model, system| {
    let made = Observed { second: Call::InFactory, calls: model.state.calls + 1, ..model.state };
    model.state.second == Call::Refused && system.state == made
  };
  let calls_back: fn(&Seen, &Seen) -> bool = |model, system| {
    let made = Observed { call_back: Call::Got, is_live: true, calls: model.state.calls + 1, ..model.state };
    model.state.call_back == Call::Refused && system.state == made
  };
  let mutants = [
    ("mutantSecondIsRefused", "mutantStepSecondIsRefused", races),
    ("mutantCallBackIsRefused", "mutantStepCallBackIsRefused", calls_back),
  ];
  assert_all_rejected(mutants.map(|(mutant, step, differs)| {
    rejected_as_named(mutant, CreationDriver::default(), Some(mutant), differs, |driver| replay(step, driver, mode))
  }));
}

#[test]
fn dispatcher_creation_sentinel_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn dispatcher_creation_sentinel_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dispatcher_creation_sentinel_matches_quint_spec() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dispatcher_creation_sentinel_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
