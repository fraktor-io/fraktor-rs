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

//! Replays `crates/actor/kernel/specs/impl/unstarted_abort_unwind_impl.qnt` on a real
//! [`Executor`] without a failure catcher: the call that throws an actor away before its start
//! tells the watcher of a function reference, and the watcher unwinds out of it (#2828). The
//! queue of the actor may panic before, when the call closes the mailbox.
//!
//! | spec | the call on its own thread |
//! |---|---|
//! | `abortTellsWatcher` | `SharedTables::abort_rejected_router_head` or `SharedTables::abort_unstarted_child`, until its thread waits inside the watcher |
//! | `watcherReturns` | the watcher returns, and the call goes on to its end or passes on the panic of the queue |
//! | `watcherUnwinds` | the watcher panics, and the thread of the call catches what comes out |
//! | `messageComesLate` | `ActorRef::tell` after that |
//!
//! Every compared value is read from the system or from the thread. A walk calls the abort
//! itself: the actor of a [`Way::RefusedHead`] has started, and nobody has refused it before.

use alloc::{
  format,
  rc::Rc,
  string::{String, ToString},
};
use std::cell::Cell;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Receiver, Sender};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::creation_window_test::{collect_dead_letters, Letters};
use super::mailbox_close_unwind_test::DRAIN_FAILURE;
use super::*;
use crate::kernel::tests::{assert_all_rejected, rejected_as_named};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/unstarted_abort_unwind_impl.qnt";
const SEED: &str = "0x2828";
const SAMPLES: usize = 100;
/// A walk is over after three steps.
const STEPS: usize = 4;
const PANIC: &str = "intentional watcher notification unwind";

/// Which call throws the actor away.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Way {
  RefusedHead,
  UnstartedChild,
}

/// What the queue of the actor does when the close drains it.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Queue {
  Drains,
  Panics,
}

/// What the watcher does with the notice.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Watcher {
  Returns,
  Unwinds,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Call {
  Pending,
  InWatcher,
  Returned,
  WatcherUnwound,
  CloseUnwound,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Life {
  Open,
  Closed,
}

/// Where the message is that was sent after the call.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Late {
  NotSent,
  Waiting,
  DeadLetter,
}

/// What the model says of the call, and what the system shows.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  call: Call,
  mailbox: Life,
  is_told: bool,
  late: Late,
}

#[derive(Debug, Deserialize)]
struct Model {
  seen: Seen,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(from = "Vars")]
struct Observed(Seen);

#[derive(Debug, Deserialize)]
struct Vars {
  state: Model,
}

impl From<Vars> for Observed {
  fn from(Vars { state }: Vars) -> Self {
    Self(state.seen)
  }
}

/// The call on its thread, which stops inside the watcher.
struct Abort {
  fixture: WatchedFunctionRef,
  /// The actor that the call throws away.
  target: ActorRef,
  letters: Letters,
  _bus: EventStreamBus,
  way: Way,
  /// The watcher says that it has the notice.
  told: Receiver<()>,
  /// Lets the watcher go on. A walk that ends before lets it return.
  go_on: Option<Sender<()>>,
  thread: Option<thread::JoinHandle<Call>>,
  outcome: Call,
}

impl Abort {
  fn new(way: Way, queue: Queue, watcher: Watcher) -> Self {
    let ((tells, told), (go_on, goes_on)) = (channel(), channel::<()>());
    let goes_on = Mutex::new(goes_on);
    let thrown_away = match queue {
      | Queue::Drains => Props::empty(),
      | Queue::Panics => WatchedFunctionRef::panicking_queue(),
    };
    let (owner, child) = match way {
      | Way::RefusedHead => (thrown_away, None),
      | Way::UnstartedChild => (Props::empty(), Some(thrown_away)),
    };
    let fixture = WatchedFunctionRef::new("UnstartedAbortUnwind", owner, move || {
      let waits = tells.send(()).is_ok() && goes_on.lock().expect("one notice").recv().is_ok();
      assert!(!(waits && watcher == Watcher::Unwinds), "{PANIC}");
    });
    let target = child.map_or_else(|| fixture.owner.clone(), |props| fixture.unstarted_child(props));
    let (bus, letters) = collect_dead_letters(&fixture.executor);
    Self { fixture, target, letters, _bus: bus, way, told, go_on: Some(go_on), thread: None, outcome: Call::Pending }
  }

  /// Starts the call, and waits until it is inside the watcher.
  fn tells_watcher(&mut self) {
    let (system, target, way) = (Arc::clone(&self.fixture.executor), self.target.clone(), self.way);
    self.thread = Some(thread::spawn(move || {
      let outcome = catch_unwind(AssertUnwindSafe(|| match way {
        | Way::RefusedHead => system.abort_rejected_router_head(&target, None, None),
        | Way::UnstartedChild => system.abort_unstarted_child(&target),
      }));
      match outcome {
        | Ok(()) => Call::Returned,
        | Err(payload) => match payload.downcast_ref::<String>().map(String::as_str) {
          | Some(PANIC) => Call::WatcherUnwound,
          | Some(DRAIN_FAILURE) => Call::CloseUnwound,
          | other => panic!("only the watcher and the queue panic: {other:?}"),
        },
      }
    }));
    match self.told.recv_timeout(dilated(Duration::from_secs(10))) {
      | Ok(()) => self.outcome = Call::InWatcher,
      | Err(error) => panic!("the call tells the watcher: {error}"),
    }
  }

  /// Lets the watcher go on, and waits for the end of the call.
  fn watcher_goes_on(&mut self) {
    self.go_on.take().expect("the watcher goes on once").send(()).expect("the watcher waits");
    self.outcome = self.thread.take().expect("the call has begun").join().expect("the thread catches the watcher");
  }

  fn message_comes_late(&self) {
    self.target.tell("late", self.target.no_sender());
  }

  fn seen(&self) -> Seen {
    let mailbox = self.target.mailbox_endpoint().expect("a local actor has its mailbox");
    let is_lost =
      self.letters.lock().unwrap().iter().any(|(to, text)| *to == self.target && text == "a normal message");
    let late = if is_lost {
      Late::DeadLetter
    } else if mailbox.has_messages() {
      Late::Waiting
    } else {
      Late::NotSent
    };
    Seen {
      call: self.outcome,
      mailbox: if mailbox.is_closed() { Life::Closed } else { Life::Open },
      is_told: self.fixture.told.load(Ordering::SeqCst),
      late,
    }
  }
}

impl Drop for Abort {
  fn drop(&mut self) {
    drop(self.go_on.take());
    if let Some(thread) = self.thread.take() {
      let outcome = thread.join();
      assert!(outcome.is_ok() || thread::panicking(), "the call ends when the walk does");
    }
    self.fixture.executor.force_release();
  }
}

#[derive(Default)]
struct AbortDriver {
  abort: Option<Abort>,
  /// How often each way was walked with each queue and each watcher, for the test that owns
  /// the driver.
  walked: Rc<Cell<[[[usize; 2]; 2]; 2]>>,
}

impl State<AbortDriver> for Observed {
  fn from_driver(driver: &AbortDriver) -> MbtResult<Self> {
    let abort = driver.abort.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    Ok(Self(abort.seen()))
  }
}

fn picked<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> MbtResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("`init` picks a {name}")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for AbortDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    let action = step.action_taken();
    if action == "init" {
      let (way, queue, watcher): (Way, Queue, Watcher) =
        (picked(step, "way")?, picked(step, "queue")?, picked(step, "watcher")?);
      let mut walked = self.walked.get();
      walked[way as usize][queue as usize][watcher as usize] += 1;
      self.walked.set(walked);
      self.abort = Some(Abort::new(way, queue, watcher));
      return Ok(());
    }
    let abort = self.abort.as_mut().ok_or_else(|| io::Error::other("the walk begins with `init`"))?;
    match action {
      | "abortTellsWatcher" | "mutantRefusedHeadTellsFirst" | "mutantUnstartedChildTellsFirst" => abort.tells_watcher(),
      | "watcherReturns" | "watcherUnwinds" => abort.watcher_goes_on(),
      // The model skips the watcher here, and the system comes to the same end behind it.
      | "mutantRefusedHeadTellsNobody" | "mutantUnstartedChildTellsNobody" => {
        abort.tells_watcher();
        abort.watcher_goes_on();
      },
      | "messageComesLate" => abort.message_comes_late(),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for AbortDriver {
  type State = Observed;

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
    main: Some(String::from("unstarted_abort_unwind_impl")),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_string(),
  };
  let config = Config { test_name: format!("unstarted_abort_unwind {step}"), gen_config };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  let driver = AbortDriver::default();
  let walked = Rc::clone(&driver.walked);
  let outcome = replay("step", driver, mode);
  assert!(outcome.is_ok(), "the system leaves the model: {:#}", outcome.unwrap_err());
  let walked = walked.get();
  assert!(walked.as_flattened().as_flattened().iter().all(|count| *count > 0), "each way meets each user: {walked:?}");
}

/// The order before #2828 tells the watcher while the mailbox is open. The system has closed
/// it by then, and differs in nothing else. A panic of the queue that skips the references
/// leaves the watcher untold. The system has told it, and differs in nothing else.
fn rejects_each_mutant(mode: ReplayMode) {
  let is_open: fn(&Observed, &Observed) -> bool = |model, system| {
    let told = Seen { call: Call::InWatcher, mailbox: Life::Open, is_told: true, late: Late::NotSent };
    model.0 == told && system.0 == Seen { mailbox: Life::Closed, ..told }
  };
  let is_untold: fn(&Observed, &Observed) -> bool = |model, system| {
    let untold = Seen { call: Call::CloseUnwound, mailbox: Life::Closed, is_told: false, late: Late::NotSent };
    model.0 == untold && system.0 == Seen { is_told: true, ..untold }
  };
  let mutants = [
    ("mutantRefusedHeadTellsFirst", "mutantStepRefusedHeadTellsFirst", is_open),
    ("mutantUnstartedChildTellsFirst", "mutantStepUnstartedChildTellsFirst", is_open),
    ("mutantRefusedHeadTellsNobody", "mutantStepRefusedHeadTellsNobody", is_untold),
    ("mutantUnstartedChildTellsNobody", "mutantStepUnstartedChildTellsNobody", is_untold),
  ];
  assert_all_rejected(mutants.map(|(mutant, step, differs)| {
    rejected_as_named(mutant, AbortDriver::default(), Some(mutant), differs, |driver| replay(step, driver, mode))
  }));
}

#[test]
fn unstarted_abort_unwind_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn unstarted_abort_unwind_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unstarted_abort_unwind_matches_quint_spec() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unstarted_abort_unwind_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
