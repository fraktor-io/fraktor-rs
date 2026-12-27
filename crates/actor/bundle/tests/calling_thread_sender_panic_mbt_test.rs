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

//! Replays `../kernel/specs/interface/calling_thread_sender_panic_contract.qnt` against a
//! real `ActorSystem` that catches no panic (#2658).
//!
//! Every compared value but the sender is read from the system. After each step
//! another thread sends to the actor, and finds its lock free or not.

mod support {
  mod no_catcher_boundary;
  mod replay_trail;
  mod replay_walks;
  pub(super) use no_catcher_boundary::NoCatcherBoundary;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use replay_walks::walks;
}

use std::cell::RefCell;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::FatalErrorSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::run_test;
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, walks, Compared, Differences, Fields, NoCatcherBoundary, Trail};

const MODEL: (&str, &str, &str) =
  ("../kernel/specs/interface/calling_thread_sender_panic_contract.qnt", "calling_thread_sender_panic", "0x2658");
/// The random walks of a replay, and the steps of each.
const WALKS: (usize, usize) = (30, 8);
const CALLING_THREAD: &str = "calling-thread-mbt";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum SentBy {
  Nobody,
  ExternalSender,
  SystemActor,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  system_open: bool,
  lock_held: bool,
  panic_reached_sender: bool,
  handled: usize,
  last_sender: SentBy,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("systemOpen", self.system_open.to_string()),
      ("lockHeld", self.lock_held.to_string()),
      ("panicReachedSender", self.panic_reached_sender.to_string()),
      ("handled", self.handled.to_string()),
      ("lastSender", format!("{:?}", self.last_sender)),
    ]
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Order {
  Panic,
  Handle,
  Probe,
}

struct Target(Arc<AtomicUsize>);

impl Actor for Target {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<Order>() {
      | Some(Order::Panic) => panic!("the actor panics on purpose"),
      | Some(Order::Handle) => {
        self.0.fetch_add(1, Ordering::SeqCst);
      },
      | _ => {},
    }
    Ok(())
  }
}

struct Forwarder(ActorRef);

impl Actor for Forwarder {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.tell(message, self.0.no_sender());
    Ok(())
  }
}

struct Bench {
  system: ActorSystem,
  target: ActorRef,
  forwarder: ActorRef,
  handled: Arc<AtomicUsize>,
  panic_reached_sender: bool,
  last_sender: SentBy,
}

impl Bench {
  fn new() -> Self {
    let calling_thread = DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread };
    let setup = ActorSystemSetup::empty()
      .with_setup(FatalErrorSettings::new(false))
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(Dispatchers::new(vec![calling_thread]));
    let boundary = Arc::new(NoCatcherBoundary::new());
    let mut system = ActorSystem::with_setup("CallingThreadPanicMbt", boundary, setup);
    let handled = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&handled);
    let target = system.actor_of(Props::new(move || Target(Arc::clone(&count))).with_dispatcher(CALLING_THREAD));
    let receiver = target.clone();
    let forwarder = system.actor_of(Props::new(move || Forwarder(receiver.clone())));
    system.run_until_idle();
    Self { system, target, forwarder, handled, panic_reached_sender: false, last_sender: SentBy::Nobody }
  }

  /// Returns whether a send from another thread does not come back.
  fn is_lock_held(&self) -> bool {
    let (target, (done, is_done)) = (self.target.clone(), mpsc::channel());
    thread::spawn(move || {
      target.tell(Order::Probe, target.no_sender());
      let _ = done.send(());
    });
    is_done.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).is_err()
  }

  fn observe(&self) -> Observed {
    Observed {
      system_open: !self.system.when_terminated().is_completed(),
      lock_held: self.is_lock_held(),
      panic_reached_sender: self.panic_reached_sender,
      handled: self.handled.load(Ordering::SeqCst),
      last_sender: self.last_sender,
    }
  }
}

struct SenderPanicDriver {
  trail: Rc<RefCell<Trail>>,
  bench: Option<Bench>,
}

impl SenderPanicDriver {
  fn new(trail: Rc<RefCell<Trail>>) -> Self {
    Self { trail, bench: None }
  }
}

impl State<SenderPanicDriver> for Compared<Observed> {
  fn from_driver(driver: &SenderPanicDriver) -> QuintResult<Self> {
    let bench = driver.bench.as_ref().ok_or_else(|| io::Error::other("the trace starts with `init`"))?;
    Ok(Self::observed(bench.observe(), &driver.trail))
  }
}

impl ReplayDriver for SenderPanicDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if !self.trail.borrow_mut().begin(step.action_taken()) {
      return Ok(());
    }
    if step.action_taken() == "init" {
      self.bench = Some(Bench::new());
      return Ok(());
    }
    let bench = self.bench.as_mut().ok_or_else(|| io::Error::other("the trace starts with `init`"))?;
    match step.action_taken() {
      | "panicFromExternalSender" | "mutantExternalPanicClosesSystem" | "mutantPanicKeepsLock" => {
        let target = &bench.target;
        let sent = panic::catch_unwind(AssertUnwindSafe(|| target.tell(Order::Panic, target.no_sender())));
        bench.panic_reached_sender = sent.is_err();
        bench.last_sender = SentBy::ExternalSender;
      },
      | "panicFromSystemActor" | "mutantSystemRunPanicLeavesSystemOpen" => {
        bench.forwarder.tell(Order::Panic, bench.forwarder.no_sender());
        let driven = panic::catch_unwind(AssertUnwindSafe(|| bench.system.run_until_idle()));
        // The panic ends the run, and the guardians still have the end of the system to do.
        bench.system.run_until_idle();
        bench.panic_reached_sender = driven.is_err();
        bench.last_sender = SentBy::SystemActor;
      },
      | "sendAfterRecovery" => {
        let target = bench.target.clone();
        let sent = thread::spawn(move || target.tell(Order::Handle, target.no_sender())).join();
        bench.panic_reached_sender = sent.is_err();
        bench.last_sender = SentBy::Nobody;
      },
      | "stayClosed" => {},
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SenderPanicDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays walks that take the steps of the action `step`.
fn replay(step: &str) -> (usize, Differences) {
  let trail = Rc::default();
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(
        env!("CARGO_MANIFEST_DIR"),
        &(walks(MODEL, step, WALKS)),
        SenderPanicDriver::new(Rc::clone(&trail)),
      )
    } else {
      run_test(SenderPanicDriver::new(Rc::clone(&trail)), walks(MODEL, step, WALKS))
    }
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_sender_panic_matches_quint_spec() {
  let (steps, differences) = replay("step");
  assert!(steps > WALKS.0, "the walks take steps");
  assert_eq!(differences, Differences::new(), "the system follows the model");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_sender_panic_rejects_system_closing_mutant() {
  let mutants = [
    ("stepMutantExternalPanicClosesSystem", "mutantExternalPanicClosesSystem", &[("systemOpen", "false", "true")][..]),
    ("stepMutantPanicKeepsLock", "mutantPanicKeepsLock", &[("lockHeld", "true", "false")][..]),
    (
      "stepMutantSystemRunPanicLeavesSystemOpen",
      "mutantSystemRunPanicLeavesSystemOpen",
      &[("systemOpen", "true", "false")][..],
    ),
  ];
  for (step, action, found) in mutants {
    let (_, differences) = replay(step);
    assert_eq!(differences, differences_after(action, found), "{step} differs after `{action}`");
  }
}
