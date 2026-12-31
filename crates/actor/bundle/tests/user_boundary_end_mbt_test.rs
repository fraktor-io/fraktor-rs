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

//! Replays `../kernel/specs/interface/user_boundary_end_contract.qnt` against a real
//! `ActorSystem` that its caller drives (#2611).
//!
//! A step of the model runs one piece of work after another until the system
//! shows something new, so the replay sees the order of what the end does. The
//! fields but `subscriberOpen` are read from the system. A closed subscriber shows
//! as a dead letter that does not arrive.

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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::FatalErrorSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, GuardianSupervisorStrategy, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::run_test;
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, walks, Compared, Differences, Fields, NoCatcherBoundary, Trail};

const MODEL: (&str, &str, &str) =
  ("../kernel/specs/interface/user_boundary_end_contract.qnt", "user_boundary_end", "0x2611");
/// The random walks of a replay, and the steps of each.
const WALKS: (usize, usize) = (60, 12);
const CALLING_THREAD: &str = "calling-thread-mbt";
/// More pieces of work than any step of the model needs.
const WORK: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  delivered: usize,
  failure_decided: bool,
  system_closed: bool,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("delivered", self.delivered.to_string()),
      ("failureDecided", self.failure_decided.to_string()),
      ("systemClosed", self.system_closed.to_string()),
    ]
  }
}

/// Counts the dead letters below `/system`. It runs on the thread that publishes
/// them, so a dead letter counts as soon as it is published while the actor is
/// open. The contract does not say how long one may wait in a mailbox.
struct Subscriber(Arc<AtomicUsize>);

impl Actor for Subscriber {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<DeadLetter>().is_some() {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
  }
}

struct FailingChild;

impl Actor for FailingChild {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Err(ActorError::message("boom"))
  }
}

struct FatalChild;

impl Actor for FatalChild {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    panic!("a fatal error on purpose");
  }
}

struct Bench {
  system: ActorSystem,
  child: ActorRef,
  fatal_child: ActorRef,
  delivered: Arc<AtomicUsize>,
  /// The dead letters that the walk has not taken one by one yet. `/user` sends all that
  /// waits for it in one run (`Mailbox.scala:354-368`).
  untaken: usize,
  decided: Arc<AtomicBool>,
}

impl Bench {
  fn new() -> Self {
    let calling_thread = DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread };
    let decided = Arc::new(AtomicBool::new(false));
    let note = Arc::clone(&decided);
    let strategy = move || {
      let note = Arc::clone(&note);
      SupervisorStrategy::default_strategy().with_decider(move |_, _| {
        note.store(true, Ordering::SeqCst);
        Directive::Restart
      })
    };
    let setup = ActorSystemSetup::empty()
      .with_setup(FatalErrorSettings::new(false))
      .with_setup(GuardianSupervisorStrategy::new(strategy))
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(Dispatchers::new(vec![calling_thread]));
    let mut system = ActorSystem::with_setup("UserBoundaryEndMbt", Arc::new(NoCatcherBoundary::new()), setup);
    let delivered = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&delivered);
    let subscriber = Props::new(move || Subscriber(Arc::clone(&count))).with_dispatcher(CALLING_THREAD);
    let subscriber = system.system_actor_of(subscriber, "dead-letters").expect("the name is free");
    system.event_stream().subscribe(Some(subscriber), EventClass::of::<DeadLetter>());
    let child = system.actor_of(Props::new(|| FailingChild));
    let fatal_child = system.actor_of(Props::new(|| FatalChild));
    system.run_until_idle();
    Self { system, child, fatal_child, delivered, untaken: 0, decided }
  }

  fn observe(&self) -> Observed {
    Observed {
      delivered: self.delivered.load(Ordering::SeqCst) - self.untaken,
      failure_decided: self.decided.load(Ordering::SeqCst),
      system_closed: self.system.when_terminated().is_completed(),
    }
  }

  /// Runs the system until it shows something new.
  fn run_to_the_next_change(&mut self) {
    let before = self.observe();
    for _ in 0..WORK {
      self.system.run_one();
      if self.observe() != before {
        return;
      }
    }
  }

  /// Takes one dead letter. What came with it is left for the next steps, and shows as
  /// soon as the walk does anything else.
  fn take_dead_letter(&mut self) {
    if self.untaken == 0 {
      let before = self.observe().delivered;
      self.run_to_the_next_change();
      self.untaken = self.observe().delivered - before;
    }
    self.untaken = self.untaken.saturating_sub(1);
  }

  fn run_to_the_end(&mut self) {
    let limit = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    while !self.observe().system_closed && Instant::now() < limit {
      self.system.run_until_idle();
      thread::yield_now();
    }
  }
}

struct UserEndDriver {
  trail: Rc<RefCell<Trail>>,
  bench: Option<Bench>,
}

impl UserEndDriver {
  fn new(trail: Rc<RefCell<Trail>>) -> Self {
    Self { trail, bench: None }
  }
}

impl State<UserEndDriver> for Compared<Observed> {
  fn from_driver(driver: &UserEndDriver) -> QuintResult<Self> {
    let bench = driver.bench.as_ref().ok_or_else(|| io::Error::other("the trace starts with `init`"))?;
    Ok(Self::observed(bench.observe(), &driver.trail))
  }
}

impl ReplayDriver for UserEndDriver {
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
    if step.action_taken() != "deliverDeadLetter" {
      bench.untaken = 0;
    }
    match step.action_taken() {
      | "sendToUser" => {
        let user = bench.system.guardian();
        user.tell("waiting", user.no_sender());
      },
      | "failChild" => {
        bench.child.tell("fail", bench.child.no_sender());
        assert!(bench.system.run_one(), "the child handles its message");
      },
      | "requestEnd" => drop(bench.system.terminate()),
      | "decideFailure" => bench.run_to_the_next_change(),
      | "deliverDeadLetter" => bench.take_dead_letter(),
      | "endSystem" | "mutantEndLosesWaiting" | "mutantEndSkipsFailure" => bench.run_to_the_end(),
      | "fatalErrorEndsSystem" | "mutantFatalErrorSkipsFailure" => {
        for actor in [&bench.child, &bench.fatal_child] {
          actor.tell("fail", actor.no_sender());
        }
        assert!(bench.system.run_one(), "the child handles its message");
        assert!(!bench.observe().failure_decided, "the failure waits while the other child runs");
        let run = panic::catch_unwind(AssertUnwindSafe(|| bench.system.run_one()));
        assert!(run.is_err(), "the caller of the run gets the fatal error");
        bench.run_to_the_end();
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

impl Driver for UserEndDriver {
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
        UserEndDriver::new(Rc::clone(&trail)),
      )
    } else {
      run_test(UserEndDriver::new(Rc::clone(&trail)), walks(MODEL, step, WALKS))
    }
  }
  .unwrap_or_else(|error| panic!("{error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn user_boundary_end_matches_quint_spec() {
  let (steps, differences) = replay("step");
  assert!(steps > WALKS.0, "the walks take steps");
  assert_eq!(differences, Differences::new(), "the system follows the model");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn user_boundary_end_rejects_missed_dead_letter_mutant() {
  // The end loses one, two or three of the at most three envelopes.
  let lost = [("0", "1"), ("0", "2"), ("0", "3"), ("1", "2"), ("1", "3"), ("2", "3")];
  let lost = lost.map(|(model, system)| ("delivered", model, system));
  let undecided = [("failureDecided", "false", "true")];
  let mutants = [
    ("stepMutantFatalErrorSkipsFailure", "mutantFatalErrorSkipsFailure", &undecided[..]),
    ("stepMutantEndLosesWaiting", "mutantEndLosesWaiting", &lost[..]),
    ("stepMutantEndSkipsFailure", "mutantEndSkipsFailure", &undecided[..]),
  ];
  for (step, action, found) in mutants {
    let (_, differences) = replay(step);
    let expected: Differences = found.iter().flat_map(|found| differences_after(action, &[*found])).collect();
    assert_eq!(differences, expected, "{step} differs after `{action}`");
  }
}
