// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Who handles a failure of the journal: the behavior itself, or a supervisor around it.
//!
//! Each trace runs twice: on a system that the test drives, with virtual time, and on one whose threads
//! run the actors in real time.

use std::{
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behaviors, Signal, SupervisorStrategy},
};
use fraktor_persistence_testkit::dilated;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  effector::{persistence_setup, Answer, HeldJournal, Host, PATIENCE},
  mbt_support_test::{assert_rejects_mutants, replay_cached, replay_mbt, Mutant, ReplayDriver},
};

const SPEC: &str = "specs/interface/event_sourced_behavior_journal_failure_contract.qnt";
const RUNS: [(&str, usize); 5] = [
  ("defaultRecoveryTest", 2),
  ("rejectionTest", 4),
  ("defaultWriteTest", 10),
  ("backoffRecoveryTest", 2),
  ("backoffTest", 8),
];

fn backoff_delay() -> Duration {
  dilated(Duration::from_millis(50))
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  Recovering,
  Running,
  Writing,
  Stopped,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  phase: Phase,
  recovered: u64,
  restarted: u64,
  stopped: u64,
}

/// What the actor has handled.
#[derive(Default)]
struct Signals {
  recovered: AtomicU64,
  restarted: AtomicU64,
  stopped: AtomicU64,
  /// The writes whose side effect has run. The contract does not count them.
  written: AtomicU64,
  /// Whether the last signal said that this incarnation has recovered.
  is_running: AtomicBool,
}

/// One actor under a supervisor that restarts it after every failure. The first step of a trace starts it.
struct Supervised<const THREADS: bool> {
  host: Host,
  journal: HeldJournal,
  signals: Arc<Signals>,
  actor: Option<ActorRef<()>>,
}

/// The test runs every message and moves the clock.
type Driven = Supervised<false>;
/// Threads run the messages and the clock is real. The test only sends, and waits for what it sees.
type Threaded = Supervised<true>;

impl<const THREADS: bool> Supervised<THREADS> {
  fn new() -> Self {
    let journal = HeldJournal::default();
    let persistence = persistence_setup(&journal);
    let host = if THREADS { Host::threads(persistence) } else { Host::driven(persistence) };
    Self { host, journal, signals: Arc::default(), actor: None }
  }

  fn start(&mut self, backoff: bool) {
    let signals = Arc::clone(&self.signals);
    let writer = Arc::clone(&self.signals);
    let behavior = EventSourcedBehavior::new(
      "journal-failure",
      0,
      move |_: &u64, (): &()| {
        let signals = Arc::clone(&writer);
        Effect::persist("1".to_owned()).then_run(move |_| {
          signals.written.fetch_add(1, Ordering::Release);
        })
      },
      |state, _: &String| state + 1,
    )
    .receive_signal(move |_, signal, _| {
      let (count, recovered) = match signal {
        | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => (&signals.recovered, true),
        | EffectorSignal::Actor(Signal::PreRestart) => (&signals.restarted, false),
        | EffectorSignal::Actor(Signal::PostStop) => (&signals.stopped, false),
        | _ => return Ok(false),
      };
      signals.is_running.store(recovered, Ordering::Release);
      count.fetch_add(1, Ordering::Release);
      Ok(true)
    });
    let behavior = if backoff {
      let strategy = SupervisorStrategy::restart_with_backoff(backoff_delay(), backoff_delay(), 0.0);
      behavior.on_persist_failure(strategy)
    } else {
      behavior
    };
    let supervised = Behaviors::supervise(behavior.into_behavior()).on_failure_any(SupervisorStrategy::restart());
    self.actor = Some(self.host.spawn(supervised, "journal-failure"));
    self.wait(|| self.journal.is_waiting());
  }

  fn actor(&self) -> &ActorRef<()> {
    self.actor.as_ref().expect("a trace starts the actor first")
  }

  fn is_stopped(&self) -> bool {
    self.host.is_terminated(self.actor())
  }

  /// Waits until the actor has come to rest, which `ready` tells by what the actor did and never by what
  /// the trace expects.
  fn wait(&self, ready: impl Fn() -> bool) {
    self.host.settle();
    let deadline = Instant::now() + dilated(PATIENCE);
    while !ready() {
      assert!(THREADS && Instant::now() < deadline, "the actor did not come to rest");
      thread::yield_now();
    }
  }

  /// Accepts the journal call, and waits until the actor has counted its success in `count`.
  fn accept(&self, count: &AtomicU64) {
    let before = count.load(Ordering::Acquire);
    self.journal.answer(Answer::Accept);
    self.wait(|| count.load(Ordering::Acquire) > before);
  }

  /// Refuses the journal call, and waits until the actor has stopped or its next incarnation recovers,
  /// after the backoff if there is one.
  fn refuse(&self, answer: Answer) {
    self.journal.answer(answer);
    self.host.settle();
    self.host.time_passes(backoff_delay() * 2);
    self.wait(|| self.journal.is_waiting() || self.is_stopped());
  }
}

impl<const THREADS: bool> Drop for Supervised<THREADS> {
  /// Answers the journal call that waits at the end of some traces. With such a call left open, the actor
  /// stopped only 10 seconds after `terminate`, when its recovery failed with a circuit breaker timeout.
  fn drop(&mut self) {
    if THREADS && self.journal.is_waiting() {
      self.journal.answer(Answer::Accept);
    }
  }
}

impl<const THREADS: bool> ItfReplayDriver for Supervised<THREADS> {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "StartDefault" => self.start(false),
      | "StartBackoff" => self.start(true),
      | "Recover" => self.accept(&self.signals.recovered),
      | "Confirm" => self.accept(&self.signals.written),
      | "FailRecovery" | "FailWrite" => self.refuse(Answer::Fail),
      | "RejectWrite" => self.refuse(Answer::Reject),
      | "Write" => {
        self.actor().tell(());
        self.wait(|| self.journal.is_waiting());
      },
      | "Rest" => self.host.settle(),
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Seen> {
    let count = |signal: &AtomicU64| signal.load(Ordering::Acquire);
    let phase = if self.is_stopped() {
      Phase::Stopped
    } else if !self.journal.is_waiting() {
      Phase::Running
    } else if self.signals.is_running.load(Ordering::Acquire) {
      Phase::Writing
    } else {
      Phase::Recovering
    };
    Ok(Seen {
      phase,
      recovered: count(&self.signals.recovered),
      restarted: count(&self.signals.restarted),
      stopped: count(&self.signals.stopped),
    })
  }
}

impl<const THREADS: bool> Driver for Supervised<THREADS> {
  type State = Seen;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ItfReplayDriver::step(self, step)
  }
}

impl<const THREADS: bool> ReplayDriver for Supervised<THREADS> {}

impl<const THREADS: bool> State<Supervised<THREADS>> for Seen {
  fn from_driver(driver: &Supervised<THREADS>) -> Result<Self> {
    driver.observe_state()
  }
}

const MUTANTS: [Mutant<'static>; 3] = [
  Mutant {
    name: "BugOuterRestartsRecovery",
    run: "defaultRecoveryTest",
    edits: &[("| StopByDefault => { ...s, phase: Stopped, stopped: s.stopped + 1 }", "| StopByDefault => restart(s)")],
    violates: ("defaultStops", "failRecovery"),
    diverges: r#"defaultRecoveryTest step 1 FailRecovery.phase: expected {"tag":"Recovering"}, got {"tag":"Stopped"}"#,
  },
  Mutant {
    name: "BugStopsAfterBackoff",
    run: "backoffRecoveryTest",
    edits: &[("| RestartWithBackoff => restart(s)", "| RestartWithBackoff => { ...s, phase: Stopped, stopped: 1 }")],
    violates: ("backoffNeverStops", "failRecovery"),
    diverges: r#"backoffRecoveryTest step 1 FailRecovery.phase: expected {"tag":"Stopped"}, got {"tag":"Recovering"}"#,
  },
  Mutant {
    name: "BugRejectionStops",
    run: "rejectionTest",
    edits: &[("take(RejectWrite, restart(state))", "take(RejectWrite, afterJournalFailure(state))")],
    violates: ("rejectionRestarts", "rejectWrite"),
    diverges: r#"rejectionTest step 3 RejectWrite.phase: expected {"tag":"Stopped"}, got {"tag":"Recovering"}"#,
  },
];

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn a_journal_failure_follows_the_contract() {
  replay_mbt(SPEC, &RUNS, Driven::new);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_behavior_rejects_other_supervisors() {
  assert_rejects_mutants(SPEC, &MUTANTS, Driven::new);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn a_journal_failure_on_threads_follows_the_contract() {
  replay_mbt(SPEC, &RUNS, Threaded::new);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_behavior_on_threads_rejects_other_supervisors() {
  assert_rejects_mutants(SPEC, &MUTANTS, Threaded::new);
}

/// Replays the registered traces, which need no Quint.
fn follow_cached_walks<const THREADS: bool>() {
  for (run, states) in RUNS {
    assert_eq!(replay_cached(SPEC, run, Supervised::<THREADS>::new()), Ok(states), "{run}");
  }
}

fn reject_cached_broken_walks<const THREADS: bool>() {
  for Mutant { name, run, diverges, .. } in &MUTANTS {
    let divergence = diverges.strip_prefix(run).expect("the divergence starts with the run");
    let rejected = replay_cached(SPEC, &format!("mutant/{name}"), Supervised::<THREADS>::new());
    assert_eq!(rejected, Err(format!("mutant/{name}{divergence}")), "{name}");
  }
}

#[test]
fn a_journal_failure_follows_the_cached_walks() {
  follow_cached_walks::<false>();
}

#[test]
fn the_behavior_rejects_the_cached_broken_walks() {
  reject_cached_broken_walks::<false>();
}

#[test]
fn a_journal_failure_on_threads_follows_the_cached_walks() {
  follow_cached_walks::<true>();
}

#[test]
fn the_behavior_on_threads_rejects_the_cached_broken_walks() {
  reject_cached_broken_walks::<true>();
}
