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

use std::{
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behaviors, Signal, SupervisorStrategy},
};
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use fraktor_testkit_typed::ManualTime;
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  effector::{persistence_setup, run_until_idle, test_kit_with_setup, Answer, HeldJournal, TestKit},
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant, ReplayDriver},
};

const SPEC: &str = "specs/interface/event_sourced_behavior_journal_failure_contract.qnt";
const RUNS: [(&str, usize); 5] = [
  ("defaultRecoveryTest", 2),
  ("rejectionTest", 4),
  ("defaultWriteTest", 10),
  ("backoffRecoveryTest", 2),
  ("backoffTest", 8),
];
/// Virtual time.
const BACKOFF: Duration = Duration::from_secs(1);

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

/// The signals that the actor has handled.
#[derive(Default)]
struct Signals {
  recovered: AtomicU64,
  restarted: AtomicU64,
  stopped: AtomicU64,
  /// Whether the last signal said that this incarnation has recovered.
  is_running: AtomicBool,
}

/// One actor under a supervisor that restarts it after every failure. The first step of a trace starts it.
struct Supervised {
  kit: TestKit,
  journal: HeldJournal,
  signals: Arc<Signals>,
  actor: Option<ActorRef<()>>,
}

impl Supervised {
  fn new() -> Self {
    let journal = HeldJournal::default();
    let kit = test_kit_with_setup("JournalFailure", ManualTime::config().with_setup(persistence_setup(&journal)));
    Self { kit, journal, signals: Arc::default(), actor: None }
  }

  fn start(&mut self, backoff: bool) {
    let signals = Arc::clone(&self.signals);
    let behavior = EventSourcedBehavior::new(
      "journal-failure",
      0,
      |_: &u64, (): &()| Effect::persist("1".to_owned()),
      |state, _: &String| state + 1,
    )
    .receive_signal(move |_, signal, _| {
      let count = match signal {
        | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => &signals.recovered,
        | EffectorSignal::Actor(Signal::PreRestart) => &signals.restarted,
        | EffectorSignal::Actor(Signal::PostStop) => &signals.stopped,
        | _ => return Ok(false),
      };
      count.fetch_add(1, Ordering::Relaxed);
      let recovered = matches!(signal, EffectorSignal::Persistence(_));
      signals.is_running.store(recovered, Ordering::Relaxed);
      Ok(true)
    });
    let behavior = if backoff {
      behavior.on_persist_failure(SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0))
    } else {
      behavior
    };
    let supervised = Behaviors::supervise(behavior.into_behavior()).on_failure_any(SupervisorStrategy::restart());
    self.actor = Some(self.kit.spawn(supervised));
  }

  fn actor(&self) -> &ActorRef<()> {
    self.actor.as_ref().expect("a trace starts the actor first")
  }

  /// Answers the journal call, and lets the backoff of a restart pass.
  fn answer(&self, answer: Answer) {
    self.journal.answer(answer);
    run_until_idle(&self.kit);
    ManualTime::from_system(self.kit.system()).time_passes(BACKOFF * 2);
  }
}

impl ItfReplayDriver for Supervised {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "StartDefault" => self.start(false),
      | "StartBackoff" => self.start(true),
      | "Recover" | "Confirm" => self.answer(Answer::Accept),
      | "FailRecovery" | "FailWrite" => self.answer(Answer::Fail),
      | "RejectWrite" => self.answer(Answer::Reject),
      | "Write" => self.actor().tell(()),
      | "Rest" => {},
      | action => panic!("unknown action {action}"),
    }
    run_until_idle(&self.kit);
    Ok(())
  }

  fn observe_state(&self) -> Result<Seen> {
    let count = |signal: &AtomicU64| signal.load(Ordering::Relaxed);
    let classic = self.actor().to_classic().expect("a classic reference");
    let phase = if self.kit.system().classic().is_actor_terminated(&classic) {
      Phase::Stopped
    } else if !self.journal.is_waiting() {
      Phase::Running
    } else if self.signals.is_running.load(Ordering::Relaxed) {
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

impl Driver for Supervised {
  type State = Seen;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for Supervised {}

impl State<Supervised> for Seen {
  fn from_driver(driver: &Supervised) -> Result<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn a_journal_failure_follows_the_contract() {
  replay_mbt(SPEC, &RUNS, Supervised::new);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_behavior_rejects_other_supervisors() {
  let mutants = [
    Mutant {
      name: "BugOuterRestartsRecovery",
      run: "defaultRecoveryTest",
      edits: &[(
        "| StopByDefault => { ...s, phase: Stopped, stopped: s.stopped + 1 }",
        "| StopByDefault => restart(s)",
      )],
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
  assert_rejects_mutants(SPEC, &mutants, Supervised::new);
}
