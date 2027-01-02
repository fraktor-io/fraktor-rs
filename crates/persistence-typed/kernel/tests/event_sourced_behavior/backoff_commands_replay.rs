// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The commands that come before and during the backoff of `on_persist_failure`.
//!
//! Each trace of `event_sourced_behavior_backoff_commands_contract.qnt` runs on a real event sourced
//! behavior with the supervisor of `on_persist_failure`, over a held journal and virtual time. The
//! replay sees neither stash, so it compares what the command handler and the journal got.

use std::{
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Signal, SupervisorStrategy},
};
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  effector::{persistence_setup, Answer, HeldJournal, Host},
  mbt_support_test::{assert_rejects_mutants, replay_cached, replay_mbt, Mutant, ReplayDriver},
};

const SPEC: &str = "specs/interface/event_sourced_behavior_backoff_commands_contract.qnt";
const RUNS: [(&str, usize); 6] = [
  ("failedRecoveryTest", 10),
  ("failedWriteTest", 12),
  ("secondBackoffTest", 14),
  ("backoffHandlesNothingTest", 4),
  ("onlyDuringTheBackoffTest", 5),
  ("onlyBeforeTheBackoffTest", 7),
];
const BACKOFF: Duration = Duration::from_secs(1);

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  Recovering,
  Running,
  Writing,
  BackingOff,
}

/// What a test can see of the state of the contract.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  phase: Phase,
  handled: Vec<u64>,
  stored: Vec<u64>,
  sent: u64,
  restarted: u64,
}

/// What the behavior has done.
#[derive(Default)]
struct Notes {
  handled: Mutex<Vec<u64>>,
  restarted: AtomicU64,
  /// Whether the last signal said that this incarnation has recovered.
  is_running: AtomicBool,
}

/// One actor whose journal calls wait for the trace.
struct BackingOff {
  host: Host,
  journal: HeldJournal,
  notes: Arc<Notes>,
  actor: ActorRef<u64>,
  sent: u64,
}

impl BackingOff {
  fn new() -> Self {
    let journal = HeldJournal::default();
    let host = Host::driven(persistence_setup(&journal));
    let notes = Arc::new(Notes::default());
    let (handler, signals) = (Arc::clone(&notes), Arc::clone(&notes));
    let behavior = EventSourcedBehavior::new(
      "backoff-commands",
      0,
      move |_: &u64, command: &u64| {
        handler.handled.lock().expect("handled").push(*command);
        Effect::persist(command.to_string())
      },
      |events, _: &String| events + 1,
    )
    .receive_signal(move |_, signal, _| {
      match signal {
        | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => {
          signals.is_running.store(true, Ordering::Release);
        },
        | EffectorSignal::Actor(Signal::PreRestart) => {
          signals.is_running.store(false, Ordering::Release);
          signals.restarted.fetch_add(1, Ordering::Release);
        },
        | _ => return Ok(false),
      }
      Ok(true)
    })
    .on_persist_failure(SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0));
    let actor = host.spawn(behavior.into_behavior(), "backoff-commands");
    host.settle();
    Self { host, journal, notes, actor, sent: 0 }
  }

  fn answer(&self, answer: Answer) {
    self.journal.answer(answer);
    self.host.settle();
  }
}

impl ItfReplayDriver for BackingOff {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => *self = Self::new(),
      | "Send" => {
        self.sent += 1;
        self.actor.tell(self.sent);
        self.host.settle();
      },
      | "Recover" | "Confirm" => self.answer(Answer::Accept),
      | "FailRecovery" | "FailWrite" => self.answer(Answer::Fail),
      | "Elapse" => self.host.time_passes(BACKOFF * 2),
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Seen> {
    assert!(!self.host.is_terminated(&self.actor), "the actor never stops in this contract");
    let phase = match (self.notes.is_running.load(Ordering::Acquire), self.journal.is_waiting()) {
      | (false, true) => Phase::Recovering,
      | (false, false) => Phase::BackingOff,
      | (true, true) => Phase::Writing,
      | (true, false) => Phase::Running,
    };
    Ok(Seen {
      phase,
      handled: self.notes.handled.lock().expect("handled").clone(),
      stored: self.journal.stored_ids(),
      sent: self.sent,
      restarted: self.notes.restarted.load(Ordering::Acquire),
    })
  }
}

impl Driver for BackingOff {
  type State = Seen;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for BackingOff {}

impl State<BackingOff> for Seen {
  fn from_driver(driver: &BackingOff) -> Result<Self> {
    driver.observe_state()
  }
}

const MUTANTS: [Mutant<'static>; 4] = [
  Mutant {
    name: "BugBackoffDropsCommands",
    run: "onlyDuringTheBackoffTest",
    edits: &[("| BackingOff => { ...s, deferred: s.deferred.append(command) }", "| BackingOff => s")],
    violates: ("nothingIsLost", "send"),
    diverges: "onlyDuringTheBackoffTest step 4 Recover.handled: expected [], got [1]",
  },
  Mutant {
    name: "BugBackoffOvertakes",
    run: "failedWriteTest",
    edits: &[("s.waiting.concat(s.deferred)", "s.deferred.concat(s.waiting)")],
    violates: ("handledInOrder", "recover"),
    diverges: "failedWriteTest step 8 Recover.handled: expected [1,3], got [1,2]",
  },
  Mutant {
    name: "BugFailedRecoverySkipsBackoff",
    run: "backoffHandlesNothingTest",
    edits: &[(
      "take(FailRecovery, backedOff(state))",
      "take(FailRecovery, { ...backedOff(state), phase: Recovering })",
    )],
    violates: ("failureBacksOff", "failRecovery"),
    diverges: r#"backoffHandlesNothingTest step 2 FailRecovery.phase: expected {"tag":"Recovering"}, got {"tag":"BackingOff"}"#,
  },
  Mutant {
    name: "BugFailedWriteClearsStash",
    run: "onlyBeforeTheBackoffTest",
    edits: &[("take(FailWrite, backedOff(state))", "take(FailWrite, { ...backedOff(state), waiting: [] })")],
    violates: ("nothingIsLost", "failWrite"),
    diverges: "onlyBeforeTheBackoffTest step 6 Recover.handled: expected [1], got [1,2]",
  },
];

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn commands_around_a_backoff_follow_the_contract() {
  replay_mbt(SPEC, &RUNS, BackingOff::new);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_behavior_rejects_other_orders_of_the_commands() {
  assert_rejects_mutants(SPEC, &MUTANTS, BackingOff::new);
}

/// Replays the registered traces, which need no Quint.
#[test]
fn commands_around_a_backoff_follow_the_cached_walks() {
  for (run, states) in RUNS {
    assert_eq!(replay_cached(SPEC, run, BackingOff::new()), Ok(states), "{run}");
  }
}

#[test]
fn the_behavior_rejects_the_cached_broken_walks() {
  for Mutant { name, run, diverges, .. } in &MUTANTS {
    let divergence = diverges.strip_prefix(run).expect("the divergence starts with the run");
    let rejected = replay_cached(SPEC, &format!("mutant/{name}"), BackingOff::new());
    assert_eq!(rejected, Err(format!("mutant/{name}{divergence}")), "{name}");
  }
}
