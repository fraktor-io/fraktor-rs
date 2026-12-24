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

//! Replays `persistence_operation_timeouts_contract.qnt` over the Tokio supervisor and an actor behind it, on
//! Tokio's paused clock.

use std::{collections::BTreeMap, time::Duration};

use fraktor_persistence::TokioPersistenceBundle;
use fraktor_persistence_adaptor_tokio::{
  driver::TokioDriverError, supervisor::TokioTaskSupervisor, TokioPluginRegistry,
};
use fraktor_persistence_domain::effector::EffectorPhase;
use fraktor_persistence_kernel::{OperationTimeout, OperationTimeouts};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};
use tokio::{
  runtime::{Builder, Runtime},
  select,
  task::yield_now,
  time::{advance, Instant},
};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  silent_store::{Call, SilentStore},
  tokio_limits_test::{registry, request, run_actor},
};

const SPEC: &str = "specs/interface/persistence_operation_timeouts_contract.qnt";
const TICK: Duration = Duration::from_secs(5);
/// Polls that let every task reach its next wait. The clock moves only in `advance`.
const SETTLE_POLLS: usize = 50;

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  now: u64,
  phases: BTreeMap<String, String>,
  actor: String,
}

struct SupervisedCall {
  kind: String,
  request_id: u64,
  outcome: Option<&'static str>,
}

/// Both runtimes have a paused clock, and only the steps of the replay run them.
struct Limits {
  runtime: Runtime,
  /// Runs the calls to the journal. While it stands still, the journal is like one whose thread is blocked.
  journal: Runtime,
  journal_blocked: bool,
  started: Instant,
  store: SilentStore,
  supervisor: TokioTaskSupervisor<TokioPluginRegistry>,
  calls: BTreeMap<String, SupervisedCall>,
  actor: &'static str,
}

fn call(kind: &str) -> Call {
  match kind {
    | "loadSnapshot" => Call::LoadSnapshot,
    | "saveSnapshot" => Call::SaveSnapshot,
    | "readHighest" => Call::ReadHighest,
    | "replay" => Call::Replay,
    | "write" => Call::Write,
    | "getState" => Call::GetState,
    | "upsertState" => Call::UpsertState,
    | other => panic!("unknown kind {other}"),
  }
}

impl Limits {
  fn new(timeouts: OperationTimeouts) -> Self {
    let runtime = paused_runtime();
    let journal = paused_runtime();
    let started = clock(&runtime);
    let store = SilentStore::default();
    let mut supervisor =
      TokioPersistenceBundle::task_supervisor(registry(&store), TokioPersistenceBundle::tokio_driver())
        .with_timeouts(timeouts);
    // The first call to a plugin decides which runtime starts its calls.
    {
      let _entered = journal.enter();
      supervisor.spawn_request(request(Call::ReadHighest, "first"));
    }
    let first = journal.block_on(supervisor.recv_reply()).expect("reply");
    assert!(first.outcome.is_ok(), "{first:?}");
    Self { runtime, journal, journal_blocked: false, started, store, supervisor, calls: BTreeMap::new(), actor: "none" }
  }

  /// Moves the clock of the journal to the one of the callers, and runs the calls that can go on.
  fn run_journal(&self) {
    if self.journal_blocked {
      return;
    }
    let behind = clock(&self.runtime).saturating_duration_since(clock(&self.journal));
    self.journal.block_on(async {
      advance(behind).await;
      for _ in 0..SETTLE_POLLS {
        yield_now().await;
      }
    });
  }

  fn settle(&mut self) {
    self.run_journal();
    let Self { runtime, supervisor, calls, .. } = self;
    runtime.block_on(async {
      for _ in 0..SETTLE_POLLS {
        select! {
          biased;
          reply = supervisor.recv_reply() => {
            let reply = reply.expect("the supervisor keeps its sender");
            let call = calls.values_mut().find(|call| call.request_id == reply.request_id).expect("a submitted call");
            call.outcome = Some(match reply.outcome {
              | Ok(_) => "answered",
              | Err(TokioDriverError::TimedOut) => "timedOut",
              | Err(other) => panic!("unexpected end {other}"),
            });
          },
          () = yield_now() => {},
        }
      }
    });
  }

  fn submit(&mut self, id: &str, kind: &str) {
    self.store.silence(call(kind), id);
    let (_, request_id) = {
      let _entered = self.runtime.enter();
      self.supervisor.spawn_request(request(call(kind), id))
    };
    self.calls.insert(id.into(), SupervisedCall { kind: kind.into(), request_id, outcome: None });
  }

  /// Runs a new actor with the default limits until the silent call ends.
  fn run_actor(&mut self, kind: &str) {
    let store = SilentStore::default();
    store.silence(call(kind), "actor");
    let actor = self.runtime.block_on(run_actor(&store, "actor"));
    self.actor = match actor.phase() {
      | EffectorPhase::Ready => "ready",
      | EffectorPhase::Stopped => "stopped",
      | other => panic!("the actor is still {other:?}"),
    };
  }

  fn phase(&self, id: &str, submitted: &SupervisedCall) -> &'static str {
    match submitted.outcome {
      | Some(outcome) => outcome,
      | None if self.store.started(call(&submitted.kind), id) => "running",
      | None => "waiting",
    }
  }
}

fn paused_runtime() -> Runtime {
  Builder::new_current_thread().enable_time().start_paused(true).build().expect("runtime")
}

fn clock(runtime: &Runtime) -> Instant {
  runtime.block_on(async { Instant::now() })
}

impl ReplayDriver for Limits {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => *self = Self::new(OperationTimeouts::default()),
      | "InitUnlimited" => *self = Self::new(OperationTimeouts::uniform(OperationTimeout::Unlimited)),
      | "BlockJournal" => self.journal_blocked = true,
      | "ReleaseJournal" => self.journal_blocked = false,
      | "Submit" => self.submit(&pick::<String>(step, "id"), &pick::<String>(step, "kind")),
      | "ReplayEvent" => self.store.emit_replay_event(&pick::<String>(step, "id")),
      | "Tick" => self.runtime.block_on(advance(TICK)),
      | "Answer" => {
        let id = pick::<String>(step, "id");
        self.store.release(call(&self.calls[&id].kind), &id);
      },
      | "RunActor" => self.run_actor(&pick::<String>(step, "kind")),
      | other => panic!("unknown action {other}"),
    }
    self.settle();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let now = clock(&self.runtime).duration_since(self.started);
    let phase = |id: &str| self.calls.get(id).map_or("none", |call| self.phase(id, call));
    let phases = ["a", "b", "c"].map(|id| (id.into(), phase(id).into()));
    Ok(Observation { now: now.as_secs(), phases: phases.into(), actor: self.actor.into() })
  }
}

impl Driver for Limits {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Limits> for Observation {
  fn from_driver(driver: &Limits) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn operation_timeouts_replay_all_runs() {
  let runs = [
    ("silentCallsEndTest", 16),
    ("overlappingCallsTest", 9),
    ("answersInTimeTest", 8),
    ("unlimitedCallTest", 14),
    ("waitingCallsTest", 14),
    ("configuredUnlimitedTest", 13),
    ("actorAfterTimeoutTest", 6),
    ("replayRepeatingTimerTest", 15),
  ];
  replay_mbt(SPEC, &runs, || Limits::new(OperationTimeouts::default()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn operation_timeouts_reject_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugNoDefaultLimit",
      run: "silentCallsEndTest",
      edits: &[("if (unlimited) 0 else pekkoCallLimit(kind)", "0")],
      violates: ("silentCallEnds", "tick"),
      diverges: concat!(
        r#"silentCallsEndTest step 3 Tick.phases: expected {"a":"running","b":"none","c":"none"}, "#,
        r#"got {"a":"timedOut","b":"none","c":"none"}"#
      ),
    },
    Mutant {
      name: "BugLimitStartsBeforeCall",
      run: "unlimitedCallTest",
      edits: &[("{ kind: kind, timer: 0", "{ kind: kind, timer: now")],
      violates: ("fullLimit", "tick"),
      diverges: concat!(
        r#"unlimitedCallTest step 4 Tick.phases: expected {"a":"running","b":"timedOut","c":"none"}, "#,
        r#"got {"a":"running","b":"running","c":"none"}"#
      ),
    },
    Mutant {
      name: "BugRecoveryLimitStartsAtStore",
      run: "waitingCallsTest",
      edits: &[(
        "isOpen(id) and isReached(recoveryLimit(call.kind), call.intervalAge + TICK) and not(replayResets)",
        "isRunning(id) and isReached(recoveryLimit(call.kind), call.intervalAge + TICK) and not(replayResets)",
      )],
      violates: ("silentCallEnds", "tick"),
      diverges: concat!(
        r#"waitingCallsTest step 10 Tick.phases: expected {"a":"waiting","b":"waiting","c":"waiting"}, "#,
        r#"got {"a":"timedOut","b":"waiting","c":"waiting"}"#
      ),
    },
    Mutant {
      name: "BugCallLimitCountsTheWait",
      run: "waitingCallsTest",
      edits: &[(
        "} else if (isOpen(id)) {\n        ...call,\n        age: call.age + TICK,\n        intervalAge: nextInterval,",
        "} else if (isOpen(id)) {\n        ...call,\n        timer: call.timer + TICK,\n        age: call.age + TICK,\n        intervalAge: nextInterval,",
      )],
      violates: ("fullLimit", "tick"),
      diverges: concat!(
        r#"waitingCallsTest step 12 Tick.phases: expected {"a":"timedOut","b":"timedOut","c":"running"}, "#,
        r#"got {"a":"timedOut","b":"running","c":"running"}"#
      ),
    },
    Mutant {
      name: "BugFailedRecoveryContinues",
      run: "actorAfterTimeoutTest",
      edits: &[("if (kind.in(RECOVERY)) \"stopped\"", "if (kind.in(RECOVERY)) \"ready\"")],
      violates: ("failedRecoveryStops", "runActor"),
      diverges: r#"actorAfterTimeoutTest step 1 RunActor.actor: expected "ready", got "stopped""#,
    },
    Mutant {
      name: "BugFailedWriteContinues",
      run: "actorAfterTimeoutTest",
      edits: &[("if (kind == \"write\") \"stopped\"", "if (kind == \"write\") \"ready\"")],
      violates: ("failedWriteStops", "runActor"),
      diverges: r#"actorAfterTimeoutTest step 4 RunActor.actor: expected "ready", got "stopped""#,
    },
    Mutant {
      name: "BugFailedSaveStops",
      run: "actorAfterTimeoutTest",
      edits: &[("\"stopped\" else \"ready\"", "\"stopped\" else \"stopped\"")],
      violates: ("failedSaveKeepsActor", "runActor"),
      diverges: r#"actorAfterTimeoutTest step 5 RunActor.actor: expected "stopped", got "ready""#,
    },
    Mutant {
      name: "BugReplayUsesOneShotTimer",
      run: "replayEventSurvivesIntervalTest",
      edits: &[(
        "call.kind == \"replay\" and isReached(limit, nextInterval) and call.seenInInterval",
        "false",
      )],
      violates: ("fullLimit", "tick"),
      diverges: concat!(
        r#"replayEventSurvivesIntervalTest step 8 Tick.phases: expected {"a":"timedOut","b":"none","c":"none"}, "#,
        r#"got {"a":"running","b":"none","c":"none"}"#
      ),
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, || Limits::new(OperationTimeouts::default()));
}
