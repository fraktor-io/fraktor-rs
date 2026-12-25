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

//! Replays what the std and the Tokio bundle return when an actor stops (#2400).

use std::{
  future::{pending, Future},
  pin::Pin,
  rc::Rc,
  sync::{
    atomic::{AtomicU8, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_persistence::{BundleError, StdPersistenceBundle, TokioPersistenceBundle};
use fraktor_persistence_adaptor_std::driver::{DriverError, DriverShutdown, SyncDriver};
use fraktor_persistence_adaptor_tokio::{
  driver::{TokioDriver, TokioDriverError, TokioDriverShutdown},
  TokioPluginRegistry,
};
use fraktor_persistence_domain::{
  effector::EffectorPhase,
  journal_failure::{JournalFailureBackoff, JournalFailurePolicy},
};
use fraktor_persistence_kernel::lifecycle::{
  PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor,
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult, WriterUuid},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_persistence_testkit::{
  dilated,
  memory::{InMemoryJournal, InMemorySnapshotStore},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};
use tokio::{
  runtime::{Builder, Runtime},
  task::yield_now,
};

use crate::{
  event_rec,
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
};

const SPEC: &str = "specs/interface/persistence_bundle_stop_contract.qnt";

const NOTHING: u8 = 0;
const SNAPSHOT: u8 = 1;
const HIGHEST: u8 = 2;
const REPLAY: u8 = 3;
const WRITE: u8 = 4;

type Answer<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The operation that never answers.
#[derive(Clone, Default)]
struct Stalled(Arc<AtomicU8>);

impl Stalled {
  fn set(&self, operation: u8) {
    self.0.store(operation, Ordering::SeqCst);
  }

  fn or<'a, T: 'a>(&self, operation: u8, answer: impl Future<Output = T> + Send + 'a) -> Answer<'a, T> {
    if self.0.load(Ordering::SeqCst) == operation {
      return Box::pin(pending());
    }
    Box::pin(answer)
  }
}

struct StallingJournal(InMemoryJournal, Stalled);

impl JournalPort for StallingJournal {
  type DeleteFuture<'a> = Answer<'a, Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Answer<'a, Result<u64, JournalError>>;
  type ReplayFuture<'a> = Answer<'a, Result<(), JournalError>>;
  type WriteFuture<'a> = Answer<'a, WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    self.1.or(WRITE, self.0.write_messages(batches))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    self.1.or(REPLAY, self.0.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback))
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    Box::pin(self.0.delete_messages_to(persistence_id, to_sequence_nr))
  }

  fn read_highest_sequence_nr<'a>(&'a self, persistence_id: &'a str, from: u64) -> Self::HighestSeqNrFuture<'a> {
    self.1.or(HIGHEST, self.0.read_highest_sequence_nr(persistence_id, from))
  }
}

struct StallingSnapshots(InMemorySnapshotStore, Stalled);

impl SnapshotStorePort for StallingSnapshots {
  type DeleteFuture<'a> = Answer<'a, Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Answer<'a, Result<(), SnapshotError>>;
  type LoadFuture<'a> = Answer<'a, Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Answer<'a, Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    self.1.or(SNAPSHOT, self.0.load_snapshot(persistence_id, criteria))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    Box::pin(self.0.save_snapshot(snapshot))
  }

  fn delete_snapshot<'a>(&'a self, id: &'a str, sequence_nr: u64, millis: Option<u64>) -> Self::DeleteFuture<'a> {
    Box::pin(self.0.delete_snapshot(id, sequence_nr, millis))
  }

  fn delete_snapshots<'a>(&'a self, id: &'a str, criteria: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    Box::pin(self.0.delete_snapshots(id, criteria))
  }
}

#[derive(Clone, Copy)]
enum Call {
  Recover,
  Persist,
  Restart,
}

/// What a call returned, without the outcomes of a success.
type Returned<E> = Result<(), BundleError<String, E>>;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Observation {
  phase: String,
  result: String,
  failure: String,
  command: String,
}

struct SharedRegistry(Arc<TokioPluginRegistry>);

impl PersistencePluginRegistry for SharedRegistry {
  fn journal(&self, plugin_id: &PersistencePluginId) -> Option<&dyn ErasedJournal> {
    self.0.journal(plugin_id)
  }

  fn snapshot_store(&self, plugin_id: &PersistencePluginId) -> Option<&dyn ErasedSnapshotStore> {
    self.0.snapshot_store(plugin_id)
  }

  fn durable_state_store(&self, plugin_id: &PersistencePluginId) -> Option<&dyn ErasedDurableStateStore> {
    self.0.durable_state_store(plugin_id)
  }

  fn read_journal(&self, plugin_id: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    self.0.read_journal(plugin_id)
  }

  fn default_journal_id(&self) -> Option<&PersistencePluginId> {
    self.0.default_journal_id()
  }

  fn default_snapshot_store_id(&self) -> Option<&PersistencePluginId> {
    self.0.default_snapshot_store_id()
  }

  fn default_durable_state_store_id(&self) -> Option<&PersistencePluginId> {
    self.0.default_durable_state_store_id()
  }

  fn default_read_journal_id(&self) -> Option<&PersistencePluginId> {
    self.0.default_read_journal_id()
  }
}

struct Host {
  runtime: Rc<Runtime>,
  uses_tokio: bool,
  stalled: Stalled,
  registry: Arc<TokioPluginRegistry>,
  config: PersistenceConfig,
  actor: PersistentActor<String>,
  writers: u64,
  told: Observation,
}

fn stage(name: &str) -> u8 {
  match name {
    | "snapshot" => SNAPSHOT,
    | "highest" => HIGHEST,
    | "replay" => REPLAY,
    | other => panic!("unknown stage {other}"),
  }
}

fn registry(stalled: &Stalled) -> TokioPluginRegistry {
  let id = |name: &str| PersistencePluginId::new(name).expect("a plugin id");
  let mut registry = TokioPersistenceBundle::plugin_registry();
  registry.register_journal(id("journal"), StallingJournal(InMemoryJournal::new(), stalled.clone()));
  registry.set_default_journal(id("journal"));
  registry.register_snapshot_store(id("snapshots"), StallingSnapshots(InMemorySnapshotStore::new(), stalled.clone()));
  registry.set_default_snapshot_store(id("snapshots"));
  registry
}

impl Default for Host {
  fn default() -> Self {
    let stalled = Stalled::default();
    let config = PersistenceConfig::new("bundle-cancel".into());
    Self {
      runtime: Rc::new(Builder::new_current_thread().enable_all().build().expect("a runtime")),
      uses_tokio: false,
      registry: Arc::new(registry(&stalled)),
      stalled,
      actor: PersistentActor::new(config.clone(), WriterUuid::new("w0").expect("not empty")),
      config,
      writers: 0,
      told: Observation::default(),
    }
  }
}

impl Host {
  fn next_writer(&mut self) -> WriterUuid {
    self.writers += 1;
    WriterUuid::new(format!("w{}", self.writers)).expect("not empty")
  }

  fn start(&mut self, uses_tokio: bool, restarts: bool) {
    self.uses_tokio = uses_tokio;
    if restarts {
      let backoff = JournalFailureBackoff::new(Duration::from_millis(1), Duration::from_millis(1));
      self.config.journal_failure_policy = JournalFailurePolicy::RestartWithBackoff(backoff.expect("valid delays"));
    }
    let writer = self.next_writer();
    self.actor = PersistentActor::new(self.config.clone(), writer);
    self.told = Observation { result: "started".into(), ..silent() };
  }

  async fn tokio_call(&mut self, call: Call, driver: TokioDriver) -> Returned<TokioDriverError> {
    let writer = self.next_writer();
    let mut supervisor = TokioPersistenceBundle::task_supervisor(SharedRegistry(Arc::clone(&self.registry)), driver);
    let (config, actor) = (&self.config, &mut self.actor);
    match call {
      | Call::Recover => TokioPersistenceBundle::recover_actor(&mut supervisor, config, actor).await.map(drop),
      | Call::Restart => TokioPersistenceBundle::restart_actor(&mut supervisor, config, actor, writer)
        .await
        .map(|restarted| drop(restarted.expect("a pending restart"))),
      | Call::Persist => TokioPersistenceBundle::persist_events(&mut supervisor, config, actor, vec![event_rec(b"e")])
        .await
        .map(|persisted| drop(persisted.expect("a ready actor"))),
    }
  }

  fn std_call(&mut self, call: Call, driver: SyncDriver) -> Returned<DriverError> {
    let writer = self.next_writer();
    let supervisor = StdPersistenceBundle::task_supervisor(SharedRegistry(Arc::clone(&self.registry)), driver);
    let (config, actor) = (&self.config, &mut self.actor);
    match call {
      | Call::Recover => StdPersistenceBundle::recover_actor(&supervisor, config, actor).map(drop),
      | Call::Restart => StdPersistenceBundle::restart_actor(&supervisor, config, actor, writer)
        .map(|restarted| drop(restarted.expect("a pending restart"))),
      | Call::Persist => StdPersistenceBundle::persist_events(&supervisor, config, actor, vec![event_rec(b"e")])
        .map(|persisted| drop(persisted.expect("a ready actor"))),
    }
  }

  /// Calls the bundle while `stalled` never answers, or after a shutdown of the driver.
  fn call(&mut self, call: Call, stalled: u8, shut_down: bool) {
    self.stalled.set(stalled);
    let limit = dilated(Duration::from_millis(if stalled == NOTHING { 5_000 } else { 15 }));
    self.told = if self.uses_tokio {
      let shutdown = TokioDriverShutdown::new();
      if shut_down {
        shutdown.trigger();
      }
      let driver = TokioPersistenceBundle::tokio_driver_with_timeout(limit).with_shutdown(shutdown);
      let runtime = Rc::clone(&self.runtime);
      told(runtime.block_on(self.tokio_call(call, driver)), |cause| match cause {
        | TokioDriverError::TimedOut => "timedOut",
        | TokioDriverError::Shutdown => "shutDown",
        | other => panic!("unexpected cause {other}"),
      })
    } else {
      let shutdown = DriverShutdown::new();
      if shut_down {
        shutdown.trigger();
      }
      let driver = StdPersistenceBundle::sync_driver_with_timeout(limit).with_shutdown(shutdown);
      told(self.std_call(call, driver), |cause| match cause {
        | DriverError::TimedOut => "timedOut",
        | DriverError::Shutdown => "shutDown",
        | DriverError::Panicked => panic!("unexpected plugin panic"),
      })
    };
    self.stalled.set(NOTHING);
  }

  fn drop_call(&mut self, call: Call, stalled: u8) {
    self.stalled.set(stalled);
    let driver = TokioPersistenceBundle::tokio_driver();
    let runtime = Rc::clone(&self.runtime);
    runtime.block_on(async {
      tokio::select! {
        biased;
        returned = self.tokio_call(call, driver) => panic!("a stalled call returned {returned:?}"),
        () = yield_now() => {}
      }
    });
    self.stalled.set(NOTHING);
    self.told = Observation { result: "dropped".into(), ..silent() };
  }

  fn recovery(&self) -> Call {
    if self.actor.pending_restart().is_some() {
      Call::Restart
    } else {
      Call::Recover
    }
  }
}

fn silent() -> Observation {
  Observation { failure: "none".into(), command: "none".into(), ..Observation::default() }
}

fn told<E>(returned: Returned<E>, cause_name: impl Fn(E) -> &'static str) -> Observation {
  let result = |result: &str| Observation { result: result.into(), ..silent() };
  let (cause, outcomes, commands) = match returned {
    | Ok(()) => return result("ok"),
    | Err(BundleError::RestartPending(_)) => return result("restartPending"),
    | Err(BundleError::Stopped) => return result("stopped"),
    | Err(BundleError::Interrupted { cause, outcomes, commands }) => (cause, outcomes, commands),
  };
  let failure = match outcomes.last() {
    | Some(PersistenceOutcome::PersistFailed { uncertain_commit: true, .. }) => "persistFailed",
    | Some(PersistenceOutcome::RecoveryFailed(_)) => "recoveryFailed",
    | None => "none",
    | Some(other) => panic!("unexpected last outcome {other:?}"),
  };
  let command = match commands.as_slice() {
    | [PersistenceCommand::StopActor] => "stop",
    | [PersistenceCommand::ScheduleBackoff { .. }] => "wait",
    | [] => "none",
    | other => panic!("unexpected commands {other:?}"),
  };
  Observation { failure: failure.into(), command: command.into(), ..result(cause_name(cause)) }
}

impl ReplayDriver for Host {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Start" => self.start(pick::<String>(step, "bundle") == "tokio", pick(step, "restarts")),
      | "Recover" => self.call(Call::Recover, NOTHING, false),
      | "Persist" => self.call(Call::Persist, NOTHING, false),
      | "Restart" => self.call(Call::Restart, NOTHING, false),
      | "InterruptRecovery" => match pick::<String>(step, "by").as_str() {
        | "shutDown" => self.call(self.recovery(), NOTHING, true),
        | _ => self.call(self.recovery(), stage(&pick::<String>(step, "at")), false),
      },
      | "InterruptPersist" => match pick::<String>(step, "by").as_str() {
        | "shutDown" => self.call(Call::Persist, NOTHING, true),
        | _ => self.call(Call::Persist, WRITE, false),
      },
      | "DropRecovery" => self.drop_call(self.recovery(), stage(&pick::<String>(step, "at"))),
      | "DropPersist" => self.drop_call(Call::Persist, WRITE),
      | "RequestStop" => {
        assert_eq!(self.actor.request_stop(), Some(PersistenceCommand::StopActor));
        self.told = Observation { result: "stopRequested".into(), ..silent() };
      },
      | other => panic!("unknown stimulus {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let phase = match self.actor.phase() {
      | EffectorPhase::Recovering { .. } => "new",
      | EffectorPhase::Ready => "ready",
      | EffectorPhase::Persisting { .. } => "persisting",
      | EffectorPhase::Stopping if self.actor.pending_restart().is_some() => "waiting",
      | EffectorPhase::Stopping | EffectorPhase::Stopped => "stopped",
    };
    Ok(Observation { phase: phase.into(), ..self.told.clone() })
  }
}

impl Driver for Host {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Host> for Observation {
  fn from_driver(host: &Host) -> QuintResult<Self> {
    host.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_bundles_report_every_stop() {
  let runs = [
    ("stdWriteTimeoutTest", 6),
    ("tokioWriteTimeoutTest", 6),
    ("stdRestartTest", 10),
    ("tokioRestartTest", 10),
    ("stdRecoveryTimeoutTest", 3),
    ("tokioRecoveryTimeoutTest", 3),
    ("stdShutdownTest", 3),
    ("tokioShutdownTest", 3),
    ("droppedWriteTest", 5),
    ("droppedWriteWithRestartTest", 7),
    ("requestedStopTest", 5),
  ];
  replay_mbt(SPEC, &runs, Host::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_bundles_reject_broken_reports() {
  let mutants = [
    Mutant {
      name: "BugStdHidesTheStop",
      run: "stdWriteTimeoutTest",
      edits: &[(
        "(b == \"std\") { result: by, failure: failure, command: commandIn(after) }",
        "(b == \"std\") answer(by)",
      )],
      violates: ("interruptionIsReported", "interruptPersist"),
      diverges: r#"stdWriteTimeoutTest step 3 InterruptPersist.command: expected "none", got "stop""#,
    },
    Mutant {
      name: "BugTokioHidesTheStop",
      run: "tokioWriteTimeoutTest",
      edits: &[("else { result: by, failure: failure, command: commandIn(after) }", "else answer(by)")],
      violates: ("interruptionIsReported", "interruptRecovery"),
      diverges: r#"tokioWriteTimeoutTest step 3 InterruptPersist.command: expected "none", got "stop""#,
    },
    Mutant {
      name: "BugRecoverySucceedsAfterStop",
      run: "droppedWriteWithRestartTest",
      edits: &[("become(Recover, phase, stored, refusal(phase))", "become(Recover, phase, stored, answer(\"ok\"))")],
      violates: ("okMeansReady", "recover"),
      diverges: r#"droppedWriteWithRestartTest step 4 Recover.result: expected "ok", got "restartPending""#,
    },
    Mutant {
      name: "BugPersistSucceedsAfterStop",
      run: "droppedWriteTest",
      edits: &[("become(Persist, phase, stored, refusal(phase))", "become(Persist, phase, stored, answer(\"ok\"))")],
      violates: ("okMeansReady", "persist"),
      diverges: r#"droppedWriteTest step 3 Persist.result: expected "ok", got "stopped""#,
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Host::default);
}
