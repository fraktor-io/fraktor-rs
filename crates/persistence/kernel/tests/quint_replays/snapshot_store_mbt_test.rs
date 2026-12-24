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

//! Replays `persistence_snapshot_store_contract.qnt` against the real [`SnapshotStore`] actor (#2796).

use std::{
  future::{ready, Ready},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  executor::ShardBoundary,
  message::{Envelope, Message},
  pattern::circuit_breaker::{CircuitBreakerOpenException, CircuitBreakerSettings},
};
use fraktor_actor_port::{supervision::FailureCatcher, Clock};
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup, PluginSettings},
  snapshot::{
    protocol::{
      DeleteSnapshot, DeleteSnapshotFailure, DeleteSnapshotSuccess, LoadSnapshot, LoadSnapshotFailed,
      LoadSnapshotResult, SaveSnapshot, SaveSnapshotFailure, SaveSnapshotSuccess, SnapshotMetadata,
    },
    SnapshotStore, SnapshotStoreSettings,
  },
};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_snapshot_store_contract.qnt";
const STORE_ID: &str = "mbt.snapshot-store";
const MAX_FAILURES: u32 = 2;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct ObservedStore {
  #[serde(rename = "storeCalls")]
  store_calls: i64,
  #[serde(rename = "cleanupDeletes")]
  cleanup_deletes: i64,
  outcomes: Vec<String>,
}

struct ManualBoundary(ChannelBoundary);

impl ShardBoundary for ManualBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }
}

#[derive(Clone, Default)]
struct HandClock(Arc<AtomicU64>);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::SeqCst))
  }
}

#[derive(Default)]
struct ScriptedInner {
  next_succeeds: bool,
  next_cleanup_succeeds: bool,
  store_calls: i64,
  cleanup_deletes: i64,
}

#[derive(Clone, Default)]
struct ScriptedSnapshotStore {
  inner: Arc<Mutex<ScriptedInner>>,
}

impl SnapshotStorePort for ScriptedSnapshotStore {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    let mut inner = self.inner.lock().expect("lock");
    inner.store_calls += 1;
    if inner.next_succeeds {
      ready(Ok(None))
    } else {
      ready(Err(SnapshotError::Unavailable("load failed".into())))
    }
  }

  fn save_snapshot(&self, _: SnapshotRecord) -> Self::SaveFuture<'_> {
    let mut inner = self.inner.lock().expect("lock");
    inner.store_calls += 1;
    if inner.next_succeeds {
      ready(Ok(()))
    } else {
      ready(Err(SnapshotError::Unavailable("save failed".into())))
    }
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, timestamp_millis: Option<u64>) -> Self::DeleteFuture<'a> {
    let mut inner = self.inner.lock().expect("lock");
    if timestamp_millis.is_none() {
      inner.cleanup_deletes += 1;
      if inner.next_cleanup_succeeds {
        return ready(Ok(()));
      }
      return ready(Err(SnapshotError::Unavailable("cleanup delete failed".into())));
    }
    inner.store_calls += 1;
    if inner.next_succeeds {
      ready(Ok(()))
    } else {
      ready(Err(SnapshotError::Unavailable("delete failed".into())))
    }
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

struct ReplyCollector(Arc<Mutex<Vec<Message>>>);

impl Actor for ReplyCollector {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("replies").push(message);
    Ok(())
  }
}

struct SnapshotWorld {
  system: ActorSystem,
  store_actor: ActorRef,
  listener: ActorRef,
  backend: ScriptedSnapshotStore,
  replies: Arc<Mutex<Vec<Message>>>,
  outcomes: Vec<String>,
  next_seq: u64,
}

impl SnapshotWorld {
  fn new() -> Self {
    let backend = ScriptedSnapshotStore::default();
    let for_plugin = backend.clone();
    let breaker = CircuitBreakerSettings::new(MAX_FAILURES, Duration::from_secs(10), Duration::from_secs(3600));
    let plugin = PluginSettings::new(move |_, _| {
      let backend = for_plugin.clone();
      Ok(SnapshotStore::props(move || backend.clone()))
    })
    .with_snapshot_store(SnapshotStoreSettings::new().with_circuit_breaker(breaker));
    let setup = ActorSystemSetup::empty()
      .with_setup(PersistenceSetup::new().with_plugin(STORE_ID, plugin).with_default_snapshot_store(STORE_ID))
      .with_setup(ClockSetup::new(Arc::new(HandClock::default())));
    let mut system = ActorSystem::with_setup("SnapshotMbt", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
    let store_actor =
      Persistence::get(&system.downgrade()).expect("persistence").snapshot_store_for("").expect("store");
    let replies = Arc::new(Mutex::new(Vec::new()));
    let collector_replies = Arc::clone(&replies);
    let listener = system.actor_of(Props::new(move || ReplyCollector(Arc::clone(&collector_replies))));
    system.run_until_idle();
    Self { system, store_actor, listener, backend, replies, outcomes: Vec::new(), next_seq: 1 }
  }

  fn load(&mut self, none_criteria: bool, succeeds: bool) {
    self.backend.inner.lock().expect("lock").next_succeeds = succeeds;
    let criteria = if none_criteria { SnapshotSelection::none() } else { SnapshotSelection::latest() };
    self
      .store_actor
      .tell(LoadSnapshot { persistence_id: "p1".into(), criteria, to_sequence_nr: 10 }, self.listener.clone());
    self.system.run_until_idle();
    let reply = self.replies.lock().expect("replies").pop().expect("load reply");
    let tag = if reply.is::<LoadSnapshotResult>() {
      if none_criteria {
        "load-none"
      } else {
        "load-ok"
      }
    } else if let Some(failed) = reply.downcast_ref::<LoadSnapshotFailed>() {
      if failed.cause.downcast_ref::<CircuitBreakerOpenException>().is_some() {
        "load-open"
      } else {
        "load-err"
      }
    } else {
      panic!("unexpected load reply");
    };
    self.outcomes.push(tag.into());
  }

  fn save(&mut self, succeeds: bool, cleanup_succeeds: bool) {
    {
      let mut inner = self.backend.inner.lock().expect("lock");
      inner.next_succeeds = succeeds;
      inner.next_cleanup_succeeds = cleanup_succeeds;
    }
    let seq = self.next_seq;
    self.next_seq += 1;
    let metadata = SnapshotMetadata { persistence_id: "p1".into(), sequence_nr: seq, timestamp_millis: 0 };
    self.store_actor.tell(SaveSnapshot { metadata, snapshot: Message::new(b"snap".to_vec()) }, self.listener.clone());
    self.system.run_until_idle();
    let reply = self.replies.lock().expect("replies").pop().expect("save reply");
    let tag = if reply.is::<SaveSnapshotSuccess>() {
      "save-ok"
    } else if let Some(failed) = reply.downcast_ref::<SaveSnapshotFailure>() {
      if failed.cause.downcast_ref::<CircuitBreakerOpenException>().is_some() {
        "save-open"
      } else {
        "save-err"
      }
    } else {
      panic!("unexpected save reply");
    };
    self.outcomes.push(tag.into());
  }

  fn delete(&mut self, succeeds: bool) {
    self.backend.inner.lock().expect("lock").next_succeeds = succeeds;
    let metadata = SnapshotMetadata { persistence_id: "p1".into(), sequence_nr: 1, timestamp_millis: 1 };
    self.store_actor.tell(DeleteSnapshot { metadata }, self.listener.clone());
    self.system.run_until_idle();
    let reply = self.replies.lock().expect("replies").pop().expect("delete reply");
    let tag = if reply.is::<DeleteSnapshotSuccess>() {
      "delete-ok"
    } else if let Some(failed) = reply.downcast_ref::<DeleteSnapshotFailure>() {
      if failed.cause.downcast_ref::<CircuitBreakerOpenException>().is_some() {
        "delete-open"
      } else {
        "delete-err"
      }
    } else {
      panic!("unexpected delete reply");
    };
    self.outcomes.push(tag.into());
  }

  fn observed(&self) -> ObservedStore {
    let inner = self.backend.inner.lock().expect("lock");
    ObservedStore {
      store_calls: inner.store_calls,
      cleanup_deletes: inner.cleanup_deletes,
      outcomes: self.outcomes.clone(),
    }
  }
}

#[derive(Default)]
struct SnapshotDriver {
  world: Option<SnapshotWorld>,
}

impl SnapshotDriver {
  fn world(&mut self) -> &mut SnapshotWorld {
    self.world.as_mut().expect("initialized")
  }
}

impl ReplayDriver for SnapshotDriver {
  type State = ObservedStore;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.world = Some(SnapshotWorld::new()),
      | "Load" => self.world().load(pick(step, "noneCriteria"), pick(step, "succeeds")),
      | "Save" => self.world().save(pick(step, "succeeds"), pick(step, "cleanupSucceeds")),
      | "Delete" => self.world().delete(pick(step, "succeeds")),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().map_or_else(ObservedStore::default, SnapshotWorld::observed))
  }
}

impl Driver for SnapshotDriver {
  type State = ObservedStore;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<SnapshotDriver> for ObservedStore {
  fn from_driver(driver: &SnapshotDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn snapshot_store_follows_the_model() {
  let runs = [("noneCriteriaBypassesStoreAndBreakerTest", 6), ("failedSaveCleansUpAndOpensBreakerTest", 6)];
  replay_mbt(SPEC, &runs, SnapshotDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn snapshot_store_rejects_each_broken_model() {
  let mutants = [
    Mutant {
      name: "BugOpenBreakerStillCallsStore",
      run: "noneCriteriaBypassesStoreAndBreakerTest",
      edits: &[("else if (isOpen(store))\n      become({ ...store, outcomes: store.outcomes.append(\"load-open\") })", "else if (false)\n      become({ ...store, outcomes: store.outcomes.append(\"load-open\") })")],
      violates: ("failuresWithinBounds", "load"),
      diverges: "noneCriteriaBypassesStoreAndBreakerTest step 4 Load.outcomes: expected [\"load-none\",\"load-err\",\"load-err\",\"load-ok\"], got [\"load-none\",\"load-err\",\"load-err\",\"load-open\"]",
    },
    Mutant {
      name: "BugCleanupOnSuccessExceedsCalls",
      run: "failedSaveCleansUpAndOpensBreakerTest",
      edits: &[(
        "if (succeeds)\n        become({ ...after, outcomes: after.outcomes.append(\"save-ok\") })",
        "if (succeeds)\n        become({ ...after, cleanupDeletes: after.cleanupDeletes + 2, outcomes: after.outcomes.append(\"save-ok\") })",
      )],
      violates: ("cleanupNeverExceedsCalls", "save"),
      diverges: "failedSaveCleansUpAndOpensBreakerTest step 1 Save.cleanupDeletes: expected 2, got 0",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, SnapshotDriver::default);
}
