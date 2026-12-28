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

//! 1:1 MBT replay of
//! `crates/persistence/typed-domain/specs/interface/persistence_typed_domain_judgments_contract.qnt`
//! against `RetentionCriteria` and `PersistenceMode`, plus negative controls. The replay lives here
//! because the domain crate has no dependencies. A recovery step also recovers a real effector.

use std::sync::Arc;

use fraktor_persistence_kernel::{journal::JournalSettings, snapshot::SnapshotStoreSettings};
use fraktor_persistence_typed_domain::{event_sourcing::RetentionCriteria, PersistenceMode};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};
use serde_json::to_value;

use crate::{
  aggregate_fixture::run_until_idle,
  four_phase_pekko_spec::{base_config, build_kit, seed_events, simple_behavior, MemJournal, MemSnapshotStore},
  mbt_support_test::{pick, replay_mbt, run_mbt, ReplayDriver},
};

const SPEC: &str = "../typed-domain/specs/interface/persistence_typed_domain_judgments_contract.qnt";

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum MaybeInt {
  #[default]
  NoneInt,
  SomeInt(u64),
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum Decision {
  #[default]
  Unchecked,
  Accepted,
  Rejected,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum Mode {
  #[default]
  Persisted,
  Ephemeral,
  Deferred,
}

impl From<Mode> for PersistenceMode {
  fn from(value: Mode) -> Self {
    match value {
      | Mode::Persisted => Self::Persisted,
      | Mode::Ephemeral => Self::Ephemeral,
      | Mode::Deferred => Self::Deferred,
    }
  }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Observation {
  config_events: u64,
  config_keep: u64,
  config_verdict: Decision,
  delete_checked: bool,
  delete_enabled: bool,
  delete_snap_seq: u64,
  delete_events_to: MaybeInt,
  recovery_checked: bool,
  recovery_replayed: u64,
  recovery_snapshot: bool,
  mode: Mode,
  writes_journal: bool,
  retains_writes: bool,
}

/// Recovers an effector with `retention` from `replayed` events and returns whether it saved a snapshot.
fn saves_snapshot_after_recovery(retention: RetentionCriteria, replayed: u64) -> bool {
  let (journal, snapshots) = (MemJournal::default(), MemSnapshotStore::default());
  let (journal_settings, snapshot_settings) = (JournalSettings::new(), SnapshotStoreSettings::new());
  let kit = build_kit("RecoverySnapshot", &journal, &snapshots, journal_settings, snapshot_settings, 10, false);
  seed_events(&kit, "recovery-snapshot", &(1..=replayed).collect::<Vec<_>>());
  assert!(snapshots.snapshots().is_empty(), "the writer has no retention");

  let config = base_config("recovery-snapshot").with_retention(retention);
  let _effector = kit.spawn(simple_behavior(config, Arc::default()));
  run_until_idle(&kit);
  let saved: Vec<_> = snapshots.snapshots().iter().map(|snapshot| snapshot.sequence_nr).collect();
  assert!(saved.is_empty() || saved == [replayed], "snapshots at {saved:?} after {replayed} events");
  !saved.is_empty()
}

struct JudgmentDriver(Observation);

impl JudgmentDriver {
  fn new() -> Self {
    let mut driver = Self(Observation::default());
    driver.choose_mode(Mode::default());
    driver
  }

  fn choose_mode(&mut self, chosen: Mode) {
    let mode = PersistenceMode::from(chosen);
    self.0.mode = chosen;
    self.0.writes_journal = mode.writes_journal();
    self.0.retains_writes = mode.retains_writes();
  }

  fn complete_recovery(&mut self, replayed: u64) {
    let retention = RetentionCriteria::snapshot_every(3, 2, true).expect("valid retention");
    self.0.recovery_checked = true;
    self.0.recovery_replayed = replayed;
    self.0.recovery_snapshot = retention.snapshot_after_recovery(replayed);
    let saved = saves_snapshot_after_recovery(retention, replayed);
    assert_eq!(saved, self.0.recovery_snapshot, "snapshot after a recovery of {replayed} events");
  }
}

impl ItfReplayDriver for JudgmentDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let seen = &mut self.0;
    match step.action_taken() {
      | "Init" => *self = Self::new(),
      | "ConfigureRetention" => {
        seen.config_events = pick(step, "events");
        seen.config_keep = pick(step, "keep");
        let delete_events = pick(step, "deleteEvents");
        let retention = RetentionCriteria::snapshot_every(seen.config_events, seen.config_keep, delete_events);
        seen.config_verdict = if retention.is_some() { Decision::Accepted } else { Decision::Rejected };
      },
      | "EvaluateRetentionDeletion" => {
        seen.delete_checked = true;
        seen.delete_enabled = pick(step, "deleteEvents");
        seen.delete_snap_seq = pick(step, "snapSeq");
        let retention = RetentionCriteria::snapshot_every(3, 2, seen.delete_enabled).expect("valid retention");
        let upper = retention.events_to_delete(seen.delete_snap_seq, pick(step, "onlyOne"));
        seen.delete_events_to = upper.map_or(MaybeInt::NoneInt, MaybeInt::SomeInt);
      },
      | "CompleteRecovery" => self.complete_recovery(pick(step, "replayed")),
      | "ChooseMode" => self.choose_mode(pick(step, "mode")),
      | other => panic!("unknown judgment {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.clone())
  }
}

impl Driver for JudgmentDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl State<JudgmentDriver> for Observation {
  fn from_driver(driver: &JudgmentDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl ReplayDriver for JudgmentDriver {}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_domain_judgments_replays_all_runs() {
  let runs = [
    ("retentionZeroRejectedTest", 4),
    ("retentionDeletionTest", 4),
    ("snapshotAfterRecoveryTest", 5),
    ("persistenceModesTest", 4),
  ];
  replay_mbt(SPEC, &runs, JudgmentDriver::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_domain_judgments_rejects_broken_runs() {
  for (run, divergence) in [
    (
      "mutantRetentionAcceptsZeroTest",
      r#"step 2 ConfigureRetention.configVerdict: expected {"tag":"Accepted"}, got {"tag":"Rejected"}"#,
    ),
    (
      "mutantRetentionDeletesBeyondSnapshotTest",
      r#"step 2 EvaluateRetentionDeletion.deleteEventsTo: expected {"tag":"SomeInt","value":13}, got {"tag":"SomeInt","value":12}"#,
    ),
    (
      "mutantRetentionDeletesWhenOffTest",
      r#"step 2 EvaluateRetentionDeletion.deleteEventsTo: expected {"tag":"SomeInt","value":6}, got {"tag":"NoneInt"}"#,
    ),
    ("mutantRecoveryAlwaysSnapshotsTest", "step 2 CompleteRecovery.recoverySnapshot: expected true, got false"),
    ("mutantDeferredRetainsTest", "step 2 ChooseMode.retainsWrites: expected true, got false"),
    ("mutantEphemeralWritesJournalTest", "step 2 ChooseMode.writesJournal: expected true, got false"),
  ] {
    assert_eq!(run_mbt(SPEC, run, JudgmentDriver::new()), Err(format!("{run} {divergence}")));
  }
}

/// Pekko refuses a batch of 0 events (`RetentionCriteriaImpl.scala:33`). `RetentionCriteria::SnapshotEvery`
/// is public, so a caller can still build one.
#[test]
fn a_batch_of_zero_events_saves_no_snapshot_after_recovery() {
  let retention =
    RetentionCriteria::SnapshotEvery { number_of_events: 0, keep_n_snapshots: 1, delete_events_on_snapshot: false };
  for replayed in [0, 3] {
    assert!(!saves_snapshot_after_recovery(retention, replayed), "after a recovery of {replayed} events");
  }
}

#[test]
fn every_observed_field_is_compared() {
  let observed = to_value(JudgmentDriver::new().observe_state().unwrap()).unwrap();
  assert_eq!(observed.as_object().unwrap().len(), 13);
}
