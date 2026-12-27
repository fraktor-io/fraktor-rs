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

//! Compares the persistence judgments with domain values and their kernel callers.

use fraktor_persistence_domain::{
  at_least_once_delivery::{DeliveryWindow, RedeliveryPolicy},
  event_sourcing::{Recovery, RetentionCriteria, SequenceNr, SnapshotSelectionCriteria},
  DurableStateRevision,
};
use fraktor_persistence_kernel::{
  delivery::AtLeastOnceDelivery,
  durable_state::{DurableStateCoordinator, DurableStateOutcome},
};
use fraktor_persistence_port::durable_state::{DurableStateError, DurableStateRecord};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};
use serde_json::to_value;

use crate::mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt};

const SPEC: &str = "../domain/specs/interface/persistence_domain_judgments_contract.qnt";
const SEQ_MAX: u64 = 10;
const POLICY: RedeliveryPolicy = RedeliveryPolicy::new(5, 2, 3);

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum MaybeInt {
  #[default]
  NoneInt,
  SomeInt(u64),
}

impl From<Option<u64>> for MaybeInt {
  fn from(value: Option<u64>) -> Self {
    value.map_or_else(Self::default, Self::SomeInt)
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum Decision {
  #[default]
  Unchecked,
  Accepted,
  Rejected,
}

impl Decision {
  fn checked(accepted: bool) -> Self {
    if accepted {
      Self::Accepted
    } else {
      Self::Rejected
    }
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum ConfirmOutcome {
  #[default]
  #[serde(rename = "ConfirmUnchecked")]
  Unchecked,
  #[serde(rename = "ConfirmApplied")]
  Applied,
  #[serde(rename = "ConfirmIgnored")]
  Ignored,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Observation {
  snap_checked: bool,
  snap_seq: u64,
  snap_ts: u64,
  snap_matched: bool,
  recovery_checked: bool,
  recovery_to_seq: u64,
  recovery_snap_max_seq: u64,
  recovery_matches_beyond: bool,
  none_recovery_checked: bool,
  none_recovery_to_seq: u64,
  none_recovery_matches_saved: bool,
  ret_config_events: u64,
  ret_config_keep: u64,
  ret_config_verdict: Decision,
  ret_delete_checked: bool,
  ret_delete_enabled: bool,
  ret_snap_seq: u64,
  ret_events_delete_to: MaybeInt,
  seq_checked: bool,
  seq_input: u64,
  seq_next: MaybeInt,
  rev_stored: u64,
  rev_proposed: u64,
  rev_verdict: Decision,
  del_prev_id: u64,
  del_last_id: u64,
  del_unconfirmed: u64,
  del_id_issued: bool,
  del_pending1: bool,
  del_pending2: bool,
  del_confirm_prev_count: u64,
  del_confirm_after_count: u64,
  del_confirm_was_pending: bool,
  del_confirm_outcome: ConfirmOutcome,
  tick_checked: bool,
  tick_now: u64,
  tick_overdue_never_sent: bool,
  tick_overdue_sent10: bool,
  tick_overdue_sent11: bool,
  tick_selected_count: u64,
}

impl Observation {
  fn check_revision(&mut self, proposed: u64) {
    let stored = self.rev_stored;
    let accepted = DurableStateRevision::new(stored).accepts(DurableStateRevision::new(proposed));
    let mut coordinator = DurableStateCoordinator::new("entity-1".into());
    let (incarnation, request) = coordinator.begin_get();
    assert_eq!(
      coordinator.on_get_result(incarnation, request, Ok((None, stored))),
      DurableStateOutcome::Loaded { record: None, revision: stored }
    );
    let record = DurableStateRecord {
      persistence_id: "entity-1".into(),
      revision: proposed,
      payload: proposed.to_le_bytes().to_vec(),
      serializer_id: 1,
      manifest: "state".into(),
      tag: "v".into(),
      timestamp_millis: 100,
    };
    let prepared = match coordinator.prepare_upsert(record) {
      | Ok(_) => true,
      | Err(DurableStateError::RevisionConflict { .. }) => false,
      | Err(error) => panic!("unexpected upsert error for revision {proposed}: {error:?}"),
    };
    assert_eq!(prepared, accepted, "prepare_upsert at revision {proposed}");
    self.rev_proposed = proposed;
    self.rev_verdict = Decision::checked(accepted);
  }

  fn check_tick(&mut self, now: u64) {
    self.tick_checked = true;
    self.tick_now = now;
    self.tick_overdue_never_sent = POLICY.is_overdue(None, now);
    self.tick_overdue_sent10 = POLICY.is_overdue(Some(10), now);
    self.tick_overdue_sent11 = POLICY.is_overdue(Some(11), now);

    // A full recovery burst leaves the third message unsent. Keep it alongside
    // two live sends to exercise eligibility and the cap in the same tick.
    let mut delivery = AtLeastOnceDelivery::new(3, POLICY);
    for _ in 0..3 {
      delivery.deliver((), |id| id, 0).expect("record during recovery");
    }
    let recovered = delivery.complete_recovery(10);
    for sent in recovered.redeliveries {
      assert!(delivery.confirm_delivery(sent.delivery_id), "confirm recovered delivery {}", sent.delivery_id);
    }
    for time in [10, 11] {
      delivery.deliver((), |id| id, time).expect("live delivery").expect("sent");
    }
    let ids = delivery.unconfirmed_ids();
    let due = [self.tick_overdue_never_sent, self.tick_overdue_sent10, self.tick_overdue_sent11];
    assert_eq!(ids.len(), due.len(), "pending deliveries before tick {now}");
    let mut selected = Vec::new();
    for (id, overdue) in ids.into_iter().zip(due) {
      if overdue && POLICY.within_burst(selected.len() as u64) {
        selected.push(id);
      }
    }
    let tick = delivery.on_redeliver_tick(now);
    let sent: Vec<_> = tick.redeliveries.iter().map(|item| item.delivery_id).collect();
    assert_eq!(sent, selected, "redeliveries at tick {now}");
    self.tick_selected_count = sent.len() as u64;
  }
}

struct JudgmentDriver {
  obs: Observation,
  window: DeliveryWindow,
  delivery: AtLeastOnceDelivery<(), u64>,
}

impl JudgmentDriver {
  fn new() -> Self {
    let mut delivery = AtLeastOnceDelivery::new(2, POLICY);
    delivery.complete_recovery(0);
    Self { obs: Observation { rev_stored: 4, ..Observation::default() }, window: DeliveryWindow::new(2), delivery }
  }

  fn issue(&mut self) {
    self.obs.del_prev_id = self.window.last_delivery_id();
    self.window = self.window.deliver().expect("room in delivery window");
    let sent = self.delivery.deliver((), |id| id, 0).expect("delivery").expect("sent");
    assert_eq!(sent.delivery_id, self.window.last_delivery_id(), "issued delivery id");
    self.obs.del_last_id = sent.delivery_id;
    self.obs.del_id_issued = true;
    self.observe_window();
  }

  fn confirm(&mut self, id: u64) {
    self.obs.del_confirm_prev_count = self.window.unconfirmed();
    self.obs.del_confirm_was_pending = self.delivery.unconfirmed_ids().contains(&id);
    let confirmed = self.window.confirm(id, self.obs.del_confirm_was_pending);
    let applied = self.delivery.confirm_delivery(id);
    assert_eq!(applied, confirmed.is_some(), "confirmation of delivery {id}");
    self.window = confirmed.unwrap_or(self.window);
    self.obs.del_confirm_after_count = self.window.unconfirmed();
    self.obs.del_confirm_outcome = if applied { ConfirmOutcome::Applied } else { ConfirmOutcome::Ignored };
    self.observe_window();
  }

  fn observe_window(&mut self) {
    assert_eq!(self.delivery.window(), self.window, "delivery window");
    let ids = self.delivery.unconfirmed_ids();
    self.obs.del_unconfirmed = self.window.unconfirmed();
    self.obs.del_pending1 = ids.contains(&1);
    self.obs.del_pending2 = ids.contains(&2);
  }
}

impl ReplayDriver for JudgmentDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let obs = &mut self.obs;
    match step.action_taken() {
      | "Init" => *self = Self::new(),
      | "CheckSnapshotBounds" => {
        obs.snap_checked = true;
        obs.snap_seq = pick(step, "seq");
        obs.snap_ts = pick(step, "ts");
        obs.snap_matched = SnapshotSelectionCriteria::new(10, 200, 5, 100).matches(obs.snap_seq, obs.snap_ts);
      },
      | "CheckCustomRecovery" => {
        let to_seq = pick(step, "toSeq");
        let recovery =
          Recovery::Custom { from_snapshot: SnapshotSelectionCriteria::LATEST, to_sequence_nr: to_seq, replay_max: 2 };
        let criteria = recovery.snapshot_criteria();
        obs.recovery_checked = true;
        obs.recovery_to_seq = recovery.to_sequence_nr();
        obs.recovery_snap_max_seq = match criteria.max_sequence_nr() {
          | u64::MAX => SEQ_MAX,
          | n => n,
        };
        obs.recovery_matches_beyond = criteria.matches(to_seq + 1, 0);
      },
      | "CheckNoneRecovery" => {
        obs.none_recovery_checked = true;
        obs.none_recovery_to_seq = Recovery::None.to_sequence_nr();
        obs.none_recovery_matches_saved = Recovery::None.snapshot_criteria().matches(1, 0);
      },
      | "ConfigureRetention" => {
        obs.ret_config_events = pick(step, "events");
        obs.ret_config_keep = pick(step, "keep");
        let retention =
          RetentionCriteria::snapshot_every(obs.ret_config_events, obs.ret_config_keep, pick(step, "deleteEvents"));
        obs.ret_config_verdict = Decision::checked(retention.is_some());
      },
      | "EvaluateRetentionDeletion" => {
        obs.ret_delete_checked = true;
        obs.ret_delete_enabled = pick(step, "deleteEvents");
        obs.ret_snap_seq = pick(step, "snapSeq");
        let retention = RetentionCriteria::snapshot_every(3, 2, obs.ret_delete_enabled).expect("valid retention");
        obs.ret_events_delete_to = retention.events_to_delete(obs.ret_snap_seq, pick(step, "onlyOne")).into();
      },
      | "AdvanceSequenceNr" => {
        obs.seq_checked = true;
        obs.seq_input = pick(step, "current");
        let raw = if obs.seq_input == SEQ_MAX { u64::MAX } else { obs.seq_input };
        obs.seq_next = SequenceNr::new(raw).next().map(SequenceNr::value).into();
      },
      | "CheckRevisionWrite" => obs.check_revision(pick(step, "proposed")),
      | "IssueDelivery" => self.issue(),
      | "ConfirmDelivery" => self.confirm(pick(step, "id")),
      | "RunRedeliveryTick" => obs.check_tick(pick(step, "now")),
      | other => panic!("unknown judgment {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.obs.clone())
  }
}

impl Driver for JudgmentDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<JudgmentDriver> for Observation {
  fn from_driver(driver: &JudgmentDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "run via the persistence kernel Quint job"]
fn persistence_domain_judgments_replays_all_runs() {
  let runs = [
    ("snapshotBoundsTest", 7),
    ("recoveryBoundsTest", 3),
    ("retentionZeroRejectedTest", 4),
    ("retentionDeletionTest", 4),
    ("revisionAcceptanceTest", 5),
    ("sequenceNrAdvanceTest", 4),
    ("deliveryWindowAccountingTest", 6),
    ("redeliveryTimingTest", 4),
  ];
  replay_mbt(SPEC, &runs, JudgmentDriver::new);
}

#[test]
#[ignore = "run via the persistence kernel Quint job"]
fn persistence_domain_judgments_rejects_broken_runs() {
  let cases = [
    ("mutantSnapshotMatchesOutsideBoundTest", "step 2 CheckSnapshotBounds.snapMatched: expected true, got false"),
    (
      "mutantRecoveryIgnoresReplayBoundTest",
      "step 1 CheckCustomRecovery.recoveryMatchesBeyond: expected true, got false",
    ),
    (
      "mutantNoneRecoveryMatchesSnapshotTest",
      "step 1 CheckNoneRecovery.noneRecoveryMatchesSaved: expected true, got false",
    ),
    (
      "mutantRetentionAcceptsZeroTest",
      r#"step 2 ConfigureRetention.retConfigVerdict: expected {"tag":"Accepted"}, got {"tag":"Rejected"}"#,
    ),
    (
      "mutantRetentionDeletesBeyondSnapshotTest",
      r#"step 2 EvaluateRetentionDeletion.retEventsDeleteTo: expected {"tag":"SomeInt","value":13}, got {"tag":"SomeInt","value":12}"#,
    ),
    (
      "mutantRetentionDeletesWhenOffTest",
      r#"step 2 EvaluateRetentionDeletion.retEventsDeleteTo: expected {"tag":"SomeInt","value":6}, got {"tag":"NoneInt"}"#,
    ),
    (
      "mutantRevisionAcceptsStaleTest",
      r#"step 2 CheckRevisionWrite.revVerdict: expected {"tag":"Accepted"}, got {"tag":"Rejected"}"#,
    ),
    (
      "mutantSequenceNrWrapsAtMaxTest",
      r#"step 2 AdvanceSequenceNr.seqNext: expected {"tag":"SomeInt","value":0}, got {"tag":"NoneInt"}"#,
    ),
    ("mutantDeliveryIdSkipsOneTest", "step 2 IssueDelivery.delLastId: expected 3, got 2"),
    ("mutantDuplicateConfirmDecrementsTest", "step 4 ConfirmDelivery.delConfirmAfterCount: expected 0, got 1"),
    ("mutantRedeliverySendsEarlyTest", "step 1 RunRedeliveryTick.tickOverdueSent11: expected true, got false"),
    ("mutantRedeliveryExceedsBurstTest", "step 1 RunRedeliveryTick.tickSelectedCount: expected 3, got 2"),
  ];
  assert_rejects_run_mutants(SPEC, &cases, JudgmentDriver::new);
}

#[test]
fn every_observed_field_is_compared() {
  let observed = to_value(JudgmentDriver::new().observe_state().unwrap()).unwrap();
  assert_eq!(observed.as_object().unwrap().len(), 40);
}
