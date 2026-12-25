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

use super::{Recovery, RetentionCriteria, SequenceNr, SnapshotSelectionCriteria};

#[test]
fn sequence_nr_successor_is_strictly_greater_until_the_maximum() {
  assert_eq!(SequenceNr::ZERO.value(), 0);
  assert_eq!(SequenceNr::ZERO.next(), Some(SequenceNr::new(1)));
  assert!(SequenceNr::new(41) < SequenceNr::new(41).next().expect("successor"));
  assert_eq!(SequenceNr::new(u64::MAX).next(), None);
}

#[test]
fn criteria_match_only_within_every_inclusive_bound() {
  let criteria = SnapshotSelectionCriteria::new(10, 200, 5, 100);
  assert_eq!(criteria.max_sequence_nr(), 10);
  assert_eq!(criteria.max_timestamp(), 200);
  assert_eq!(criteria.min_sequence_nr(), 5);
  assert_eq!(criteria.min_timestamp(), 100);
  assert!(criteria.matches(5, 100) && criteria.matches(10, 200));
  for (sequence_nr, timestamp) in [(11, 150), (4, 150), (7, 201), (7, 99)] {
    assert!(!criteria.matches(sequence_nr, timestamp));
  }
  assert!(SnapshotSelectionCriteria::LATEST.matches(u64::MAX, u64::MAX));
  assert!(!SnapshotSelectionCriteria::NONE.matches(1, 0));
}

#[test]
fn limit_lowers_only_a_higher_sequence_upper_bound() {
  let criteria = SnapshotSelectionCriteria::new(10, 200, 0, 0);
  assert_eq!(criteria.limit(7), SnapshotSelectionCriteria::new(7, 200, 0, 0));
  assert_eq!(criteria.limit(10), criteria);
  assert_eq!(criteria.limit(12), criteria);
}

#[test]
fn default_recovery_is_unbounded_and_none_recovery_replays_nothing() {
  assert_eq!(Recovery::Default.snapshot_criteria(), SnapshotSelectionCriteria::LATEST);
  assert_eq!(Recovery::Default.to_sequence_nr(), u64::MAX);
  assert_eq!(Recovery::Default.replay_max(), u64::MAX);
  assert_eq!(Recovery::None.from_snapshot(), SnapshotSelectionCriteria::NONE);
  assert_eq!(Recovery::None.to_sequence_nr(), 0);
  assert!(!Recovery::None.snapshot_criteria().matches(1, 0));
}

#[test]
fn custom_recovery_limits_the_snapshot_to_the_replay_bound() {
  let recovery =
    Recovery::Custom { from_snapshot: SnapshotSelectionCriteria::LATEST, to_sequence_nr: 3, replay_max: 2 };
  assert_eq!(recovery.replay_max(), 2);
  assert!(recovery.snapshot_criteria().matches(3, 0));
  assert!(!recovery.snapshot_criteria().matches(4, 0));
}

#[test]
fn snapshot_every_rejects_zero_counts_and_snapshots_at_multiples() {
  assert_eq!(RetentionCriteria::snapshot_every(0, 2, false), None);
  assert_eq!(RetentionCriteria::snapshot_every(3, 0, true), None);
  assert_eq!(
    RetentionCriteria::snapshot_every(3, 2, true),
    Some(RetentionCriteria::SnapshotEvery {
      number_of_events: 3,
      keep_n_snapshots: 2,
      delete_events_on_snapshot: true
    })
  );
  let retention = RetentionCriteria::snapshot_every(3, 2, false).expect("valid");
  assert!(!retention.snapshot_when(2) && retention.snapshot_when(3) && retention.snapshot_when(6));
  assert!(!RetentionCriteria::Disabled.snapshot_when(3));
  let zero =
    RetentionCriteria::SnapshotEvery { number_of_events: 0, keep_n_snapshots: 1, delete_events_on_snapshot: true };
  assert!(!zero.snapshot_when(0));
  assert!(!zero.snapshot_after_recovery(0));
  assert!(!RetentionCriteria::Disabled.snapshot_after_recovery(10));
  assert!(!retention.snapshot_after_recovery(2));
  assert!(retention.snapshot_after_recovery(3));
  assert!(retention.snapshot_after_recovery(5));
}

#[test]
fn events_are_deleted_only_on_request_and_never_beyond_the_snapshot() {
  let keep = RetentionCriteria::snapshot_every(3, 2, false).expect("valid");
  assert_eq!(keep.delete_upper_sequence_nr(12), 6);
  assert_eq!(keep.delete_upper_sequence_nr(5), 0);
  assert_eq!(keep.events_to_delete(12, false), None);
  let delete = RetentionCriteria::snapshot_every(3, 2, true).expect("valid");
  assert_eq!(delete.events_to_delete(12, false), Some(6));
  assert_eq!(delete.events_to_delete(12, true), Some(12));
  assert_eq!(RetentionCriteria::Disabled.events_to_delete(12, true), None);
  let huge = RetentionCriteria::snapshot_every(u64::MAX, u64::MAX, true).expect("valid");
  assert_eq!(huge.events_to_delete(u64::MAX, false), Some(0));
}
