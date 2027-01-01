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

use super::{PersistRefusal, Recovery, SequenceNr, SnapshotSelectionCriteria};
use crate::effector::EventsourcedMode;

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
fn events_get_numbers_only_after_the_recovery() {
  for mode in [
    EventsourcedMode::WaitingRecoveryPermit,
    EventsourcedMode::RecoveryStarted,
    EventsourcedMode::Recovering,
    EventsourcedMode::Stopped,
  ] {
    for (sequence_nr, count) in [(0, 0), (0, 1), (u64::MAX, 0), (u64::MAX, 1)] {
      assert_eq!(mode.last_sequence_nr_of(sequence_nr, count), Err(PersistRefusal::DuringReplay));
    }
  }
}

#[test]
fn the_last_event_gets_at_most_the_highest_number() {
  for mode in [EventsourcedMode::ProcessingCommands, EventsourcedMode::PersistingEvents] {
    for (sequence_nr, count, last) in
      [(0, 0, 0), (0, 1, 1), (7, 3, 10), (u64::MAX, 0, u64::MAX), (u64::MAX - 1, 1, u64::MAX)]
    {
      assert_eq!(mode.last_sequence_nr_of(sequence_nr, count), Ok(last));
    }
    for (sequence_nr, count) in [(u64::MAX, 1), (u64::MAX - 1, 2), (u64::MAX, usize::MAX)] {
      assert_eq!(mode.last_sequence_nr_of(sequence_nr, count), Err(PersistRefusal::SequenceNrOverflow));
    }
  }
}
