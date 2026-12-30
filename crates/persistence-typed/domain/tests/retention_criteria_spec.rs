// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `RetentionCriteriaSpec.scala:24-82`.

use fraktor_persistence_typed_domain::event_sourcing::RetentionCriteria;

/// Takes the counts as Pekko does, which are signed. A negative count has no `u64`, so a caller cannot
/// even pass it to [`RetentionCriteria::snapshot_every`].
fn snapshot_every(number_of_events: i32, keep_n_snapshots: i32) -> Option<RetentionCriteria> {
  let (events, keep) = (u64::try_from(number_of_events).ok()?, u64::try_from(keep_n_snapshots).ok()?);
  RetentionCriteria::snapshot_every(events, keep, false)
}

/// `RetentionCriteriaSpec.scala:28-37`.
#[test]
fn snapshot_when_the_sequence_nr_matches_number_of_events() {
  let criteria = snapshot_every(3, 2).expect("valid criteria");
  let expected = [(1, false), (2, false), (3, true), (4, false), (6, true), (21, true), (31, false)];
  for (sequence_nr, snapshot) in expected {
    assert_eq!(criteria.snapshot_when(sequence_nr), snapshot, "sequence_nr={sequence_nr}");
  }
}

/// `RetentionCriteriaSpec.scala:39-60`.
#[test]
fn have_valid_sequence_nr_range_based_on_keep_n_snapshots() {
  let criteria = snapshot_every(3, 2).expect("valid criteria");
  let expected =
    [(1, 0), (3, 0), (4, 0), (6, 0), (7, 1), (9, 3), (10, 4), (12, 6), (13, 7), (15, 9), (18, 12), (20, 14)];
  for (sequence_nr, upper) in expected {
    assert_eq!(criteria.delete_upper_sequence_nr(sequence_nr), upper, "sequence_nr={sequence_nr}");
  }
}

/// `RetentionCriteriaSpec.scala:62-70`.
#[test]
fn require_keep_n_snapshots_of_at_least_1() {
  assert!(snapshot_every(100, 1).is_some());
  assert_eq!(snapshot_every(100, 0), None);
  assert_eq!(snapshot_every(100, -1), None);
}

/// `RetentionCriteriaSpec.scala:72-80`. The original refuses 0 and -1 for both counts at once, which
/// the check of `keep_n_snapshots` alone would pass, so 0 also comes with a valid second count.
#[test]
fn require_number_of_events_of_at_least_1() {
  assert!(snapshot_every(1, 2).is_some());
  assert_eq!(snapshot_every(0, 0), None);
  assert_eq!(snapshot_every(0, 2), None);
  assert_eq!(snapshot_every(-1, -1), None);
}
