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

use super::RetentionCriteria;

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
