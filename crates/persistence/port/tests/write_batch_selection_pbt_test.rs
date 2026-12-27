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

//! Property tests for `JournalWriteBatch` and `SnapshotSelection` over deterministic case grids.

use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, JournalWriteBatch},
  snapshot::SnapshotSelection,
};

const IDS: [&str; 3] = ["a", "b", "pid-1"];
const EDGES: [u64; 6] = [0, 1, 2, 7, u64::MAX - 1, u64::MAX];

fn record(persistence_id: &str, sequence_nr: u64) -> JournalRecord {
  JournalRecord {
    persistence_id: persistence_id.into(),
    sequence_nr,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: Default::default(),
    adapter_manifest: Default::default(),
    writer_uuid: Default::default(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

/// Every batch of up to three records drawn from `IDS` x `EDGES`, in order.
fn batches() -> Vec<Vec<(&'static str, u64)>> {
  let cells: Vec<(&str, u64)> = IDS.iter().flat_map(|id| EDGES.iter().map(move |nr| (*id, *nr))).collect();
  let mut out = vec![Vec::new()];
  for first in &cells {
    out.push(vec![*first]);
    for second in &cells {
      out.push(vec![*first, *second]);
      for third in cells.iter().step_by(5) {
        out.push(vec![*first, *second, *third]);
      }
    }
  }
  out
}

#[test]
fn write_batch_accepts_only_records_of_its_own_persistence_id() {
  for owner in IDS {
    for cells in batches() {
      let records: Vec<JournalRecord> = cells.iter().map(|(id, nr)| record(id, *nr)).collect();
      let expected_ok = cells.iter().all(|(id, _)| *id == owner);
      match JournalWriteBatch::new(owner.into(), records.clone()) {
        | Ok(batch) => {
          assert!(expected_ok, "accepted a foreign record for {owner}: {cells:?}");
          assert_eq!(batch.persistence_id(), owner);
          assert_eq!(batch.records(), records.as_slice(), "records keep their order");
          assert_eq!(batch.len(), cells.len());
          assert_eq!(batch.is_empty(), cells.is_empty());
          assert_eq!(batch.into_records(), records, "consumed records keep their order and content");
        },
        | Err(error) => {
          assert!(!expected_ok, "rejected an own batch for {owner}: {cells:?}");
          assert!(matches!(error, JournalError::Rejected(_)), "mismatch is a rejection, got {error:?}");
        },
      }
    }
  }
}

#[test]
fn write_batch_sequence_bounds_are_min_and_max_of_its_records() {
  for cells in batches() {
    let owner = "pid-1";
    let numbers: Vec<u64> = cells.iter().map(|(_, nr)| *nr).collect();
    let records = numbers.iter().map(|nr| record(owner, *nr)).collect();
    let batch = JournalWriteBatch::new(owner.into(), records).expect("single owner");
    assert_eq!(batch.lowest_sequence_nr(), numbers.iter().copied().min(), "lowest of {numbers:?}");
    assert_eq!(batch.highest_sequence_nr(), numbers.iter().copied().max(), "highest of {numbers:?}");
  }
}

#[test]
fn snapshot_selection_matches_exactly_its_inclusive_bounds() {
  for min_nr in EDGES {
    for max_nr in EDGES {
      for min_ts in [0, 2, u64::MAX] {
        for max_ts in [0, 2, u64::MAX] {
          let selection = SnapshotSelection {
            min_sequence_nr: min_nr,
            max_sequence_nr: max_nr,
            min_timestamp_millis: min_ts,
            max_timestamp_millis: max_ts,
          };
          for nr in EDGES {
            for ts in [0, 1, 2, 3, u64::MAX] {
              let inside = (min_nr..=max_nr).contains(&nr) && (min_ts..=max_ts).contains(&ts);
              assert_eq!(selection.matches(nr, ts), inside, "{selection:?} at ({nr}, {ts})");
            }
          }
        }
      }
    }
  }
}

#[test]
fn latest_matches_every_snapshot_and_none_matches_no_snapshot() {
  for nr in EDGES {
    for ts in EDGES {
      assert!(SnapshotSelection::latest().matches(nr, ts), "latest at ({nr}, {ts})");
      assert!(!SnapshotSelection::none().matches(nr, ts), "none at ({nr}, {ts})");
    }
  }
}
