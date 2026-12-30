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

//! `AllPersistenceIdsSpec.scala:39-90`.

use fraktor_persistence_query::{CurrentPersistenceIdsQuery, PersistenceId, PersistenceIdsQuery};
use fraktor_stream_testkit::testkit::TestSubscriber;

use crate::query_fixture::{id, Fixture};

fn expect_next_unordered(probe: &TestSubscriber<PersistenceId>, mut expected: Vec<PersistenceId>) {
  let mut received = probe.expect_next_n(expected.len());
  received.sort();
  expected.sort();
  assert_eq!(received, expected);
}

fn names<const N: usize>(names: [&str; N]) -> Vec<PersistenceId> {
  names.map(id).into()
}

/// `AllPersistenceIdsSpec.scala:46-48`. The type of the journal answers the question when this compiles.
#[test]
fn implement_standard_all_persistence_ids_query() {
  fn standard(_: &impl PersistenceIdsQuery) {}
  standard(&Fixture::new("StandardPersistenceIds").queries);
}

/// `AllPersistenceIdsSpec.scala:50-63`.
#[test]
fn find_existing_persistence_ids() {
  let fixture = Fixture::new("CurrentPersistenceIds");
  for (name, event) in [("a", "a1"), ("b", "b1"), ("c", "c1")] {
    fixture.persist(name, 1, event);
  }
  let probe = fixture.run(fixture.queries.current_persistence_ids());
  probe.request(5);
  expect_next_unordered(&probe, names(["a", "b", "c"]));
  probe.expect_complete();
}

/// `AllPersistenceIdsSpec.scala:65-87`. The original finds the first three names from the case before.
#[test]
fn find_new_persistence_ids() {
  let fixture = Fixture::new("LivePersistenceIds");
  for (name, event) in [("a", "a1"), ("b", "b1"), ("c", "c1"), ("d", "d1")] {
    fixture.persist(name, 1, event);
  }
  let probe = fixture.run(fixture.queries.persistence_ids());
  probe.request(5);
  expect_next_unordered(&probe, names(["a", "b", "c", "d"]));

  fixture.persist("e", 1, "e1");
  probe.expect_next(id("e"));

  let more: Vec<String> = (1..=100).map(|number| format!("f{number}")).collect();
  for name in &more {
    fixture.persist(name, 1, name);
  }
  probe.request(100);
  expect_next_unordered(&probe, more.iter().map(|name| id(name)).collect());
  probe.cancel();
}
