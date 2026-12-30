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

//! `EventsByPersistenceIdSpec.scala:42-235`.

use std::time::Duration;

use fraktor_persistence_query::{
  CurrentEventsByPersistenceIdQuery, EventEnvelope, EventsByPersistenceIdQuery, EventsByTagQuery,
};
use fraktor_stream_kernel::kernel::dsl::Source;
use fraktor_stream_testkit::testkit::TestSubscriber;

use crate::query_fixture::{events, expect_no_message, id, Fixture};

const SHORT: Duration = Duration::from_millis(100);

/// `EventsByPersistenceIdSpec.scala:47-56`.
fn setup(persistence_id: &str) -> Fixture {
  let fixture = Fixture::new("EventsByPersistenceId");
  for sequence_nr in 1..=3 {
    fixture.persist(persistence_id, sequence_nr, &format!("{persistence_id}-{sequence_nr}"));
  }
  fixture
}

/// `EventsByPersistenceIdSpec.scala:58-60`. The actor of the original has started and has persisted nothing.
fn setup_empty() -> Fixture {
  Fixture::new("EmptyPersistenceId")
}

fn current(fixture: &Fixture, persistence_id: &str, from: u64, to: u64) -> Source<EventEnvelope> {
  fixture.queries.current_events_by_persistence_id(id(persistence_id), from, to)
}

fn live(fixture: &Fixture, persistence_id: &str, to: u64) -> Source<EventEnvelope> {
  fixture.queries.events_by_persistence_id(id(persistence_id), 0, to)
}

fn expect_events(probe: &TestSubscriber<String>, expected: &[&str]) {
  probe.expect_next_n_elements(expected.iter().map(|event| (*event).to_owned()));
}

fn expect_empty(fixture: &Fixture, persistence_id: &str, from: u64, to: u64) {
  fixture.run(events(current(fixture, persistence_id, from, to))).request(1).expect_complete();
}

/// `EventsByPersistenceIdSpec.scala:64-66`. The type of the journal answers the question when this compiles.
#[test]
fn implement_standard_events_by_tag_query() {
  fn standard(_: &impl EventsByTagQuery) {}
  standard(&setup_empty().queries);
}

/// `EventsByPersistenceIdSpec.scala:68-81`.
#[test]
fn find_existing_events() {
  let fixture = setup("a");
  let probe = fixture.run(events(current(&fixture, "a", 0, u64::MAX)));
  probe.request(2);
  expect_events(&probe, &["a-1", "a-2"]);
  expect_no_message(&probe, Duration::from_millis(500));
  probe.request(2);
  expect_events(&probe, &["a-3"]);
  probe.expect_complete();
}

/// `EventsByPersistenceIdSpec.scala:83-87`.
#[test]
fn find_existing_events_up_to_a_sequence_number() {
  let fixture = setup("b");
  let probe = fixture.run(events(current(&fixture, "b", 0, 2)));
  probe.request(5);
  expect_events(&probe, &["b-1", "b-2"]);
  probe.expect_complete();
}

/// `EventsByPersistenceIdSpec.scala:89-99`.
#[test]
fn not_see_new_events_after_demand_request() {
  let fixture = setup("f");
  let probe = fixture.run(events(current(&fixture, "f", 0, u64::MAX)));
  probe.request(2);
  expect_events(&probe, &["f-1", "f-2"]);
  expect_no_message(&probe, SHORT);

  fixture.persist("f", 4, "f-4");

  expect_no_message(&probe, SHORT);
  probe.request(5);
  expect_events(&probe, &["f-3"]);
  probe.expect_complete();
}

/// `EventsByPersistenceIdSpec.scala:101-109`.
#[test]
fn return_empty_stream_for_cleaned_journal_from_0_to_max_long() {
  let fixture = setup("g1");
  fixture.delete("g1", 3);
  expect_empty(&fixture, "g1", 0, u64::MAX);
}

/// `EventsByPersistenceIdSpec.scala:111-119`.
#[test]
fn return_empty_stream_for_cleaned_journal_from_0_to_0() {
  let fixture = setup("g2");
  fixture.delete("g2", 3);
  expect_empty(&fixture, "g2", 0, 0);
}

/// `EventsByPersistenceIdSpec.scala:121-129`.
#[test]
fn return_remaining_values_after_partial_journal_cleanup() {
  let fixture = setup("h");
  fixture.delete("h", 2);
  let probe = fixture.run(events(current(&fixture, "h", 0, u64::MAX)));
  probe.request(1);
  expect_events(&probe, &["h-3"]);
  probe.expect_complete();
}

/// `EventsByPersistenceIdSpec.scala:131-136`.
#[test]
fn return_empty_stream_for_empty_journal() {
  expect_empty(&setup_empty(), "i", 0, u64::MAX);
}

/// `EventsByPersistenceIdSpec.scala:138-143`.
#[test]
fn return_empty_stream_for_journal_from_0_to_0() {
  expect_empty(&setup("k1"), "k1", 0, 0);
}

/// `EventsByPersistenceIdSpec.scala:145-150`.
#[test]
fn return_empty_stream_for_empty_journal_from_0_to_0() {
  expect_empty(&setup_empty(), "k2", 0, 0);
}

/// `EventsByPersistenceIdSpec.scala:152-157`.
#[test]
fn return_empty_stream_for_journal_from_seq_no_greater_than_highest_seq_no() {
  expect_empty(&setup("l"), "l", 4, 3);
}

/// `EventsByPersistenceIdSpec.scala:159-170`.
#[test]
fn include_timestamp_in_event_envelope() {
  let fixture = setup("m");
  let probe = fixture.run(current(&fixture, "m", 0, u64::MAX));
  probe.request(5);
  for _ in 0..3 {
    assert!(probe.expect_next_pf(|envelope| Some(envelope.timestamp_millis)) > 0);
  }
  probe.expect_complete();
}

/// `EventsByPersistenceIdSpec.scala:175-184`.
#[test]
fn live_find_new_events() {
  let fixture = setup("c");
  let probe = fixture.run(events(live(&fixture, "c", u64::MAX)));
  probe.request(5);
  expect_events(&probe, &["c-1", "c-2", "c-3"]);

  fixture.persist("c", 4, "c-4");

  expect_events(&probe, &["c-4"]);
  probe.cancel();
}

/// `EventsByPersistenceIdSpec.scala:186-195`.
#[test]
fn live_find_new_events_up_to_a_sequence_number() {
  let fixture = setup("d");
  let probe = fixture.run(events(live(&fixture, "d", 4)));
  probe.request(5);
  expect_events(&probe, &["d-1", "d-2", "d-3"]);

  fixture.persist("d", 4, "d-4");

  expect_events(&probe, &["d-4"]);
  probe.expect_complete();
}

/// `EventsByPersistenceIdSpec.scala:197-207`.
#[test]
fn live_find_new_events_after_demand_request() {
  let fixture = setup("e");
  let probe = fixture.run(events(live(&fixture, "e", u64::MAX)));
  probe.request(2);
  expect_events(&probe, &["e-1", "e-2"]);
  expect_no_message(&probe, SHORT);

  fixture.persist("e", 4, "e-4");

  expect_no_message(&probe, SHORT);
  probe.request(5);
  expect_events(&probe, &["e-3", "e-4"]);
  probe.cancel();
}

/// `EventsByPersistenceIdSpec.scala:209-219`.
#[test]
fn live_include_timestamp_in_event_envelope() {
  let fixture = setup("n");
  let probe = fixture.run(live(&fixture, "n", u64::MAX));
  probe.request(5);
  for _ in 0..2 {
    assert!(probe.expect_next_pf(|envelope| Some(envelope.timestamp_millis)) > 0);
  }
  probe.cancel();
}

/// `EventsByPersistenceIdSpec.scala:221-233`.
#[test]
fn live_not_complete_for_empty_persistence_id() {
  let fixture = setup_empty();
  let probe = fixture.run(events(live(&fixture, "o", u64::MAX)));
  probe.request(2);
  expect_no_message(&probe, Duration::from_millis(200));

  fixture.persist("o", 1, "o-1");

  probe.cancel();
}
