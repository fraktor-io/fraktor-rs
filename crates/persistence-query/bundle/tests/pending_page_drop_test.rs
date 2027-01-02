// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The end of a query whose page is still being read, when the drop of the read and that of the
//! plugin panic (#4157).
//!
//! The stream is the last owner of the plugin, and it drops both at once. A second panic while the
//! first one unwinds aborts the process. So every case runs in a child process of this binary, and so
//! does the replay of the model.

mod pending_page_drop {
  mod replay;
  mod stage;

  pub(crate) use stage::{in_a_child_process, Plugin, Stage};
}

use fraktor_persistence_query::{
  CurrentPersistenceIdsQuery, DurableStateStoreQuery, EventsByPersistenceIdQuery, EventsByTagQuery, Offset,
  PersistenceId, PersistenceIdsQuery, PortReadJournal,
};
use fraktor_stream_kernel::kernel::dsl::Source;
use pending_page_drop::{in_a_child_process, Plugin, Stage};

/// Cancels the query that `query` makes, while the plugin reads its first page. The stream alone keeps the
/// plugin then.
fn cancelled_during_a_read<T: Send + 'static>(name: &str, query: fn(&PortReadJournal<Plugin>) -> Source<T>) {
  in_a_child_process(name, || {
    let mut stage = Stage::new();
    stage.open(query);
    stage.demand();
    stage.release();
    assert_eq!(stage.seen().plugins_dropped, 0, "the stream keeps the plugin");
    stage.cancel();
    let seen = stage.seen();
    assert_eq!((seen.reads_dropped, seen.plugins_dropped), (1, 1), "the read and the plugin go once");
  });
}

fn a_name() -> PersistenceId {
  PersistenceId::new("a").expect("a name")
}

#[test]
fn events_of_an_entity() {
  cancelled_during_a_read("events_of_an_entity", |journal| journal.events_by_persistence_id(a_name(), 0, 9));
}

#[test]
fn events_with_a_tag() {
  cancelled_during_a_read("events_with_a_tag", |journal| journal.events_by_tag("red".into(), Offset::NoOffset));
}

#[test]
fn changes_of_durable_states() {
  cancelled_during_a_read("changes_of_durable_states", |journal| journal.changes("red", Offset::NoOffset));
}

#[test]
fn names_that_are_stored() {
  cancelled_during_a_read("names_that_are_stored", CurrentPersistenceIdsQuery::current_persistence_ids);
}

#[test]
fn names_that_follow() {
  cancelled_during_a_read("names_that_follow", PersistenceIdsQuery::persistence_ids);
}
