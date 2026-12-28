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

//! What an aggregate stores, and what its callbacks see of it.

use std::{
  future::{ready, Ready},
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::behavior::{Behaviors, SupervisorStrategy};
use fraktor_persistence_port::durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort};
use fraktor_persistence_typed_domain::PersistenceMode;
use fraktor_persistence_typed_kernel::{
  state::{DurableStateStoreError, StateSourcedEffectorConfig},
  EffectorError,
};

use super::{
  account::{delete, note, read, run, store, Fixture, BACKOFF},
  held_store::{value_of, AsText, Total},
};
use crate::effector::run_until_idle;

#[test]
fn the_state_changes_only_after_the_store_has_confirmed_it() {
  let fixture = Fixture::new();
  let actor = fixture.spawn_ready(fixture.config("a").with_tag("blue").with_clock(|| 7));
  fixture.send(&actor, store(5));
  fixture.send(&actor, read());
  assert!(fixture.log.take().is_empty(), "the command waits for the write");
  fixture.answer();
  assert_eq!(fixture.log.take(), ["stored 5 at 1", "read 5"]);

  let (record, revision) = fixture.store.stored("a");
  let record = record.expect("a record");
  assert_eq!((value_of(&record), record.revision, revision), (5, 1, 1));
  assert_eq!((record.persistence_id.as_str(), record.tag.as_str(), record.timestamp_millis), ("a", "blue", 7));

  fixture.send(&actor, delete());
  fixture.answer();
  assert_eq!(fixture.log.take(), ["deleted to 0 at 2"]);
  assert_eq!(fixture.store.stored("a"), (None, 2));
}

#[test]
fn a_new_incarnation_starts_with_the_stored_state() {
  let fixture = Fixture::new();
  let first = fixture.spawn_ready(fixture.config("a"));
  fixture.send(&first, store(5));
  fixture.answer();
  fixture.kit.stop(&first);
  fixture.log.take();
  let second = fixture.spawn(fixture.config("a"));
  fixture.answer();
  fixture.send(&second, store(6));
  fixture.answer();
  assert_eq!(fixture.log.take(), ["RecoveryCompleted sees 5", "ready with 5", "stored 6 at 2"]);
}

#[test]
fn every_mode_behaves_the_same_and_only_one_uses_the_store() {
  let follow = |mode| {
    let fixture = Fixture::new();
    let start = || {
      let actor = fixture.spawn(fixture.config("a").with_mode(mode));
      if mode == PersistenceMode::Persisted {
        fixture.answer();
      }
      actor
    };
    let write = |actor: &_, command| {
      fixture.send(actor, command);
      if mode == PersistenceMode::Persisted {
        fixture.answer();
      }
    };
    let actor = start();
    write(&actor, store(5));
    write(&actor, delete());
    write(&actor, store(6));
    fixture.send(&actor, read());
    fixture.kit.stop(&actor);
    let first = fixture.log.take();
    start();
    (first, fixture.log.take(), fixture.store.stored("a").1)
  };
  let (persisted, recovered, revision) = follow(PersistenceMode::Persisted);
  assert_eq!(
    persisted,
    [
      "RecoveryCompleted sees 0",
      "ready with 0",
      "stored 5 at 1",
      "deleted to 0 at 2",
      "stored 6 at 3",
      "read 6",
      "PostStop sees 6",
    ]
  );
  assert_eq!((recovered, revision), (vec!["RecoveryCompleted sees 6".into(), "ready with 6".into()], 3));
  let ephemeral = vec!["RecoveryCompleted sees 6".into(), "ready with 6".into()];
  assert_eq!(follow(PersistenceMode::Ephemeral), (persisted.clone(), ephemeral, 0));
  let deferred = vec!["RecoveryCompleted sees 0".into(), "ready with 0".into()];
  assert_eq!(follow(PersistenceMode::Deferred), (persisted, deferred, 0));
}

#[test]
fn a_handle_is_ready_only_in_its_own_aggregate_and_without_an_open_write() {
  let fixture = Fixture::new();
  let actor = fixture.spawn_ready(fixture.config("a"));
  let kept = Arc::new(Mutex::new(None));
  let slot = kept.clone();
  fixture.send(
    &actor,
    run(move |ctx, account| {
      *slot.lock().unwrap() = Some(account.clone());
      let next = account.store(ctx, 1)?;
      let second = account.store(ctx, 2).expect_err("a write is open");
      account.log.note(second.to_string());
      account.log.note(format!("{} at {}", account.total(ctx)?, account.effector.last_revision()));
      Ok(next)
    }),
  );
  let not_ready = EffectorError::NotReady.to_string();
  assert_eq!(fixture.log.take(), [not_ready.as_str(), "0 at 1"]);
  fixture.answer();
  fixture.log.take();

  let account = kept.lock().unwrap().take().expect("the account");
  let other = fixture.spawn_ready(fixture.config("b"));
  let stolen = account.clone();
  fixture.send(
    &other,
    run(move |ctx, own| {
      own.log.note(stolen.total(ctx).unwrap_err().to_string());
      own.log.note(stolen.store(ctx, 9).expect_err("another actor").to_string());
      own.log.note(stolen.delete(ctx).expect_err("another actor").to_string());
      Ok(Behaviors::same())
    }),
  );
  assert_eq!(fixture.log.take(), vec![not_ready; 3]);
  fixture.kit.stop(&actor);
  assert_eq!(account.effector.last_revision(), 0);
}

#[test]
fn a_callback_that_reads_the_state_twice_finds_it_lent() {
  let fixture = Fixture::new();
  let actor = fixture.spawn_ready(fixture.config("a"));
  fixture.send(
    &actor,
    run(|ctx, account| {
      let nested = account.effector.with_state(ctx, |_| account.total(ctx))?;
      account.log.note(nested.unwrap_err().to_string());
      account.log.note(account.total(ctx)?.to_string());
      Ok(Behaviors::same())
    }),
  );
  assert_eq!(fixture.log.take(), [EffectorError::NotReady.to_string().as_str(), "0"]);
}

#[test]
fn a_panic_gives_the_lent_state_back() {
  let fixture = Fixture::new();
  let behavior =
    Behaviors::supervise(fixture.behavior(fixture.config("a"))).on_failure_any(SupervisorStrategy::resume());
  let actor = fixture.kit.spawn(behavior);
  run_until_idle(&fixture.kit);
  fixture.answer();
  fixture.log.take();
  fixture.send(&actor, run(|ctx, account| account.effector.with_state(ctx, |_| panic!("a broken reader"))?));
  fixture.send(&actor, read());
  assert_eq!(fixture.log.take(), ["read 0"]);
}

#[test]
fn a_lost_write_race_reloads_the_state_and_keeps_the_commands() {
  let fixture = Fixture::new();
  let actor = fixture.spawn_ready(fixture.restarting("a"));
  fixture.send(&actor, store(5));
  fixture.send(&actor, read());
  fixture.store.conflict(8);
  run_until_idle(&fixture.kit);
  assert_eq!(fixture.log.take(), ["PreRestart sees 0"]);
  fixture.time_passes(BACKOFF);
  fixture.answer();
  assert_eq!(fixture.log.take(), ["RecoveryCompleted sees 8", "ready with 8", "read 8"]);
}

#[test]
fn a_failed_write_stops_an_aggregate_without_a_supervisor() {
  let fixture = Fixture::new();
  let actor = fixture.spawn_watched(fixture.behavior(fixture.config("a")));
  fixture.answer();
  fixture.log.take();
  fixture.send(&actor, store(5));
  fixture.fail();
  assert!(fixture.has_stopped(&actor));
  assert_eq!(
    fixture.log.take(),
    ["PostStop sees 0", "failed: Failed to persist state with sequence number [1] for persistenceId [a]"]
  );
}

#[test]
fn a_store_error_says_what_failed() {
  let cause = ActorError::message("disk");
  let write = DurableStateStoreError::persist("a", 3, true, cause.clone());
  assert_eq!((write.persistence_id(), write.revision(), write.is_revision_conflict()), ("a", Some(3), true));
  assert_eq!(write.cause().to_string(), cause.to_string());
  assert_eq!(write.message(), "Failed to persist state with sequence number [3] for persistenceId [a]");
  assert_eq!(write.to_string(), write.message());
  let recovery = DurableStateStoreError::recovery("a", cause);
  assert_eq!(recovery.message(), "Exception during recovery. PersistenceId [a]. disk");
  assert_eq!((recovery.revision(), recovery.is_revision_conflict()), (None, false));
}

/// A store whose last revision is used up.
struct Exhausted;

impl DurableStateStorePort for Exhausted {
  type DeleteFuture<'a> = Ready<Result<(), DurableStateError>>;
  type GetFuture<'a> = Ready<Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = Ready<Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, _: &'a str) -> Self::GetFuture<'a> {
    ready(Ok((None, u64::MAX)))
  }

  fn upsert_object(&self, _: DurableStateRecord) -> Self::UpsertFuture<'_> {
    ready(Err(DurableStateError::Rejected("called".into())))
  }

  fn delete_object<'a>(&'a self, _: &'a str, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Err(DurableStateError::Rejected("called".into())))
  }
}

#[test]
fn no_write_follows_the_last_revision() {
  let fixture = Fixture::new();
  let actor = fixture.spawn(StateSourcedEffectorConfig::new("a", || Total::new(0), Arc::new(Exhausted), AsText));
  fixture.log.take();
  fixture.send(
    &actor,
    run(|ctx, account| {
      let error = account.store(ctx, 1).expect_err("no revision is left");
      account.log.note(error.is::<DurableStateStoreError>().to_string());
      Ok(Behaviors::same())
    }),
  );
  fixture.send(&actor, note("goes on"));
  assert_eq!(fixture.log.take(), ["true", "goes on"]);
}

#[test]
#[should_panic(expected = "persistenceId must not be empty")]
fn an_empty_persistence_id_is_refused() {
  drop(StateSourcedEffectorConfig::new(" ", || Total::new(0), Arc::new(Exhausted), AsText));
}
