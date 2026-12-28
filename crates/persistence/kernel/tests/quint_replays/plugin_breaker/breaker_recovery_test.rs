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

//! What an outage of the storage looks like to a persistent actor, and how it ends (#2673).
//!
//! Pekko v2.0.0: `persistence/reference.conf:129-133,190-194`,
//! `journal/AsyncWriteJournal.scala:219,258,349,428`, `snapshot/SnapshotStore.scala:55,68,83,88,109`,
//! `pattern/CircuitBreaker.scala:911-1069`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::pattern::circuit_breaker::config::CircuitBreakerSettings;

use super::{
  breaker_world::{Answer, BreakerWorld, Operation, Plugin, Seen},
  scripted_plugin::Script,
};

const JOURNAL: [Operation; 4] =
  [Operation::JournalWrite, Operation::JournalReplay, Operation::JournalBatchedReplay, Operation::JournalDelete];
const SNAPSHOT_STORE: [Operation; 4] =
  [Operation::SnapshotLoad, Operation::SnapshotSave, Operation::SnapshotDelete, Operation::SnapshotDeleteMany];
const SUCCEEDED: Seen = Seen { reached: 1, answer: Answer::Succeeded };
const FAILED: Seen = Seen { reached: 1, answer: Answer::CallFailed };

const fn refused(seconds: u64) -> Seen {
  Seen { reached: 0, answer: Answer::FailedFast(seconds) }
}

/// Opens the breaker of `plugin` with `max_failures` calls, and sees each operation refused.
fn opened(plugin: Plugin, operations: &[Operation], max_failures: usize, reset_timeout: u64) -> BreakerWorld {
  let mut world = BreakerWorld::new(plugin);
  world.fail_in_a_row(operations[0], max_failures);
  for operation in operations {
    assert_eq!(world.call(*operation, Script::Succeed), refused(reset_timeout), "{operation:?}");
  }
  world
}

#[test]
fn a_journal_refuses_every_call_after_ten_failures_and_recovers_with_any_of_them() {
  for probe in JOURNAL {
    let mut world = opened(Plugin::Journal, &JOURNAL, 10, 30);
    world.pass(29);
    assert_eq!(world.call(probe, Script::Succeed), refused(1), "{probe:?}");
    world.pass(1);
    assert_eq!(world.call(probe, Script::Succeed), SUCCEEDED, "{probe:?}");
    // The breaker counts from zero again.
    world.fail_in_a_row(probe, 9);
    assert_eq!(world.call(probe, Script::Succeed), SUCCEEDED, "{probe:?}");
  }
}

#[test]
fn a_snapshot_store_refuses_every_call_after_five_failures_and_recovers_with_any_of_them() {
  for probe in SNAPSHOT_STORE {
    let mut world = opened(Plugin::SnapshotStore, &SNAPSHOT_STORE, 5, 60);
    world.pass(59);
    assert_eq!(world.call(probe, Script::Succeed), refused(1), "{probe:?}");
    world.pass(1);
    assert_eq!(world.call(probe, Script::Succeed), SUCCEEDED, "{probe:?}");
    world.fail_in_a_row(Operation::SnapshotLoad, 4);
    assert_eq!(world.call(probe, Script::Succeed), SUCCEEDED, "{probe:?}");
  }
}

#[test]
fn a_probe_that_fails_opens_the_breaker_for_the_whole_reset_timeout_again() {
  let mut journal = opened(Plugin::Journal, &JOURNAL, 10, 30);
  journal.pass(30);
  assert_eq!(journal.call(Operation::JournalDelete, Script::Fail), FAILED);
  assert_eq!(journal.call(Operation::JournalWrite, Script::Succeed), refused(30));

  let mut store = opened(Plugin::SnapshotStore, &SNAPSHOT_STORE, 5, 60);
  store.pass(60);
  // The failed probe opens the breaker before the deletion after a failed save.
  assert_eq!(store.call(Operation::SnapshotSave, Script::Fail), FAILED);
  assert_eq!(store.call(Operation::SnapshotLoad, Script::Succeed), refused(60));
}

#[test]
fn only_one_call_probes_the_plugin_and_its_timeout_opens_the_breaker_again() {
  for (plugin, operations, max_failures, call_timeout, reset_timeout) in
    [(Plugin::Journal, &JOURNAL[..], 10, 10, 30), (Plugin::SnapshotStore, &SNAPSHOT_STORE[..], 5, 20, 60)]
  {
    let mut world = opened(plugin, operations, max_failures, reset_timeout);
    world.pass(reset_timeout);
    assert_eq!(world.call(operations[0], Script::Hold), Seen { reached: 1, answer: Answer::Unanswered });
    assert_eq!(world.call(operations[1], Script::Succeed), refused(0), "{plugin:?}");
    let timed_out = world.pass(call_timeout);
    assert_eq!(timed_out, Seen { reached: 0, answer: Answer::TimedOut }, "{plugin:?}");
    assert_eq!(world.call(operations[1], Script::Succeed), refused(reset_timeout), "{plugin:?}");
  }
}

#[test]
fn the_settings_of_a_plugin_replace_the_defaults_of_its_breaker() {
  let settings = CircuitBreakerSettings::new(2, Duration::from_secs(3), Duration::from_secs(7));
  for (plugin, operation) in
    [(Plugin::Journal, Operation::JournalWrite), (Plugin::SnapshotStore, Operation::SnapshotLoad)]
  {
    let mut world = BreakerWorld::with_breaker(plugin, settings);
    world.fail_in_a_row(operation, 1);
    world.call(operation, Script::Hold);
    assert_eq!(world.pass(3).answer, Answer::TimedOut, "{plugin:?}");
    assert_eq!(world.call(operation, Script::Succeed), refused(7), "{plugin:?}");
    world.pass(7);
    assert_eq!(world.call(operation, Script::Succeed), SUCCEEDED, "{plugin:?}");
  }
}
