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

//! What an aggregate observes of its effector. `persistence_typed_effector_mbt_test.rs` covers the
//! order of commands and continuations, the stash, and the ways a write ends.

use std::{
  env,
  io::{self, Write},
  process::Command as Process,
  sync::Arc,
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors, SupervisorStrategy},
};
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed::{EffectorError, EventSourcedEffector};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use crate::aggregate_fixture::{
  aggregate, config, lost_commands, recovering, run_until_idle, Answer, Command, HeldJournal, Kind, Log,
};

struct Fixture {
  kit: ActorTestKit,
  journal: HeldJournal,
  log: Log,
}

impl Fixture {
  fn new(name: &str) -> Self {
    Self { kit: ActorTestKit::new(name), journal: HeldJournal::default(), log: Log::default() }
  }

  /// Starts an aggregate that a failure of its effector restarts, up to its recovery.
  fn spawn(&self) -> ActorRef<Command> {
    let recovering = recovering(&self.journal, &self.log);
    let supervised: Behavior<Command> =
      Behaviors::supervise(recovering).on_failure::<EffectorError>(SupervisorStrategy::restart());
    let aggregate = self.kit.spawn(supervised);
    run_until_idle(&self.kit);
    aggregate
  }

  fn send(&self, aggregate: &ActorRef<Command>, kind: Kind, id: u64) {
    aggregate.tell(Command::new(kind, id));
    run_until_idle(&self.kit);
  }

  fn answer(&self, answer: Answer) {
    self.journal.answer(answer);
    run_until_idle(&self.kit);
  }

  /// The entries since the last call, such as `fired 1`.
  fn take_log(&self) -> Vec<String> {
    self.log.lock().expect("log").drain(..).map(|entry| format!("{} {}", entry.what, entry.id)).collect()
  }
}

#[test]
fn should_recover_the_stored_events_in_a_new_aggregate() {
  // Each command stores the events from its id on: `Persist` and `Batch` one and two of them.
  let histories: [(&[(Kind, u64)], u64); 4] = [
    (&[], 0),
    (&[(Kind::Persist, 1)], 1),
    (&[(Kind::Batch, 1)], 2),
    (&[(Kind::Persist, 1), (Kind::Batch, 2), (Kind::Persist, 4)], 4),
  ];
  for (history, stored) in histories {
    let fixture = Fixture::new("RecoverStoredEvents");
    let first = fixture.spawn();
    fixture.answer(Answer::Accept);
    for (kind, id) in history {
      fixture.send(&first, *kind, *id);
      fixture.answer(Answer::Accept);
    }
    fixture.send(&first, Kind::Stop, 9);
    fixture.take_log();

    let second = fixture.spawn();
    fixture.answer(Answer::Accept);
    let recovered: Vec<_> = (1..=stored).map(|id| format!("recovered {id}")).collect();
    assert_eq!(fixture.take_log(), recovered, "{history:?}");
    fixture.send(&second, Kind::Persist, stored + 1);
    fixture.answer(Answer::Accept);

    let sequence_nrs: Vec<_> = fixture.journal.rows().iter().map(|row| row.sequence_nr).collect();
    assert_eq!(sequence_nrs, (1..=stored + 1).collect::<Vec<_>>(), "{history:?}");
  }
}

#[test]
fn should_store_what_the_configuration_and_the_adapter_name() {
  for (writer, millis) in [("writer-a", 0), ("writer-b", 42), ("writer-c", u64::MAX)] {
    let fixture = Fixture::new("Configuration");
    let configured = config(&fixture.journal)
      .with_writer_id(writer)
      .with_clock(move || millis)
      .with_journal_plugin(PersistencePluginId::new("held").expect("a plugin id"));
    let log = fixture.log.clone();
    let aggregate = fixture.kit.spawn(EventSourcedEffector::behavior(configured, move |_, state, effector| {
      Ok(aggregate(state, effector, log.clone()))
    }));
    run_until_idle(&fixture.kit);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Persist, 1);
    fixture.answer(Answer::Accept);
    let rows = fixture.journal.rows();
    let [row] = rows.as_slice() else { panic!("one event: {rows:?}") };
    let stored = (row.persistence_id.as_str(), row.adapter_manifest.as_str(), row.timestamp_millis);
    assert_eq!(stored, ("orders", "id", millis));
    assert!(row.writer_uuid.starts_with(&format!("{writer}/")), "{}", row.writer_uuid);
  }
}

#[test]
fn should_run_the_callback_at_once_without_events() {
  let fixture = Fixture::new("NoEvents");
  let aggregate = fixture.spawn();
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Empty, 1);
  fixture.send(&aggregate, Kind::Read, 2);
  assert_eq!(fixture.take_log(), ["handled 1", "fired 0", "handled 2"]);
  assert!(fixture.journal.rows().is_empty());
}

#[test]
fn should_recover_again_when_a_failure_restarts_the_aggregate() {
  for answer in [Answer::Reject, Answer::Fail, Answer::Panic] {
    let fixture = Fixture::new("RestartAfterFailure");
    let lost = lost_commands(&fixture.kit);
    let aggregate = fixture.spawn();
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Persist, 1);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Persist, 2);
    fixture.send(&aggregate, Kind::Read, 3);
    fixture.answer(answer);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Read, 4);
    let expected = ["handled 1", "fired 1", "handled 2", "recovered 1", "handled 4"];
    assert_eq!(fixture.take_log(), expected, "{answer:?}");
    assert!(lost.lock().expect("lost").is_empty(), "{answer:?}");
  }
}

#[test]
fn should_report_only_the_oldest_waiting_command_when_the_aggregate_stops() {
  for (waiting, reported) in [(0, 0), (1, 1), (2, 1)] {
    let fixture = Fixture::new("StopWhileWaiting");
    let lost = lost_commands(&fixture.kit);
    let aggregate = fixture.spawn();
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Persist, 1);
    fixture.send(&aggregate, Kind::Stop, 2);
    for id in 0..waiting {
      fixture.send(&aggregate, Kind::Read, 3 + id);
    }
    fixture.answer(Answer::Accept);
    assert_eq!(fixture.take_log(), ["handled 1", "fired 1", "handled 2"], "{waiting}");
    assert_eq!(*lost.lock().expect("lost"), vec!["dead letter"; reported], "{waiting}");
  }
}

#[test]
fn should_handle_the_waiting_commands_before_a_poison_pill_and_none_after_it() {
  let fixture = Fixture::new("PoisonPill");
  let lost = lost_commands(&fixture.kit);
  let aggregate = fixture.spawn();
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Persist, 1);
  fixture.send(&aggregate, Kind::Read, 2);
  aggregate.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  run_until_idle(&fixture.kit);
  fixture.send(&aggregate, Kind::Read, 3);
  assert_eq!(fixture.take_log(), ["handled 1"]);
  fixture.answer(Answer::Accept);
  assert_eq!(fixture.take_log(), ["fired 1", "handled 2"]);
  assert!(fixture.kit.system().classic().is_actor_terminated(&aggregate.to_classic().expect("a classic reference")));
  assert!(lost.lock().expect("lost").is_empty());
}

#[test]
fn should_fail_a_second_write_while_one_is_in_flight() {
  for second in [Kind::PersistTwice, Kind::PersistThenEmpty] {
    let fixture = Fixture::new("SecondWrite");
    let aggregate = fixture.spawn();
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, second, 1);
    // The aggregate restarted, so its new store reads the journal.
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Read, 2);
    assert_eq!(fixture.take_log(), ["handled 1", "handled 2"], "{second:?}");
  }
}

#[test]
fn should_stop_the_store_of_a_restarted_aggregate_whose_children_survive() {
  let fixture = Fixture::new("RestartKeepingChildren");
  let strategy = SupervisorStrategy::restart().with_stop_children(false);
  let recovering = recovering(&fixture.journal, &fixture.log);
  let aggregate = fixture.kit.spawn(Behaviors::supervise(recovering).on_failure::<EffectorError>(strategy));
  run_until_idle(&fixture.kit);
  fixture.answer(Answer::Accept);
  let handles = fixture.journal.handles();
  for restart in 1..=3 {
    fixture.send(&aggregate, Kind::Crash, restart);
    fixture.answer(Answer::Accept);
    assert_eq!(fixture.journal.handles(), handles, "restart {restart}");
  }
  fixture.send(&aggregate, Kind::Persist, 4);
  fixture.answer(Answer::Accept);
  assert_eq!(fixture.journal.stored_ids(), [4]);
}

/// Runs this test in two more processes. Each starts the same actors in the same order.
#[test]
fn should_give_each_process_another_writer() {
  const CHILD: &str = "FRAKTOR_PRINT_WRITER";
  if env::var_os(CHILD).is_some() {
    let fixture = Fixture::new("Writer");
    let aggregate = fixture.spawn();
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Persist, 1);
    fixture.answer(Answer::Accept);
    writeln!(io::stdout().lock(), "\nwriter={}", fixture.journal.rows()[0].writer_uuid).expect("report the writer");
    return;
  }
  let writer = || {
    let output = Process::new(env::current_exe().expect("the test binary"))
      .args(["--exact", "event_sourced_effector_spec::should_give_each_process_another_writer", "--nocapture"])
      .env(CHILD, "1")
      .output()
      .expect("run the test binary");
    let text = String::from_utf8(output.stdout).expect("text");
    let written = text.split_once("writer=").and_then(|(_, rest)| rest.lines().next());
    written.unwrap_or_else(|| panic!("no writer in {text}")).to_string()
  };
  assert_ne!(writer(), writer());
}

#[test]
fn should_release_the_aggregate_when_it_stops() {
  let fixture = Fixture::new("Release");
  let aggregate = fixture.spawn();
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Persist, 1);
  fixture.answer(Answer::Accept);
  fixture.send(&aggregate, Kind::Stop, 2);
  drop(aggregate);
  assert_eq!(Arc::strong_count(&fixture.log), 1);
}
