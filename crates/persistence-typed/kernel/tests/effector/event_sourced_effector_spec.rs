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

//! What an aggregate observes of its effector on shared `/system` plugin actors.

use std::{
  env,
  io::{self, Write},
  marker::PhantomData,
  panic,
  process::Command as Process,
  sync::Arc,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  behavior::{poison_pill::PoisonPill, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_kernel::{EffectorError, EventSourcedEffector, EventSourcedEffectorConfig};

use crate::aggregate_fixture::{
  aggregate, config, lost_commands, note, recovering, run_until_idle, test_kit_with_journal, Answer, Event, Fixture,
  HeldJournal, IdAdapter, Kind, Log, MoveOnly, Tools, HELD_JOURNAL_PLUGIN,
};

#[test]
fn should_recover_the_stored_events_in_a_new_aggregate() {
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
    let configured = config()
      .with_writer_id(writer)
      .with_clock(move || millis)
      .with_journal_plugin(PersistencePluginId::new(HELD_JOURNAL_PLUGIN).expect("a plugin id"));
    let log = fixture.log.clone();
    let aggregate = fixture.kit.spawn(EventSourcedEffector::behavior(configured, move |_, _, effector| {
      Ok(aggregate(Tools::new(effector, log.clone(), Default::default())))
    }));
    run_until_idle(&fixture.kit);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Persist, 1);
    fixture.answer(Answer::Accept);
    let rows = fixture.journal.rows();
    let [row] = rows.as_slice() else { panic!("one event: {rows:?}") };
    let stored = (row.persistence_id.as_ref(), row.adapter_manifest.as_ref(), row.timestamp_millis);
    assert_eq!(stored, ("orders", "id", millis));
    assert!(row.writer_uuid.starts_with(&format!("{writer}/")), "{}", row.writer_uuid);
  }
}

/// As `PersistenceId.scala:159-160`.
#[test]
fn should_refuse_a_blank_persistence_id() {
  let ids = [("", false), (" \t\n", false), ("\u{1}", false), ("\u{3000}", true), (" orders ", true)];
  for (id, is_valid) in ids {
    let created = panic::catch_unwind(|| EventSourcedEffectorConfig::new(id, || (), |(), _: &Event| (), IdAdapter));
    assert_eq!(created.is_ok(), is_valid, "{id:?}");
  }
}

/// A `PostStop` or `PreRestart` handler cannot persist, because the incarnation ends with the aggregate.
#[test]
fn should_not_be_ready_while_the_aggregate_ends() {
  let (journal, log) = (HeldJournal::default(), Log::default());
  let kit = test_kit_with_journal("NotReadyAtTheEnd", &journal);
  let notes = log.clone();
  let recovering = EventSourcedEffector::behavior(config(), move |_, _, effector| {
    let notes = notes.clone();
    Ok(Behaviors::try_receive_with_signal(
      |_: &mut dyn ActorContext<bool>, fails: bool| match fails {
        | true => Err(ActorError::message("a failing handler")),
        | false => Ok(Behaviors::stopped()),
      },
      move |ctx: &mut dyn ActorContext<bool>, signal: &Signal| {
        for events in [vec![], vec![Event(1, PhantomData)]] {
          let refused = effector.persist_events(ctx, events, |_, _| Ok(Behaviors::same())).err();
          let is_not_ready = refused.is_some_and(|error| error.downcast_ref() == Some(&EffectorError::NotReady));
          note(&notes, &format!("{signal:?}"), u64::from(is_not_ready));
        }
        Ok(Behaviors::same())
      },
    ))
  });
  let aggregate = kit.spawn(Behaviors::supervise(recovering).on_failure_any(SupervisorStrategy::restart()));
  for fails in [true, false] {
    run_until_idle(&kit);
    journal.answer(Answer::Accept);
    aggregate.tell(fails);
    run_until_idle(&kit);
  }
  let seen: Vec<_> = log.entries.lock().expect("log").iter().map(|entry| (entry.what.clone(), entry.id)).collect();
  let expected = ["PreRestart", "PreRestart", "PostStop", "PostStop"].map(|signal| (signal.to_string(), 1));
  assert_eq!(seen, expected);
  assert!(journal.rows().is_empty());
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
  let ends = [
    (Answer::Reject, &["recovered 1"] as &[&str]),
    (Answer::Fail, &["recovered 1"]),
    (Answer::FailStored, &["recovered 1", "recovered 2"]),
    (Answer::Panic, &["recovered 1"]),
  ];
  for (answer, recovered) in ends {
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
    let expected = [&["handled 1", "fired 1", "handled 2"], recovered, &["handled 4"]].concat();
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
  assert!(fixture.has_stopped(&aggregate));
  assert_eq!(*lost.lock().expect("lost"), ["unhandled"]);
}

#[test]
fn should_fail_a_second_write_while_one_is_in_flight() {
  for second in [Kind::PersistTwice, Kind::PersistThenEmpty] {
    let fixture = Fixture::new("SecondWrite");
    let aggregate = fixture.spawn();
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, second, 1);
    // The first write is still in flight on the journal; answer it, then answer the restart recovery.
    fixture.answer(Answer::Accept);
    fixture.answer(Answer::Accept);
    fixture.send(&aggregate, Kind::Read, 2);
    assert_eq!(fixture.take_log(), ["handled 1", "recovered 1", "handled 2"], "{second:?}");
  }
}

#[test]
fn should_keep_using_shared_system_journal_across_restarts_keeping_children() {
  let fixture = Fixture::new("RestartKeepingChildren");
  let strategy = SupervisorStrategy::restart().with_stop_children(false);
  let recovering = recovering(&fixture.log, &fixture.watched);
  let aggregate = fixture.kit.spawn(Behaviors::supervise(recovering).on_failure::<EffectorError>(strategy));
  run_until_idle(&fixture.kit);
  fixture.answer(Answer::Accept);
  for restart in 1..=3 {
    fixture.send(&aggregate, Kind::Crash, restart);
    fixture.answer(Answer::Accept);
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

/// The effector moves messages and never copies them.
#[test]
fn should_accept_messages_that_are_neither_clone_nor_sync() {
  struct OnlyMoves(MoveOnly);
  let (journal, log) = (HeldJournal::default(), Log::default());
  let kit = test_kit_with_journal("OnlyMoves", &journal);
  let handled = log.clone();
  let aggregate = kit.spawn(EventSourcedEffector::behavior(config(), move |_, _, _| {
    let handled = handled.clone();
    Ok(Behaviors::receive_message(move |OnlyMoves(_)| {
      note(&handled, "handled", 1);
      Behaviors::same()
    }))
  }));
  aggregate.tell(OnlyMoves(PhantomData));
  run_until_idle(&kit);
  journal.answer(Answer::Accept);
  run_until_idle(&kit);
  assert_eq!(log.entries.lock().expect("log").len(), 1);
}

#[test]
fn single_and_batched_writes_share_identifiers_within_one_incarnation() {
  let fixture = Fixture::new("SharedIdentifiers");
  let actor = fixture.spawn();
  fixture.answer(Answer::Accept);
  fixture.send(&actor, Kind::Persist, 1);
  fixture.answer(Answer::Accept);
  fixture.send(&actor, Kind::Batch, 2);
  fixture.answer(Answer::Accept);
  let rows = fixture.journal.rows();
  assert_eq!(rows.len(), 3);
  for row in &rows[1..] {
    assert!(Arc::ptr_eq(&row.persistence_id, &rows[0].persistence_id));
    assert!(Arc::ptr_eq(&row.writer_uuid, &rows[0].writer_uuid));
  }
}
