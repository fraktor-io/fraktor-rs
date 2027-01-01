// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `EventSourcedBehaviorSpec.scala:342-838` over the journal and the snapshot store of the persistence
//! test kit.
//!
//! Seven of the 29 cases do not count as ported:
//!
//! - lines 371-389 need `FilteredPayload`, which does not exist here
//! - lines 391-400 and 402-414 use the actor context in the command handler, which gets none here.
//!   `handle_terminated_signal` and `handle_receive_timeout` use it in an interceptor instead
//! - lines 599-615, 617-641, and 810-819 query the read journal of the test kit, which does not exist
//!   yet, and the first two also check a `TimestampOffset`. `tag_events`, `tag_events_based_on_state`, and
//!   `allow_enumerating_all_ids` query the in-memory read journal instead
//! - lines 707-720 pass `null` as the persistence id, which a Rust string cannot be

mod event_sourced_behavior {
  mod counter;
  mod json_serialization;
  mod slow_snapshot_store;

  pub(crate) use counter::{
    counter, counter_test_kit, state, Command, ContextCommands, Counter, Incremented, Probes, State, FIRST_LOGGING,
    SECOND_LOGGING,
  };
  pub(crate) use slow_snapshot_store::slow_snapshot_store;
}

use std::{
  future::Future,
  panic::catch_unwind,
  pin::pin,
  task::{Context, Poll, Waker},
  thread::sleep,
  time::Duration,
};

use event_sourced_behavior::{
  counter, counter_test_kit, slow_snapshot_store, state, Command, ContextCommands, Counter, Incremented, Probes, State,
  FIRST_LOGGING, SECOND_LOGGING,
};
use fraktor_actor_kernel::kernel::{actor::setup::ActorSystemSetup, Done};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::{AsyncWriteJournal, JournalSettings},
};
use fraktor_persistence_port::{
  read_journal::{ReadJournalEnvelope, ReadJournalOffset, ReadJournalPort},
  PersistencePluginId,
};
use fraktor_persistence_testkit::{
  dilated,
  fault::WakeGate,
  kit::PersistenceTestKitPlugin,
  memory::{InMemoryJournal, InMemoryReadJournal},
};
use fraktor_persistence_typed_kernel::signal::EventSourcedSignal;
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestError,
};

const PERSISTENCE_ID: &str = "c1";

fn test_kit() -> ActorTestKit {
  counter_test_kit(PersistenceTestKitPlugin::persistence_setup())
}

fn plain_counter() -> Behavior<Command> {
  counter(PERSISTENCE_ID, Probes::default()).into_behavior()
}

fn logging_counter(logging: &TestProbe<&'static str>) -> Behavior<Command> {
  let probes = Probes { logging: Some(logging.actor_ref().clone()), ..Probes::default() };
  counter(PERSISTENCE_ID, probes).into_behavior()
}

fn plugin_id(id: &str) -> PersistencePluginId {
  PersistencePluginId::new(id).expect("a valid plugin id")
}

fn increment(counter: &ActorRef<Command>, times: usize) {
  for _ in 0..times {
    counter.tell(Command::Increment);
  }
}

fn expect_state(probe: &TestProbe<State>, counter: &ActorRef<Command>, expected: State) {
  counter.tell(Command::GetValue(probe.actor_ref().clone()));
  probe.expect_message(expected);
}

fn stop(probe: &TestProbe<State>, counter: &ActorRef<Command>) {
  counter.tell(Command::StopIt);
  probe.expect_terminated(counter);
}

/// `EventSourcedBehaviorSpec.scala:821-837`.
fn watcher(kit: &ActorTestKit, to_watch: &ActorRef<Command>) -> TestProbe<&'static str> {
  let probe = kit.create_test_probe();
  let (terminated, to_watch) = (probe.actor_ref().clone(), to_watch.clone());
  kit.spawn(Behaviors::setup(move |ctx| {
    ctx.watch(&to_watch);
    let terminated = terminated.clone();
    Behaviors::receive_signal(move |_: &mut dyn ActorContext<()>, signal| {
      if signal.terminated().is_none() {
        return Behaviors::unhandled();
      }
      terminated.tell("Terminated");
      Behaviors::stopped()
    })
  }));
  probe
}

/// `EventSourcedBehaviorSpec.scala:344-350`.
#[test]
fn persist_an_event() {
  let kit = test_kit();
  let actor = kit.spawn(plain_counter());
  let probe = kit.create_test_probe();
  increment(&actor, 1);
  expect_state(&probe, &actor, state(1, [0]));
}

/// `EventSourcedBehaviorSpec.scala:352-369`.
#[test]
fn replay_stored_events() {
  let kit = test_kit();
  let actor = kit.spawn(plain_counter());
  let probe = kit.create_test_probe();
  increment(&actor, 3);
  actor.tell(Command::GetValue(probe.actor_ref().clone()));
  probe.expect_message_within(Duration::from_secs(10), state(3, 0..3));

  let second = kit.spawn(plain_counter());
  expect_state(&probe, &second, state(3, 0..3));
  increment(&second, 1);
  expect_state(&probe, &second, state(4, 0..4));
}

/// Covers `EventSourcedBehaviorSpec.scala:391-400`, with the context of an interceptor.
#[test]
fn handle_terminated_signal() {
  let kit = test_kit();
  let actor = kit.spawn(Behaviors::intercept(|| ContextCommands, plain_counter()));
  let probe = kit.create_test_probe();
  increment(&actor, 1);
  actor.tell(Command::IncrementLater);
  probe.await_assert_default(|| expect_state(&probe, &actor, state(11, [0, 1])));
}

/// Covers `EventSourcedBehaviorSpec.scala:402-414`, with the context of an interceptor.
#[test]
fn handle_receive_timeout() {
  let kit = test_kit();
  let actor = kit.spawn(Behaviors::intercept(|| ContextCommands, plain_counter()));
  let probe = kit.create_test_probe();
  increment(&actor, 1);
  actor.tell(Command::IncrementAfterReceiveTimeout);
  // Let it time out. The actors run while a probe waits.
  probe.expect_no_message_within(dilated(Duration::from_millis(500)));
  probe.await_assert_default(|| expect_state(&probe, &actor, state(101, [0, 1])));
}

/// `EventSourcedBehaviorSpec.scala:416-444`.
#[test]
fn adhere_default_and_disabled_recovery_strategies() {
  let kit = test_kit();
  let probe = kit.create_test_probe();
  let spawn = |recovery| kit.spawn(counter(PERSISTENCE_ID, Probes::default()).with_recovery(recovery).into_behavior());

  let first = spawn(Recovery::Default);
  increment(&first, 3);
  expect_state(&probe, &first, state(3, 0..3));
  increment(&first, 1);
  stop(&probe, &first);

  let default_recovery = spawn(Recovery::Default);
  expect_state(&probe, &default_recovery, state(4, 0..4));
  stop(&probe, &default_recovery);

  let disabled_recovery = spawn(Recovery::None);
  increment(&disabled_recovery, 2);
  expect_state(&probe, &disabled_recovery, state(2, 0..2));
}

/// `EventSourcedBehaviorSpec.scala:446-490`.
#[test]
fn adhere_recovery_strategy_with_snapshot_selection_criteria() {
  let kit = test_kit();
  let events = kit.create_test_probe();
  let commands = kit.create_test_probe();
  let snapshots = kit.create_test_probe();
  let spawn = |recovery| {
    let probes = Probes {
      events: Some(events.actor_ref().clone()),
      snapshots: Some(snapshots.actor_ref().clone()),
      ..Probes::default()
    };
    kit.spawn(counter(PERSISTENCE_ID, probes).with_recovery(recovery).snapshot_when(|_, _, _| true).into_behavior())
  };
  let with_criteria =
    |from_snapshot| Recovery::Custom { from_snapshot, to_sequence_nr: u64::MAX, replay_max: u64::MAX };

  let first = spawn(Recovery::Default);
  increment(&first, 3);
  events.receive_messages(3);
  for signal in snapshots.receive_messages(3) {
    assert!(matches!(signal, EventSourcedSignal::SnapshotCompleted(_)), "{signal:?}");
  }
  expect_state(&commands, &first, state(3, 0..3));
  stop(&commands, &first);

  // Replays all events, and takes no snapshot.
  let none = spawn(with_criteria(SnapshotSelectionCriteria::NONE));
  for value in 0..3 {
    events.expect_message((state(value, 0..value), Incremented(1)));
  }
  increment(&none, 1);
  events.expect_message((state(3, 0..3), Incremented(1)));
  expect_state(&commands, &none, state(4, 0..4));
  stop(&commands, &none);

  // Replays no events, and takes the latest snapshot.
  let latest = spawn(with_criteria(SnapshotSelectionCriteria::LATEST));
  events.expect_no_message();
  increment(&latest, 1);
  expect_state(&commands, &latest, state(5, 0..5));
}

/// `EventSourcedBehaviorSpec.scala:492-508`. The callbacks run in order, and only once.
#[test]
fn chainable_side_effects_with_events() {
  let kit = test_kit();
  let logging = kit.create_test_probe();
  let actor = kit.spawn(logging_counter(&logging));
  let probe = kit.create_test_probe();
  actor.tell(Command::IncrementTwiceAndThenLog);
  expect_state(&probe, &actor, state(2, 0..2));
  logging.expect_message(FIRST_LOGGING);
  logging.expect_message(SECOND_LOGGING);
}

/// Sends `command`, whose callback runs before the actor stops.
fn expect_log_then_stop(command: Command) {
  let kit = test_kit();
  let logging = kit.create_test_probe();
  let actor = kit.spawn(logging_counter(&logging));
  let watcher = watcher(&kit, &actor);
  actor.tell(command);
  logging.expect_message(FIRST_LOGGING);
  watcher.expect_message("Terminated");
}

/// `EventSourcedBehaviorSpec.scala:510-518`.
#[test]
fn persist_then_stop() {
  expect_log_then_stop(Command::IncrementThenLogThenStop);
}

/// `EventSourcedBehaviorSpec.scala:520-529`.
#[test]
fn persist_all_then_stop() {
  expect_log_then_stop(Command::IncrementTwiceThenLogThenStop);
}

/// `EventSourcedBehaviorSpec.scala:531-541`.
#[test]
fn persist_an_event_then_reply() {
  let kit = test_kit();
  let actor = kit.spawn(plain_counter());
  let probe = kit.create_test_probe();
  let increment = || actor.tell(Command::IncrementWithConfirmation(probe.actor_ref().clone()));
  increment();
  probe.expect_message(Done);

  increment();
  increment();
  probe.expect_message(Done);
  probe.expect_message(Done);
}

/// Sends `command`, which stores nothing, and expects its callback.
fn expect_log_without_events(command: Command) {
  let kit = test_kit();
  let logging = kit.create_test_probe();
  let actor = kit.spawn(logging_counter(&logging));
  let probe = kit.create_test_probe();
  actor.tell(command);
  expect_state(&probe, &actor, state(0, []));
  logging.expect_message(FIRST_LOGGING);
}

/// `EventSourcedBehaviorSpec.scala:543-553`.
#[test]
fn chainable_side_effects_without_events() {
  expect_log_without_events(Command::EmptyEventsListAndThenLog);
}

/// `EventSourcedBehaviorSpec.scala:555-565`.
#[test]
fn chainable_side_effects_when_doing_nothing() {
  expect_log_without_events(Command::DoNothingAndThenLog);
}

/// `EventSourcedBehaviorSpec.scala:567-576`.
#[test]
fn work_when_wrapped_in_other_behavior() {
  let kit = test_kit();
  let probe = kit.create_test_probe();
  let backoff = SupervisorStrategy::restart_with_backoff(Duration::from_secs(1), Duration::from_secs(10), 0.1);
  let actor = kit.spawn(Behaviors::supervise(plain_counter()).on_failure_any(backoff));
  increment(&actor, 1);
  expect_state(&probe, &actor, state(1, [0]));
}

/// `EventSourcedBehaviorSpec.scala:578-585`.
#[test]
fn stop_after_logging() {
  expect_log_then_stop(Command::LogThenStop);
}

/// `EventSourcedBehaviorSpec.scala:587-597`.
#[test]
fn wrap_persistent_behavior_in_tap() {
  let kit = test_kit();
  let probe = kit.create_test_probe();
  let actor = kit.spawn(Behaviors::monitor(probe.actor_ref().clone(), plain_counter()));
  increment(&actor, 1);
  let replies = kit.create_test_probe();
  expect_state(&replies, &actor, state(1, [0]));
  probe.expect_message(Command::Increment);
}

/// A system whose default journal is `journal`.
fn in_memory_test_kit(journal: InMemoryJournal) -> ActorTestKit {
  let plugin = PluginSettings::new(move |_, _| {
    let journal = journal.clone();
    Ok(AsyncWriteJournal::props(move || journal.clone()))
  });
  counter_test_kit(PersistenceSetup::new().with_plugin("inmem", plugin).with_default_journal("inmem"))
}

/// A system whose events the in-memory read journal can query.
fn queried_test_kit() -> (ActorTestKit, InMemoryReadJournal) {
  let journal = InMemoryJournal::new();
  let queries = InMemoryReadJournal::new(&journal);
  (in_memory_test_kit(journal), queries)
}

/// The in-memory read journal answers a query on its first poll.
fn answer<T>(query: impl Future<Output = T>) -> T {
  match pin!(query).poll(&mut Context::from_waker(Waker::noop())) {
    | Poll::Ready(answer) => answer,
    | Poll::Pending => panic!("the query did not end"),
  }
}

/// `currentEventsByTag(tag, Offset.noOffset)`.
fn events_by_tag(queries: &InMemoryReadJournal, tag: &str) -> Vec<ReadJournalEnvelope> {
  let query = queries.events_by_tag(tag, &ReadJournalOffset::NoOffset, None, usize::MAX);
  answer(query).expect("the events").rows
}

fn expect_one_event(events: &[ReadJournalEnvelope], sequence_nr: u64) {
  let found: Vec<_> = events.iter().map(|event| (event.persistence_id.as_str(), event.sequence_nr)).collect();
  assert_eq!(found, [(PERSISTENCE_ID, sequence_nr)]);
  let event: Incremented = serde_json::from_slice(&events[0].payload).expect("a stored event");
  assert_eq!(event, Incremented(1));
}

/// Covers `EventSourcedBehaviorSpec.scala:599-615` but for the timestamp of the event and its offset.
#[test]
fn tag_events() {
  let (kit, queries) = queried_test_kit();
  let tagged = counter(PERSISTENCE_ID, Probes::default()).with_tagger(|_| vec!["tag1".to_owned(), "tag2".to_owned()]);
  let actor = kit.spawn(tagged.into_behavior());
  let replies = kit.create_test_probe();
  increment(&actor, 1);
  expect_state(&replies, &actor, state(1, [0]));
  expect_one_event(&events_by_tag(&queries, "tag1"), 1);
}

/// Covers `EventSourcedBehaviorSpec.scala:617-641` but for the offset of the event.
#[test]
fn tag_events_based_on_state() {
  let (kit, queries) = queried_test_kit();
  let tagged = counter(PERSISTENCE_ID, Probes::default()).with_tagger_for_state(|state, _| {
    if state.value <= 1 {
      Vec::new()
    } else {
      vec!["higher-than-one".to_owned()]
    }
  });
  let actor = kit.spawn(tagged.into_behavior());
  let replies = kit.create_test_probe();
  increment(&actor, 1);
  expect_state(&replies, &actor, state(1, [0]));
  increment(&actor, 1);
  expect_state(&replies, &actor, state(2, [0, 1]));
  expect_one_event(&events_by_tag(&queries, "higher-than-one"), 2);
}

/// Spawns a counter that sends `Increment` to itself after `delay`, and that `before_start` may hold up.
fn expect_scheduled_increment(delay: Duration, before_start: fn()) {
  let kit = test_kit();
  let actor = kit.spawn(Behaviors::with_timers(move |timers| {
    timers.start_single_timer("increment", Command::Increment, delay).expect("timer start must succeed");
    before_start();
    plain_counter()
  }));
  let probe = kit.create_test_probe();
  increment(&actor, 1);
  probe.await_assert_default(|| expect_state(&probe, &actor, state(2, [0, 1])));
}

/// `EventSourcedBehaviorSpec.scala:643-656`.
#[test]
fn handle_scheduled_message_arriving_before_recovery_completed() {
  // After the sleep it is probably already in the mailbox, and will be stashed.
  expect_scheduled_increment(Duration::from_millis(1), || sleep(dilated(Duration::from_millis(30))));
}

/// `EventSourcedBehaviorSpec.scala:658-671`.
#[test]
fn handle_scheduled_message_arriving_after_recovery_completed() {
  // It probably arrives after recovery completed.
  expect_scheduled_increment(dilated(Duration::from_millis(200)), || {});
}

/// `EventSourcedBehaviorSpec.scala:673-685`.
#[test]
fn fail_after_recovery_timeout() {
  let timeout = JournalSettings::new().with_recovery_event_timeout(dilated(Duration::from_millis(10)));
  let journal = PersistenceTestKitPlugin::plugin_settings_with_journal(timeout);
  let persistence = PersistenceTestKitPlugin::persistence_setup()
    .with_plugin("slow-snapshot-store", slow_snapshot_store())
    .with_plugin("short-recovery-timeout", journal);
  let kit = counter_test_kit(persistence);
  LoggingTestKit::error("Exception during recovery from snapshot").expect(kit.system(), || {
    let slow = counter(PERSISTENCE_ID, Probes::default())
      .with_snapshot_plugin_id(plugin_id("slow-snapshot-store"))
      .with_journal_plugin_id(plugin_id("short-recovery-timeout"));
    let actor = kit.spawn(slow.into_behavior());
    kit.create_test_probe::<State>().expect_terminated(&actor);
  });
}

/// `EventSourcedBehaviorSpec.scala:687-705`. The original only makes it likely that `Fail` arrives while
/// the actor recovers. Here the recovery waits at a gate until the actor has received it.
#[test]
fn not_wrap_a_failure_caused_by_command_stashed_while_recovering_in_a_journal_failure() {
  let journal = InMemoryJournal::new();
  let kit = in_memory_test_kit(journal.clone());
  let probe = kit.create_test_probe();

  let actor = kit.spawn(plain_counter());
  for _ in 0..=50 {
    actor.tell(Command::IncrementWithConfirmation(probe.actor_ref().clone()));
    probe.expect_message(Done);
  }
  actor.tell(Command::StopIt);
  probe.expect_terminated(&actor);

  let recovery = WakeGate::new();
  journal.arm_gate(recovery.clone());
  let received = kit.create_test_probe();
  LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
    let second = kit.spawn(Behaviors::monitor(received.actor_ref().clone(), plain_counter()));
    received.await_assert_default(|| assert!(recovery.is_parked(), "the recovery waits for the journal"));
    second.tell(Command::Fail);
    received.expect_message(Command::Fail);
    // The actor takes another command, so `Fail` has not stopped it, but waits in the stash.
    increment(&second, 1);
    received.expect_message(Command::Increment);
    assert!(recovery.is_parked(), "the actor still recovers");
    recovery.release();
    probe.expect_terminated(&second);
  });
}

/// Spawns the counter that `make` builds in its setup, which stops while it starts.
fn expect_failed_start(kit: &ActorTestKit, message: &str, make: fn() -> Counter) {
  LoggingTestKit::error_cause_named("ActorInitializationException").with_message_contains(message).expect(
    kit.system(),
    || {
      let actor = kit.spawn(Behaviors::setup(move |_| make().into_behavior()));
      kit.create_test_probe::<State>().expect_terminated(&actor);
    },
  );
}

/// `EventSourcedBehaviorSpec.scala:722-731`. The constructor of the behavior checks the id, in place of
/// the one of `PersistenceId`.
#[test]
fn fail_fast_if_persistence_id_is_empty() {
  let without_id = || counter("", Probes::default());
  let refusal = catch_unwind(without_id).err().expect("an empty id is refused");
  assert_eq!(refusal.downcast_ref::<&str>(), Some(&"persistenceId must not be empty"));
  expect_failed_start(&test_kit(), "persistenceId must not be empty", without_id);
}

/// `EventSourcedBehaviorSpec.scala:733-748`.
#[test]
fn fail_fast_if_default_journal_plugin_is_not_defined() {
  let kit = ActorTestKit::with_setup("EventSourcedBehaviorSpec", ActorSystemSetup::empty());
  expect_failed_start(&kit, "Default journal plugin is not configured", || counter(PERSISTENCE_ID, Probes::default()));
}

/// `EventSourcedBehaviorSpec.scala:750-765`.
#[test]
fn fail_fast_if_given_journal_plugin_is_not_defined() {
  let kit = ActorTestKit::with_setup("EventSourcedBehaviorSpec", ActorSystemSetup::empty());
  expect_failed_start(&kit, "Journal plugin [missing] configuration doesn't exist", || {
    counter(PERSISTENCE_ID, Probes::default()).with_journal_plugin_id(plugin_id("missing"))
  });
}

/// A system with a default journal, and without a snapshot store.
fn test_kit_without_snapshot_store() -> ActorTestKit {
  let journal = PersistenceTestKitPlugin::plugin_settings();
  counter_test_kit(PersistenceSetup::new().with_plugin("inmem", journal).with_default_journal("inmem"))
}

/// `EventSourcedBehaviorSpec.scala:767-787`.
#[test]
fn warn_if_default_snapshot_plugin_is_not_defined() {
  let kit = test_kit_without_snapshot_store();
  LoggingTestKit::warn("No default snapshot store configured").expect(kit.system(), || {
    let actor = kit.spawn(plain_counter());
    // The actor has not stopped.
    expect_state(&kit.create_test_probe(), &actor, state(0, []));
  });
}

/// `EventSourcedBehaviorSpec.scala:789-808`.
#[test]
fn fail_fast_if_given_snapshot_plugin_is_not_defined() {
  let kit = test_kit_without_snapshot_store();
  expect_failed_start(&kit, "Snapshot store plugin [missing] configuration doesn't exist", || {
    counter(PERSISTENCE_ID, Probes::default()).with_snapshot_plugin_id(plugin_id("missing"))
  });
}

/// Covers `EventSourcedBehaviorSpec.scala:810-819`, with the ids that this test stores itself.
#[test]
fn allow_enumerating_all_ids() {
  let (kit, queries) = queried_test_kit();
  let probe = kit.create_test_probe();
  for number in 1..=6 {
    let actor = kit.spawn(counter(&format!("c{number}"), Probes::default()).into_behavior());
    increment(&actor, 1);
    expect_state(&probe, &actor, state(1, [0]));
  }
  let ids = |after, limit| answer(queries.persistence_ids(after, None, limit)).expect("the ids").rows;
  let all = ids(None, usize::MAX);
  assert_eq!(all.len(), 6);

  let first_three = ids(None, 3);
  assert_eq!(first_three.len(), 3);
  let others = ids(first_three.last().map(String::as_str), usize::MAX);
  assert_eq!([first_three, others].concat(), all);
}
