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

//! `EventSourcedSequenceNumberSpec.scala:90-174` over the journal of the persistence test kit and a slow
//! snapshot store, and the numbers of the stored events that an adapter drops, splits or refuses.

mod event_sourced_behavior {
  mod stepping_journal;
  mod stepping_kit;

  pub(crate) use stepping_kit::{step, stepping_journal, stepping_test_kit};
}

use std::{
  future::{ready, Future, Ready},
  pin::Pin,
  thread,
  time::Duration,
};

use event_sourced_behavior::{step, stepping_journal, stepping_test_kit};
use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
};
use fraktor_persistence_kernel::{
  extension::PluginSettings,
  journal::{JournalSettings, ReplayFilterSettings},
  replay::ReplayFilterMode,
  snapshot::SnapshotStore,
};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use fraktor_persistence_testkit::{dilated, kit::PersistenceTestKitPlugin};
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
  EventAdapter, EventSourcedEffectorConfig, JournalFailureError,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe};

const SLOW_SNAPSHOT_STORE: &str = "slow-snapshot-store";

type Subject = EventSourcedBehavior<&'static str, String, String>;

/// `SlowInMemorySnapshotStore.scala:37-51`. The original refuses the text states of this spec, because it
/// casts each one to a `MutableState`, so this one keeps no snapshot either.
struct SlowSnapshotStore;

impl SnapshotStorePort for SlowSnapshotStore {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Pin<Box<dyn Future<Output = Result<(), SnapshotError>> + Send + 'a>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Ok(None))
  }

  fn save_snapshot(&self, _: SnapshotRecord) -> Self::SaveFuture<'_> {
    Box::pin(async {
      thread::sleep(dilated(Duration::from_millis(50)));
      Err(SnapshotError::IoFailure("not a mutable state".into()))
    })
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

/// Stores an event as the text that it is.
struct TextAdapter;

impl EventAdapter<String> for TextAdapter {
  fn adapt_to_journal(&self, event: &String) -> Message {
    Message::new(event.clone())
  }

  fn adapt_from_journal(&self, payload: &Message, _: &str) -> Result<Vec<String>, ActorError> {
    payload.downcast_ref::<String>().map(|event| vec![event.clone()]).ok_or_else(|| ActorError::message("not a text"))
  }
}

fn test_kit() -> ActorTestKit {
  let snapshots = PluginSettings::new(|_, _| Ok(SnapshotStore::props(|| SlowSnapshotStore)));
  let persistence = PersistenceTestKitPlugin::persistence_setup()
    .with_plugin(SLOW_SNAPSHOT_STORE, snapshots)
    .with_default_snapshot_store(SLOW_SNAPSHOT_STORE);
  ActorTestKit::with_setup("EventSourcedSequenceNumberSpec", ActorSystemSetup::empty().with_setup(persistence))
}

/// `EventSourcedSequenceNumberSpec.scala:49-88`.
fn behavior(persistence_id: &str, probe: &ActorRef<String>) -> Subject {
  let (commands, events, signals) = (probe.clone(), probe.clone(), probe.clone());
  let on_event = move |_: String, event: &String, sequence_number: u64| {
    events.tell(format!("{sequence_number} eventHandler {event}"));
    event.clone()
  };
  let config = EventSourcedEffectorConfig::new_with_sequence_number(persistence_id, String::new, on_event, TextAdapter);
  EventSourcedBehavior::from_config(config, move |state: &String, command: &&'static str, handle| {
    let sequence_number = Subject::last_sequence_number(handle);
    let (probe, handle) = (commands.clone(), handle.clone());
    let then_run = move |_: &String| probe.tell(format!("{} thenRun", Subject::last_sequence_number(&handle)));
    let effect: Effect<String, String> = match *command {
      | "unstash" if state == "stashing" => {
        commands.tell(format!("{sequence_number} unstash"));
        Effect::persist("normal".to_owned()).then_unstash_all()
      },
      | _ if state == "stashing" => Effect::stash().into(),
      | "cmd" => {
        commands.tell(format!("{sequence_number} onCommand"));
        Effect::persist("evt".to_owned()).then_run(then_run).into()
      },
      | "cmd3" => {
        commands.tell(format!("{sequence_number} onCommand"));
        Effect::persist_all(["evt1", "evt2", "evt3"].map(str::to_owned).into()).then_run(then_run).into()
      },
      | "stash" => {
        commands.tell(format!("{sequence_number} stash"));
        Effect::persist("stashing".to_owned()).into()
      },
      | "snapshot" => Effect::persist("snapshot".to_owned()).into(),
      | command => panic!("unknown command {command}"),
    };
    effect
  })
  .snapshot_when(|_, event, _| event == "snapshot")
  .receive_signal(move |_, signal, sequence_number| {
    let is_completed = matches!(signal, EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted));
    if is_completed {
      let sequence_number = sequence_number.expect("the events are replayed");
      signals.tell(format!("{sequence_number} onRecoveryComplete"));
    }
    Ok(is_completed)
  })
}

fn expect(probe: &TestProbe<String>, messages: &[&str]) {
  for message in messages {
    probe.expect_message((*message).to_owned());
  }
}

/// `EventSourcedSequenceNumberSpec.scala:92-128`.
#[test]
fn be_accessible_in_the_handlers() {
  let kit = test_kit();
  let probe = kit.create_test_probe::<String>();
  let first = kit.spawn(behavior("ess-1", probe.actor_ref()).into_behavior());
  expect(&probe, &["0 onRecoveryComplete"]);

  first.tell("cmd");
  expect(&probe, &["0 onCommand", "1 eventHandler evt", "1 thenRun"]);

  first.tell("cmd");
  expect(&probe, &["1 onCommand", "2 eventHandler evt", "2 thenRun"]);

  first.tell("cmd3");
  expect(&probe, &["2 onCommand", "3 eventHandler evt1", "4 eventHandler evt2", "5 eventHandler evt3", "5 thenRun"]);

  kit.stop(&first);
  probe.expect_terminated(&first);

  // and during replay
  let second = kit.spawn(behavior("ess-1", probe.actor_ref()).into_behavior());
  expect(&probe, &["1 eventHandler evt", "2 eventHandler evt"]);
  expect(&probe, &["3 eventHandler evt1", "4 eventHandler evt2", "5 eventHandler evt3", "5 onRecoveryComplete"]);

  second.tell("cmd");
  expect(&probe, &["5 onCommand", "6 eventHandler evt", "6 thenRun"]);
}

/// `EventSourcedSequenceNumberSpec.scala:130-157`.
#[test]
fn be_available_while_unstashing() {
  let kit = test_kit();
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(behavior("ess-2", probe.actor_ref()).into_behavior());
  expect(&probe, &["0 onRecoveryComplete"]);

  for command in ["stash", "cmd", "cmd", "cmd3", "unstash"] {
    actor.tell(command);
  }
  expect(&probe, &["0 stash", "1 eventHandler stashing", "1 unstash", "2 eventHandler normal"]);
  expect(&probe, &["2 onCommand", "3 eventHandler evt", "3 thenRun"]);
  expect(&probe, &["3 onCommand", "4 eventHandler evt", "4 thenRun"]);
  // cmd3
  expect(&probe, &["4 onCommand", "5 eventHandler evt1", "6 eventHandler evt2", "7 eventHandler evt3", "7 thenRun"]);
}

/// `EventSourcedSequenceNumberSpec.scala:159-174`, the reproducer for #27935 there.
#[test]
fn not_fail_when_snapshotting() {
  let kit = test_kit();
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(behavior("ess-3", probe.actor_ref()).into_behavior());
  expect(&probe, &["0 onRecoveryComplete"]);

  for command in ["cmd", "snapshot", "cmd"] {
    actor.tell(command);
  }
  // first command
  expect(&probe, &["0 onCommand", "1 eventHandler evt", "1 thenRun", "2 eventHandler snapshot"]);
  // second command
  expect(&probe, &["2 onCommand", "3 eventHandler evt", "3 thenRun"]);
}

/// Refuses each event under a supervisor that resumes, and watches `other`.
fn refusing(probe: ActorRef<String>, other: ActorRef<()>) -> Behavior<&'static str> {
  let behavior = Behaviors::setup(move |context| {
    context.watch(&other);
    let (commands, signals) = (probe.clone(), probe.clone());
    let refuse = |_: String, event: &String, _: u64| -> String { panic!("refused {event}") };
    let config = EventSourcedEffectorConfig::new_with_sequence_number("refusing", String::new, refuse, TextAdapter);
    EventSourcedBehavior::from_config(config, move |_: &String, command: &&'static str, handle| {
      commands.tell(format!("{} {command}", Subject::last_sequence_number(handle)));
      let effect: Effect<String, String> = match *command {
        | "persist" => Effect::persist("evt".to_owned()).into(),
        | _ => Effect::none().into(),
      };
      effect
    })
    .receive_signal(move |_, signal, sequence_number| {
      let EffectorSignal::Actor(signal) = signal else { return Ok(false) };
      if signal.terminated().is_none() {
        return Ok(false);
      }
      signals.tell(format!("{} terminated", sequence_number.expect("the events are replayed")));
      Ok(true)
    })
    .into_behavior()
  });
  Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::resume())
}

/// A signal keeps the `HandlingCommands` (`Running.scala:292`), so the number of a refused event stays
/// until the side effects of the next command (`Running.scala:544,1010`).
#[test]
fn a_signal_keeps_the_number_of_a_refused_event() {
  let kit = test_kit();
  let probe = kit.create_test_probe::<String>();
  let other = kit.spawn(Behaviors::empty::<()>());
  let actor = kit.spawn(refusing(probe.actor_ref().clone(), other.clone()));

  actor.tell("persist");
  expect(&probe, &["0 persist"]);
  kit.stop(&other);
  expect(&probe, &["1 terminated"]);

  actor.tell("read");
  actor.tell("read");
  expect(&probe, &["1 read", "0 read"]);
}

/// Drops, splits or refuses a stored event by its text, and tells `probe` that it got one.
struct EvolvingAdapter(ActorRef<String>);

impl EventAdapter<String> for EvolvingAdapter {
  fn adapt_to_journal(&self, event: &String) -> Message {
    TextAdapter.adapt_to_journal(event)
  }

  fn adapt_from_journal(&self, payload: &Message, manifest: &str) -> Result<Vec<String>, ActorError> {
    let events = TextAdapter.adapt_from_journal(payload, manifest)?;
    self.0.tell(format!("fromJournal {}", events[0]));
    match events[0].as_str() {
      | "dropped" => Ok(Vec::new()),
      | "split" => Ok(["split1", "split2"].map(str::to_owned).into()),
      | "refused" => Err(ActorError::message("a refused event")),
      | _ => Ok(events),
    }
  }
}

/// Persists each command, and watches `others`.
fn evolving(probe: ActorRef<String>, others: Vec<ActorRef<()>>) -> Behavior<&'static str> {
  Behaviors::setup(move |context| {
    for other in &others {
      context.watch(other);
    }
    let (stored, events, signals) = (probe.clone(), probe.clone(), probe.clone());
    let on_event = move |_: String, event: &String, sequence_number: u64| {
      events.tell(format!("{sequence_number} eventHandler {event}"));
      event.clone()
    };
    let adapter = EvolvingAdapter(probe.clone());
    let config = EventSourcedEffectorConfig::new_with_sequence_number("evolving", String::new, on_event, adapter);
    EventSourcedBehavior::from_config(config, move |_: &String, command: &&'static str, handle| {
      let (probe, handle) = (stored.clone(), handle.clone());
      Effect::persist((*command).to_owned())
        .then_run(move |_: &String| probe.tell(format!("{} thenRun", Subject::last_sequence_number(&handle))))
    })
    .receive_signal(move |_, signal, sequence_number| {
      let signal = match signal {
        | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => "onRecoveryComplete",
        | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(_)) => "onRecoveryFailure",
        | EffectorSignal::Actor(signal) if signal.terminated().is_some() => "terminated",
        | _ => return Ok(false),
      };
      signals.tell(format!("{} {signal}", sequence_number.expect("the events are replayed")));
      Ok(true)
    })
    .into_behavior()
  })
}

/// Starts a journal that replays one event for each step, and stores `events` in it.
fn evolving_kit(events: &[&'static str]) -> (ActorTestKit, TestProbe<String>) {
  let filter = ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off);
  let settings = JournalSettings::new().with_replay_batch_size(1).with_replay_filter(filter);
  let kit = stepping_test_kit("EvolvingSequenceNumberSpec", settings);
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(evolving(probe.actor_ref().clone(), Vec::new()));
  let journal = stepping_journal(&kit);
  step(&kit, &journal);
  expect(&probe, &["0 onRecoveryComplete"]);
  for (event, sequence_number) in events.iter().zip(1..) {
    actor.tell(*event);
    step(&kit, &journal);
    probe.expect_message(format!("{sequence_number} eventHandler {event}"));
    probe.expect_message(format!("{sequence_number} thenRun"));
  }
  kit.stop(&actor);
  (kit, probe)
}

/// `state.seqNr` moves inside `handleEvent` only (`ReplayingEvents.scala:138-194`), so an event that the
/// adapter drops keeps the number, and the events of a split one share theirs. The recovery ends with the
/// highest number of the journal (`ReplayingEvents.scala:206-210`).
#[test]
fn a_replayed_event_that_the_adapter_drops_keeps_the_number() {
  let (kit, probe) = evolving_kit(&["first", "dropped", "split", "dropped"]);
  let others = [(); 2].map(|()| kit.spawn(Behaviors::empty::<()>()));
  let actor = kit.spawn(evolving(probe.actor_ref().clone(), others.to_vec()));
  let journal = stepping_journal(&kit);
  step(&kit, &journal);

  step(&kit, &journal);
  expect(&probe, &["fromJournal first", "1 eventHandler first"]);

  step(&kit, &journal);
  expect(&probe, &["fromJournal dropped"]);
  kit.stop(&others[0]);
  expect(&probe, &["1 terminated"]);

  step(&kit, &journal);
  expect(&probe, &["fromJournal split", "3 eventHandler split1", "3 eventHandler split2"]);
  kit.stop(&others[1]);
  expect(&probe, &["3 terminated"]);

  step(&kit, &journal);
  expect(&probe, &["fromJournal dropped", "4 onRecoveryComplete"]);

  actor.tell("last");
  step(&kit, &journal);
  expect(&probe, &["5 eventHandler last", "5 thenRun"]);
}

/// The number moves to an event whose adapter fails, before the signal handler runs
/// (`ReplayingEvents.scala:195-199,268-292`).
#[test]
fn a_replayed_event_that_the_adapter_refuses_moves_the_number() {
  let (kit, probe) = evolving_kit(&["first", "dropped", "refused"]);
  let journal = stepping_journal(&kit);
  LoggingTestKit::error_cause::<JournalFailureError>().with_message_contains("Last known sequence number [3]").expect(
    kit.system(),
    || {
      let actor = kit.spawn(evolving(probe.actor_ref().clone(), Vec::new()));
      for _ in 0..4 {
        step(&kit, &journal);
      }
      expect(&probe, &["fromJournal first", "1 eventHandler first", "fromJournal dropped"]);
      expect(&probe, &["fromJournal refused", "3 onRecoveryFailure"]);
      probe.expect_terminated(&actor);
    },
  );
}
