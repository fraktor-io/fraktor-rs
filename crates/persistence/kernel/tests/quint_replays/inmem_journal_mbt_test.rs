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

//! Replays `inmem_journal_contract.qnt` against the journal actor of the [`InmemJournal`].

use std::{
  mem,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{
    inmem::{InmemJournal, InmemJournalOperation, InmemJournalSettings},
    protocol::{
      AtomicWrite, DeleteMessagesSuccess, DeleteMessagesTo, PersistentEnvelope, ReplayMessages, ReplayResponse,
      WriteMessages, WriteResponse,
    },
  },
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  manual_system::{HandClock, ManualBoundary},
  mbt_support_test::{
    assert_rejects_cached_mutants, assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, run_mbt, Mutant, Walks,
  },
};

const SPEC: &str = "specs/interface/inmem_journal_contract.qnt";
/// The contract writes `Long.MaxValue` as this number.
const NO_BOUND: u64 = 9;

const fn bound(number: u64) -> u64 {
  if number == NO_BOUND {
    u64::MAX
  } else {
    number
  }
}

/// `test-serialization` of the journal.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Serialization {
  Untested,
  Tested,
}

/// What the serialization makes of an event.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Kind {
  Readable,
  Unreadable,
  Unregistered,
}

/// An event names its place in the walk.
#[derive(Clone, Debug, PartialEq)]
struct Place {
  persistence_id: String,
  number: u64,
}

/// An event with a serializer, which can read it back or not.
#[derive(Debug, PartialEq)]
struct Event {
  place: Place,
  readable: bool,
}

/// An event without a serializer.
#[derive(Debug, PartialEq)]
struct Unregistered(Place);

fn event_of(kind: Kind, place: Place) -> Message {
  match kind {
    | Kind::Readable => Message::new(Event { place, readable: true }),
    | Kind::Unreadable => Message::new(Event { place, readable: false }),
    | Kind::Unregistered => Message::new(Unregistered(place)),
  }
}

/// Returns the kind of the event `message`, which has to be the one of `place`.
fn kind_of(message: &Message, place: &Place) -> Kind {
  let (found, kind) = match (message.downcast_ref::<Event>(), message.downcast_ref::<Unregistered>()) {
    | (Some(event), _) => (&event.place, if event.readable { Kind::Readable } else { Kind::Unreadable }),
    | (_, Some(event)) => (&event.0, Kind::Unregistered),
    | _ => panic!("an event of the replay"),
  };
  assert_eq!(found, place, "the journal has the event of another place");
  kind
}

struct EventSerializer;

impl Serializer for EventSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(7_002)
  }

  fn class_name(&self) -> &str {
    "inmem_journal_mbt_test::EventSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let Event { place, readable } = message.downcast_ref().expect("an event of the replay");
    Ok(if *readable { format!("{} {}", place.persistence_id, place.number).into_bytes() } else { Vec::new() })
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let text = String::from_utf8(bytes.to_vec()).expect("the text of an event");
    let Some((id, number)) = text.split_once(' ') else {
      return Err(SerializationError::new(SerializationErrorKind::NotSerializable, "unreadable"));
    };
    let place = Place { persistence_id: id.into(), number: number.parse().expect("the number of an event") };
    Ok(event_of(Kind::Readable, place))
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value", rename_all_fields = "camelCase")]
enum Operation {
  Wrote { persistence_id: String, number: u64, event: Kind },
  Removed { persistence_id: String, up_to: u64 },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Shown {
  number: u64,
  event: Kind,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value", rename_all_fields = "camelCase")]
enum Answer {
  #[default]
  Unasked,
  Written(u64),
  Failed,
  Deleted(u64),
  Replayed {
    persistence_id: String,
    shown: Vec<Shown>,
    highest: u64,
  },
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Seen {
  published: Vec<Operation>,
  answer: Answer,
}

type Messages = Arc<Mutex<Vec<Message>>>;

/// The persistent actor and the subscriber of the operations in one, which keeps what it gets.
struct Listener(Messages);

impl Actor for Listener {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("the messages").push(message);
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  journal: ActorRef,
  listener: ActorRef,
  messages: Messages,
  seen: Seen,
}

impl World {
  fn new(test_serialization: bool) -> Self {
    let plugin = PluginSettings::new(move |_, _| {
      Ok(InmemJournal::props(InmemJournalSettings::new().with_test_serialization(test_serialization)))
    });
    let serialization = SerializationSetup::new(|setup| {
      let events = setup.types().register::<Event>("inmem_journal_mbt_test.Event");
      vec![SerializerDetails::new("event", Arc::new(EventSerializer), vec![events])]
    });
    let setup = ActorSystemSetup::empty()
      .with_setup(PersistenceSetup::new().with_plugin(InmemJournal::PLUGIN_ID, plugin))
      .with_setup(serialization)
      .with_setup(ClockSetup::new(Arc::new(HandClock::default())));
    let mut system = ActorSystem::with_setup("InmemJournalWorld", Arc::new(ManualBoundary::new()), setup);
    let messages = Messages::default();
    let kept = Arc::clone(&messages);
    let listener = system.actor_of(Props::new(move || Listener(Arc::clone(&kept))));
    let operations = EventClass::of::<InmemJournalOperation>();
    assert!(system.event_stream().subscribe(Some(listener.clone()), operations));
    let persistence = Persistence::get(&system.downgrade()).expect("the extension");
    let journal = persistence.journal_for(InmemJournal::PLUGIN_ID).expect("the in-memory journal");
    system.run_until_idle();
    Self { system, journal, listener, messages, seen: Seen::default() }
  }

  /// The number that the next event of `id` gets, as a persistent actor knows it.
  fn next_number(&self, id: &str) -> u64 {
    let written = self.seen.published.iter().filter(
      |operation| matches!(operation, Operation::Wrote { persistence_id, .. } if persistence_id.as_str() == id),
    );
    u64::try_from(written.count()).expect("a small number") + 1
  }

  fn write(&mut self, id: &str, kinds: &[Kind]) {
    let events = kinds.iter().zip(self.next_number(id)..).map(|(kind, number)| {
      KernelArc::new(PersistentRepr {
        persistence_id: id.into(),
        sequence_nr: number,
        writer_uuid: "writer".into(),
        timestamp_millis: 0,
        manifest: Default::default(),
        tags: vec![tag_of(number)],
        deleted: false,
        payload: event_of(*kind, Place { persistence_id: id.into(), number }),
        sender: None,
      })
    });
    let write = AtomicWrite::new(events.collect()).expect("the events of one persistence id");
    let persistent_actor = self.listener.clone();
    self.ask(WriteMessages {
      messages: vec![PersistentEnvelope::Atomic(write)],
      persistent_actor,
      actor_instance_id: 1,
      bypass_circuit_breaker: false,
    });
  }

  /// Sends `request` to the journal and notes everything that comes of it.
  fn ask<M: Send + Sync + 'static>(&mut self, request: M) {
    self.journal.tell(request, self.listener.clone());
    self.system.run_until_idle();
    let mut events = Vec::new();
    let answers = mem::take(&mut *self.messages.lock().expect("the messages"));
    for message in answers {
      if let Some(operation) = message.downcast_ref::<InmemJournalOperation>() {
        self.seen.published.push(published(operation));
      } else if let Some(response) = message.downcast_ref::<WriteResponse>() {
        match response {
          | WriteResponse::WriteMessageSuccess { persistent, .. } => {
            self.seen.answer = Answer::Written(persistent.sequence_nr);
          },
          | WriteResponse::WriteMessageFailure { .. } => self.seen.answer = Answer::Failed,
          | _ => {},
        }
      } else if let Some(success) = message.downcast_ref::<DeleteMessagesSuccess>() {
        let up_to = success.to_sequence_nr;
        self.seen.answer = Answer::Deleted(if up_to == u64::MAX { NO_BOUND } else { up_to });
      } else {
        match message.downcast_ref::<ReplayResponse>().expect("a message of the journal") {
          | ReplayResponse::ReplayedMessage(event) => events.push(KernelArc::clone(event)),
          | ReplayResponse::RecoverySuccess { highest_sequence_nr } => self.replayed(&events, *highest_sequence_nr),
          | _ => panic!("the replay ends with its last event"),
        }
      }
    }
  }

  fn replayed(&mut self, events: &[KernelArc<PersistentRepr>], highest: u64) {
    let Answer::Replayed { persistence_id, .. } = &self.seen.answer else {
      panic!("a replay was asked for");
    };
    let persistence_id = persistence_id.clone();
    let shown = events.iter().map(|event| {
      let place = Place { persistence_id: persistence_id.clone(), number: event.sequence_nr };
      Shown { number: event.sequence_nr, event: kind_of(&event.payload, &place) }
    });
    let shown = shown.collect();
    self.seen.answer = Answer::Replayed { persistence_id, shown, highest };
  }

  fn replay(&mut self, persistence_id: String, from: u64, up_to: u64, max: u64) {
    self.seen.answer = Answer::Replayed { persistence_id: persistence_id.clone(), shown: Vec::new(), highest: 0 };
    let persistent_actor = self.listener.clone();
    self.ask(ReplayMessages {
      from_sequence_nr: from,
      to_sequence_nr: bound(up_to),
      max: bound(max),
      persistence_id,
      persistent_actor,
    });
  }
}

fn tag_of(number: u64) -> String {
  format!("tag-{number}")
}

fn published(operation: &InmemJournalOperation) -> Operation {
  match operation {
    | InmemJournalOperation::Write { event, tags, persistence_id, sequence_nr } => {
      assert_eq!(*tags, [tag_of(*sequence_nr)], "the operation has the tags of the event");
      let place = Place { persistence_id: persistence_id.to_string(), number: *sequence_nr };
      let event = kind_of(event, &place);
      Operation::Wrote { persistence_id: place.persistence_id, number: place.number, event }
    },
    | InmemJournalOperation::Delete { persistence_id, to_sequence_nr } => {
      Operation::Removed { persistence_id: persistence_id.to_string(), up_to: *to_sequence_nr }
    },
  }
}

#[derive(Default)]
struct Inmem {
  world: Option<World>,
}

impl ReplayDriver for Inmem {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if action == "Init" {
      let serialization: Serialization = pick(step, "serialization");
      self.world = Some(World::new(serialization == Serialization::Tested));
      return Ok(());
    }
    let world = self.world.as_mut().expect("a run starts with `Init`");
    let id: String = pick(step, "persistenceId");
    match action {
      | "Write" => {
        let kinds = [pick(step, "first"), pick(step, "second")];
        world.write(&id, &kinds[..pick(step, "count")]);
      },
      | "Delete" => {
        let (to_sequence_nr, persistent_actor) = (bound(pick(step, "upTo")), world.listener.clone());
        world.ask(DeleteMessagesTo { persistence_id: id, to_sequence_nr, persistent_actor });
      },
      | "Replay" => world.replay(id, pick(step, "from"), pick(step, "upTo"), pick(step, "max")),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().expect("a run starts with `Init`").seen.clone())
  }
}

impl Driver for Inmem {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Inmem> for Seen {
  fn from_driver(driver: &Inmem) -> QuintResult<Self> {
    driver.observe_state()
  }
}

const RUNS: &[(&str, usize)] = &[
  ("publishWritesTest", 3),
  ("publishDeletesTest", 6),
  ("deletionStopsAtTheHighestTest", 5),
  ("untestedEventsAreKeptAsTheyAreTest", 3),
  ("testedEventsFailTheirWriteTest", 5),
  ("replayKeepsItsBoundsTest", 6),
];

const WALKS: Walks<'_> = Walks { edits: &[], step: "step", count: 40, steps: 10 };

/// Each walk also has its first state.
const STATES_OF_WALKS: usize = WALKS.count * (WALKS.steps + 1);

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugWriteIsNotPublished",
    run: "publishWritesTest",
    edits: &[(
      "published: s.published.append(Wrote({ persistenceId: id, number: number, event: event })),",
      "published: s.published,",
    )],
    violates: ("everyStoredEventIsPublished", "write"),
    diverges: r#"publishWritesTest step 1 Write.published: expected [], got [{"tag":"Wrote","value":{"event":{"tag":"Readable"},"number":1,"persistenceId":"p1"}}]"#,
  },
  Mutant {
    name: "BugUntestedEventIsSerialized",
    run: "untestedEventsAreKeptAsTheyAreTest",
    edits: &[("serialization == Untested or event == Readable", "event == Readable")],
    violates: ("onlyTestedEventsAreRefused", "write"),
    diverges: r#"untestedEventsAreKeptAsTheyAreTest step 1 Write.answer: expected {"tag":"Failed"}, got {"tag":"Written","value":2}"#,
  },
  Mutant {
    name: "BugTestedEventIsNotReadBack",
    run: "testedEventsFailTheirWriteTest",
    edits: &[("serialization == Untested or event == Readable", "serialization == Untested or event != Unregistered")],
    violates: ("onlyTestedEventsAreRefused", "write"),
    diverges: r#"testedEventsFailTheirWriteTest step 2 Write.answer: expected {"tag":"Written","value":2}, got {"tag":"Failed"}"#,
  },
  Mutant {
    name: "BugFailureTakesTheEventsBefore",
    run: "testedEventsFailTheirWriteTest",
    edits: &[("{ ...added(s, id, first), answer: Failed }", "{ ...s, answer: Failed }")],
    violates: ("failuresKeepTheEventsBefore", "write"),
    diverges: r#"testedEventsFailTheirWriteTest step 2 Write.published: expected [], got [{"tag":"Wrote","value":{"event":{"tag":"Readable"},"number":1,"persistenceId":"p1"}}]"#,
  },
  Mutant {
    name: "BugDeletionPublishesTheRequest",
    run: "deletionStopsAtTheHighestTest",
    edits: &[(
      "append(Removed({ persistenceId: id, upTo: last }))",
      "append(Removed({ persistenceId: id, upTo: upTo }))",
    )],
    violates: ("deletionsStopAtTheHighest", "deleteUpTo"),
    diverges: r#"deletionStopsAtTheHighestTest step 2 Delete.published: expected [{"tag":"Wrote","value":{"event":{"tag":"Readable"},"number":1,"persistenceId":"p1"}},{"tag":"Removed","value":{"persistenceId":"p1","upTo":9}}], got [{"tag":"Wrote","value":{"event":{"tag":"Readable"},"number":1,"persistenceId":"p1"}},{"tag":"Removed","value":{"persistenceId":"p1","upTo":1}}]"#,
  },
  Mutant {
    name: "BugDeletionKeepsTheLast",
    run: "publishDeletesTest",
    edits: &[("select(e => e.number > last)", "select(e => e.number >= last)")],
    violates: ("deletedEventsAreGone", "deleteUpTo"),
    diverges: r#"publishDeletesTest step 5 Replay.answer: expected {"tag":"Replayed","value":{"highest":3,"persistenceId":"p2","shown":[{"event":{"tag":"Readable"},"number":2},{"event":{"tag":"Readable"},"number":3}]}}, got {"tag":"Replayed","value":{"highest":3,"persistenceId":"p2","shown":[{"event":{"tag":"Readable"},"number":3}]}}"#,
  },
  Mutant {
    name: "BugReplayIgnoresItsLimit",
    run: "replayKeepsItsBoundsTest",
    edits: &[("shown.slice(0, smaller(max, shown.length()))", "shown")],
    violates: ("replaysKeepTheirBounds", "replay"),
    diverges: r#"replayKeepsItsBoundsTest step 4 Replay.answer: expected {"tag":"Replayed","value":{"highest":3,"persistenceId":"p1","shown":[{"event":{"tag":"Unregistered"},"number":2},{"event":{"tag":"Readable"},"number":3}]}}, got {"tag":"Replayed","value":{"highest":3,"persistenceId":"p1","shown":[{"event":{"tag":"Unregistered"},"number":2}]}}"#,
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn inmem_journal_follows_the_model() {
  replay_mbt(SPEC, RUNS, Inmem::default);
  assert_eq!(run_mbt(SPEC, &WALKS, Inmem::default()), Ok(STATES_OF_WALKS));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn inmem_journal_rejects_each_broken_model() {
  assert_rejects_mutants(SPEC, MUTANTS, Inmem::default);
}

#[test]
fn inmem_journal_follows_the_cached_runs() {
  replay_cached_runs(SPEC, &[RUNS, &[(WALKS.step, STATES_OF_WALKS)]].concat(), Inmem::default);
}

#[test]
fn inmem_journal_rejects_each_cached_mutant() {
  assert_rejects_cached_mutants(SPEC, MUTANTS, Inmem::default);
}
