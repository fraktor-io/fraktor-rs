// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `serialize_messages_verification_contract.qnt` on real actors (#67): what an actor gets,
//! what a serializer writes and what is logged for each message to a system that verifies its
//! messages, and to one that does not.
//!
//! Each `start` starts a system of its own with the settings of the model.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::logging::Error;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, NoSerializationVerificationNeeded, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::serialization::setup::SerializationSetup;
use fraktor_actor_kernel::kernel::serialization::{
  verification::SerializationCheckFailed, DeserializeContext, SerializableType, SerializationError,
  SerializationErrorKind, SerializationSettings, Serializer, SerializerId,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/serialize_messages_verification_contract.qnt";
const MODEL: &str = "serialize_messages_verification_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (100, 11);
/// The combinations of three settings, eight payloads and the letter around each.
const CASES: usize = 2 * 2 * 2 * 8 * 2;

const CODEC: &str = "replay.Codec";
const WRITABLE: &str = "replay.Writable";
const WRITER_THROWS: &str = "replay.WriterThrows";
const READER_THROWS: &str = "replay.ReaderThrows";
const PEKKO_SERIALIZABLE: &str = "org.apache.pekko.PekkoSerializable";
const JAVA_SERIALIZABLE: &str = "replay.JavaSerializable";

/// A message of its own type for each payload of the model. It knows whether a serializer read it.
struct Writable(bool);
struct Unbound(bool);
struct WriterThrows(bool);
struct ReaderThrows(bool);
struct Marked(bool);
struct PekkoNamed(bool);
struct PekkoSerializable(bool);
struct JavaSerializable(bool);

impl NoSerializationVerificationNeeded for Marked {}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Payload {
  Writable,
  Unbound,
  WriterThrows,
  ReaderThrows,
  Marked,
  PekkoNamed,
  PekkoSerializable,
  JavaSerializable,
}

impl Payload {
  fn message(self) -> Message {
    match self {
      | Self::Writable => Message::new(Writable(false)),
      | Self::Unbound => Message::new(Unbound(false)),
      | Self::WriterThrows => Message::new(WriterThrows(false)),
      | Self::ReaderThrows => Message::new(ReaderThrows(false)),
      | Self::Marked => Message::new(Marked(false)),
      | Self::PekkoNamed => Message::new(PekkoNamed(false)),
      | Self::PekkoSerializable => Message::new(PekkoSerializable(false)),
      | Self::JavaSerializable => Message::new(JavaSerializable(false)),
    }
  }

  /// Reads a payload, and whether it is what a serializer read.
  fn of(message: &Message) -> Option<(Self, bool)> {
    let read = |payload, copied: Option<bool>| copied.map(|copied| (payload, copied));
    read(Self::Writable, message.downcast_ref::<Writable>().map(|it| it.0))
      .or_else(|| read(Self::Unbound, message.downcast_ref::<Unbound>().map(|it| it.0)))
      .or_else(|| read(Self::WriterThrows, message.downcast_ref::<WriterThrows>().map(|it| it.0)))
      .or_else(|| read(Self::ReaderThrows, message.downcast_ref::<ReaderThrows>().map(|it| it.0)))
      .or_else(|| read(Self::Marked, message.downcast_ref::<Marked>().map(|it| it.0)))
      .or_else(|| read(Self::PekkoNamed, message.downcast_ref::<PekkoNamed>().map(|it| it.0)))
      .or_else(|| read(Self::PekkoSerializable, message.downcast_ref::<PekkoSerializable>().map(|it| it.0)))
      .or_else(|| read(Self::JavaSerializable, message.downcast_ref::<JavaSerializable>().map(|it| it.0)))
  }
}

/// Counts what it writes. One type fails with an error, and another with a panic.
struct Codec(Arc<AtomicUsize>);

impl Serializer for Codec {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9001)
  }

  fn class_name(&self) -> &str {
    CODEC
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    if message.is::<WriterThrows>() {
      return Err(SerializationError::new(SerializationErrorKind::IllegalState, "the writer fails"));
    }
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    assert_eq!(manifest.map(SerializableType::name), Some(WRITABLE), "the reader panics");
    Ok(Message::new(Writable(true)))
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Arrival {
  Nothing,
  #[serde(rename_all = "camelCase")]
  Arrived {
    copied: bool,
    in_dead_letter: bool,
  },
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Observed {
  written: usize,
  arrived: Arrival,
  errors: usize,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("written", self.written.to_string()),
      ("arrived", format!("{:?}", self.arrived)),
      ("errors", self.errors.to_string()),
    ]
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Letter {
  payload: Payload,
  in_dead_letter: bool,
}

/// Keeps what it receives.
struct Keeper(Arc<Mutex<Vec<Message>>>);

impl Actor for Keeper {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("the messages").push(message);
    Ok(())
  }
}

/// Whether the system verifies its messages, exempts those of Pekko, and warns of the Java serializer.
type Rules = (bool, bool, bool);

struct World {
  system: ActorSystem,
  rules: Rules,
  receiver: ActorRef,
  received: Arc<Mutex<Vec<Message>>>,
  logged: Arc<Mutex<Vec<Message>>>,
  written: Arc<AtomicUsize>,
}

impl World {
  fn start(rules: Rules) -> Self {
    let (verifies, exempts_pekko, warns_of_java) = rules;
    let written = Arc::<AtomicUsize>::default();
    let counted = Arc::clone(&written);
    let types = SerializationSetup::new(|cx| {
      cx.types().register::<Writable>(WRITABLE);
      cx.types().register::<WriterThrows>(WRITER_THROWS);
      cx.types().register::<ReaderThrows>(READER_THROWS);
      cx.types().register_no_verification::<Marked>("replay.Marked");
      cx.types().register::<PekkoNamed>("org.apache.pekko.PekkoNamed");
      cx.types().register::<PekkoSerializable>(PEKKO_SERIALIZABLE);
      cx.types().register::<JavaSerializable>(JAVA_SERIALIZABLE);
      for name in [PEKKO_SERIALIZABLE, JAVA_SERIALIZABLE] {
        cx.types().declare_subclass(name, "java.io.Serializable");
      }
      Vec::new()
    })
    .with_named_factory(CODEC, move |_| Arc::new(Codec(Arc::clone(&counted))));
    let settings = [WRITABLE, WRITER_THROWS, READER_THROWS]
      .into_iter()
      .fold(SerializationSettings::default().with_serializer("codec", CODEC), |settings, name| {
        settings.with_binding(name, "codec")
      })
      .with_serialize_messages(verifies)
      .with_warn_about_java_serializer_usage(warns_of_java);
    let settings = if exempts_pekko { settings } else { settings.with_no_verification_prefixes(&[]) };
    let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(types);
    let mut system = ActorSystem::with_setup("SerializeMessages", Arc::new(ChannelBoundary::new()), setup);
    let (received, logged) = (Arc::<Mutex<Vec<_>>>::default(), Arc::<Mutex<Vec<_>>>::default());
    let mut keeper = |kept: &Arc<Mutex<Vec<Message>>>| {
      let kept = Arc::clone(kept);
      system.actor_of(Props::new(move || Keeper(Arc::clone(&kept))))
    };
    let (receiver, listener) = (keeper(&received), keeper(&logged));
    system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
    system.run_until_idle();
    Self { system, rules, receiver, received, logged, written }
  }

  fn send(&mut self, letter: Letter) -> Observed {
    self.written.store(0, Ordering::SeqCst);
    let nobody = self.receiver.no_sender();
    let message = letter.payload.message();
    if letter.in_dead_letter {
      let closed = DeadLetter::from_message(message, nobody.clone(), self.receiver.clone());
      self.receiver.tell(closed, nobody);
    } else {
      match letter.payload {
        | Payload::Writable => self.receiver.tell(Writable(false), nobody),
        | Payload::Unbound => self.receiver.tell(Unbound(false), nobody),
        | Payload::WriterThrows => self.receiver.tell(WriterThrows(false), nobody),
        | Payload::ReaderThrows => self.receiver.tell(ReaderThrows(false), nobody),
        | Payload::Marked => self.receiver.tell(Marked(false), nobody),
        | Payload::PekkoNamed => self.receiver.tell(PekkoNamed(false), nobody),
        | Payload::PekkoSerializable => self.receiver.tell(PekkoSerializable(false), nobody),
        | Payload::JavaSerializable => self.receiver.tell(JavaSerializable(false), nobody),
      }
    }
    self.system.run_until_idle();
    let received: Vec<_> = self.received.lock().expect("the messages").drain(..).collect();
    let logged: Vec<_> = self.logged.lock().expect("the errors").drain(..).collect();
    logged.iter().for_each(|error| Self::assert_names_the_failure(error, letter.payload));
    let arrived = match received.as_slice() {
      | [] => Arrival::Nothing,
      | [message] => Self::arrival(message, letter.payload),
      | more => panic!("one message arrived {} times", more.len()),
    };
    Observed { written: self.written.load(Ordering::SeqCst), arrived, errors: logged.len() }
  }

  fn arrival(message: &Message, sent: Payload) -> Arrival {
    let letter = message.downcast_ref::<DeadLetter>();
    let (payload, copied) = Payload::of(letter.map_or(message, DeadLetter::message)).expect("a message of the model");
    assert_eq!(payload, sent, "the type of the message stays");
    Arrival::Arrived { copied, in_dead_letter: letter.is_some() }
  }

  /// The logged cause has the message that failed, without a letter around it, and the reason.
  fn assert_names_the_failure(event: &Message, sent: Payload) {
    let cause = event.downcast_ref::<Error>().and_then(Error::cause).expect("an error with a cause");
    let failure = (*cause).downcast_ref::<SerializationCheckFailed>().expect("the failure of the check");
    assert_eq!(Payload::of(failure.message()), Some((sent, false)), "the message as it was sent");
    let reason = match sent {
      | Payload::WriterThrows => SerializationErrorKind::IllegalState,
      | Payload::ReaderThrows => SerializationErrorKind::Other,
      | Payload::JavaSerializable => SerializationErrorKind::JavaSerializationDisabled,
      | _ => SerializationErrorKind::NotSerializable,
    };
    assert_eq!(failure.cause().kind(), reason, "{sent:?}");
  }
}

/// The settings and the letters that a replay compared.
type Compares = BTreeSet<(Rules, Payload, bool)>;

struct Verification {
  trail: Rc<RefCell<Trail>>,
  compares: Rc<RefCell<Compares>>,
  world: Option<World>,
  last: Observed,
}

const NOTHING_SENT: Observed = Observed { written: 0, arrived: Arrival::Nothing, errors: 0 };

fn picked<T: for<'de> Deserialize<'de>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for Verification {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => (self.world, self.last) = (None, NOTHING_SENT),
      | "start" => {
        let rules = (picked(step, "verifies")?, picked(step, "exemptsPekko")?, picked(step, "warnsOfJava")?);
        self.world = Some(World::start(rules));
      },
      | "rest" => {},
      | send if send == "send" || send.starts_with("mutant") => {
        let letter: Letter = picked(step, "letter")?;
        let world = self.world.as_mut().expect("a started system");
        self.last = world.send(letter);
        self.compares.borrow_mut().insert((world.rules, letter.payload, letter.in_dead_letter));
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Compared::observed(self.last, &self.trail))
  }
}

impl State<Verification> for Compared<Observed> {
  fn from_driver(driver: &Verification) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Verification {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`. Returns what was compared, and where the system leaves the model.
fn replay(step: &str, mode: ReplayMode) -> (Compares, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let compares = Rc::<RefCell<Compares>>::default();
  let driver =
    Verification { trail: Rc::clone(&trail), compares: Rc::clone(&compares), world: None, last: NOTHING_SENT };
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: "0x67".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, WALKS.0 * (WALKS.1 + 1), "{step}: every step of every walk is replayed");
  (compares.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (compares, differences) = replay("step", mode);
  assert!(differences.is_empty(), "the system left the model: {differences:#?}");
  assert_eq!(compares.len(), CASES, "each message, alone and in a letter, under each setting: {compares:?}");
}

/// The system leaves each broken model at the broken action.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  let arrived = |copied, in_dead_letter| format!("{:?}", Arrival::Arrived { copied, in_dead_letter });
  let [sent, sent_in_letter] = [false, true].map(|in_letter| arrived(false, in_letter));
  let [copy, copy_in_letter] = [false, true].map(|in_letter| arrived(true, in_letter));
  let refused = [("arrived", "Nothing", &*sent), ("arrived", "Nothing", &*sent_in_letter), ("errors", "1", "0")];
  let expected: [(&str, &[_]); 9] = [
    (
      "SettingIsIgnored",
      &[("written", "1", "0"), ("arrived", &*copy, &*sent), ("arrived", &*copy_in_letter, &*sent_in_letter)],
    ),
    ("MarkerIsIgnored", &refused),
    ("PrefixIsIgnored", &refused),
    ("TheSentArrives", &[("arrived", &*sent, &*copy), ("arrived", &*sent_in_letter, &*copy_in_letter)]),
    ("TheFailedArrives", &[("arrived", &*sent, "Nothing"), ("arrived", &*sent_in_letter, "Nothing")]),
    ("FailureIsNotLogged", &[("errors", "0", "1")]),
    ("DeadLetterStaysClosed", &[("arrived", &*sent_in_letter, "Nothing"), ("errors", "0", "1")]),
    ("JavaIsNotSkipped", &refused),
    (
      "JavaIsAlwaysSkipped",
      &[("arrived", &*sent, "Nothing"), ("arrived", &*sent_in_letter, "Nothing"), ("errors", "0", "1")],
    ),
  ];
  for (mutant, fields) in expected {
    let differences = replay(&format!("mutantStep{mutant}"), mode).1;
    let expected = differences_after(&format!("mutant{mutant}"), fields);
    assert_eq!(differences, expected, "{mutant}: the action and the fields in which the system differs");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn verified_sends_match_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn verified_sends_reject_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn verified_sends_match_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn verified_sends_reject_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
