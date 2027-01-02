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
//! messages, and to one that does not. A message goes to one actor, to the two subscribers of the
//! event stream, or to a router (#3708).
//!
//! Each `start` starts a system of its own with the settings of the model.
//!
//! The walks run twice: on a system that the test drives by hand, and on worker threads that only the
//! dispatchers hand work to, where a mailbox that nobody schedules would leave its message (#3709).

mod support {
  mod replay_trail;
  mod worker_threads;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use worker_threads::WorkerThreads;
}

use std::any::Any;
use std::array;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{configuration::LoggingSettings, ActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogLevel, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, NoSerializationVerificationNeeded, PoisonPill, Props, UnhandledMessage,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::management::{GetRoutees, Routees};
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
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

use support::{differences_after, Compared, Differences, Fields, Trail, WorkerThreads};

const SPEC: &str = "../kernel/specs/interface/serialize_messages_verification_contract.qnt";
const MODEL: &str = "serialize_messages_verification_contract";
/// The number of walks of each step of the model, and the steps of each walk.
const WALKS: (usize, usize) = (100, 11);
/// The steps of the model whose walks meet every case together.
const MODEL_STEPS: [&str; 3] = ["step", "stepOfSends", "stepOfTheOthers"];
/// The combinations of three settings with eight payloads, sent alone, sent in a letter and published
/// in one, and with a management message to a router that runs and to one that has stopped. Under two
/// of these settings either of the two comes back as a text, which is sent again.
const CASES: usize = 2 * 2 * 2 * (8 * 3 + 2) + 2 * 2;

const CODEC: &str = "replay.Codec";
const WRITABLE: &str = "replay.Writable";
const WRITER_THROWS: &str = "replay.WriterThrows";
const READER_THROWS: &str = "replay.ReaderThrows";
const PEKKO_SERIALIZABLE: &str = "org.apache.pekko.PekkoSerializable";
const JAVA_SERIALIZABLE: &str = "replay.JavaSerializable";
const GET_ROUTEES: &str = "org.apache.pekko.routing.GetRoutees";
const TEXT_NAME: &str = "replay.Text";
/// What the reader makes of a management message.
const TEXT: &str = "read back as text";

/// Who runs the mailboxes of the system.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Drive {
  /// The test, with `run_until_idle`.
  ByHand,
  /// Worker threads, which get their work from the dispatchers alone.
  OnThreads,
}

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
    match manifest.map(SerializableType::name) {
      | Some(WRITABLE) => Ok(Message::new(Writable(true))),
      | Some(GET_ROUTEES | TEXT_NAME) => Ok(Message::new(TEXT)),
      | _ => panic!("the reader panics"),
    }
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

/// The message that the logged errors have.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Report {
  Silent,
  TheSent,
  NothingOfIt,
}

/// What became of a management message.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Handled {
  NotManaged,
  Answered,
  Refused,
  TurnedAway,
  TakenByARoutee,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  written: usize,
  arrived: Arrival,
  second: Arrival,
  as_any: bool,
  errors: usize,
  reported: Report,
  handled: Handled,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("written", self.written.to_string()),
      ("arrived", format!("{:?}", self.arrived)),
      ("second", format!("{:?}", self.second)),
      ("asAny", self.as_any.to_string()),
      ("errors", self.errors.to_string()),
      ("reported", format!("{:?}", self.reported)),
      ("handled", format!("{:?}", self.handled)),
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

/// How a message leaves.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Way {
  Alone(Payload),
  InALetter(Payload),
  Published(Payload),
  Managed,
  ManagedTooLate,
  /// What came back from the management message before it, in the event of the way named here.
  SentAgain(Back),
}

/// How a management message came back.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Back {
  Unhandled,
  InALetter,
}

/// The messages that somebody got.
type Kept = Arc<Mutex<Vec<Message>>>;

fn take(kept: &Kept) -> Vec<Message> {
  kept.lock().expect("the messages").drain(..).collect()
}

/// Whether the system verifies its messages, exempts those of Pekko, and warns of the Java serializer.
type Rules = (bool, bool, bool);

struct World {
  system: ActorSystem,
  /// The workers of a system that runs [on threads](Drive::OnThreads).
  workers: Option<WorkerThreads>,
  rules: Rules,
  receivers: [ActorRef; 2],
  received: [Kept; 2],
  logged: Kept,
  router: ActorRef,
  /// A router that has stopped.
  stopped: ActorRef,
  /// Hears the answer to a management message.
  asker: ActorRef,
  routed: Kept,
  answers: Kept,
  unhandled: Kept,
  /// Hears the dead letters of the stopped router.
  turned_away: (ActorRef, Kept),
  /// What the last management message was read back as, taken from the event that told of it.
  given_back: Option<(Back, Message)>,
  written: Arc<AtomicUsize>,
}

impl World {
  fn start(rules: Rules, drive: Drive) -> Self {
    let (verifies, exempts_pekko, warns_of_java) = rules;
    let written = Arc::<AtomicUsize>::default();
    let counted = Arc::clone(&written);
    let types = SerializationSetup::new(|cx| {
      cx.types().register::<Writable>(WRITABLE);
      cx.types().register::<WriterThrows>(WRITER_THROWS);
      cx.types().register::<ReaderThrows>(READER_THROWS);
      cx.types().register_no_verification::<Marked>("replay.Marked").expect("the name is free");
      cx.types().register::<PekkoNamed>("org.apache.pekko.PekkoNamed");
      cx.types().register::<PekkoSerializable>(PEKKO_SERIALIZABLE);
      cx.types().register::<JavaSerializable>(JAVA_SERIALIZABLE);
      cx.types().register::<GetRoutees>(GET_ROUTEES);
      cx.types().register::<&'static str>(TEXT_NAME);
      for name in [PEKKO_SERIALIZABLE, JAVA_SERIALIZABLE] {
        cx.types().declare_subclass(name, "java.io.Serializable");
      }
      Vec::new()
    })
    .with_named_factory(CODEC, move |_| Arc::new(Codec(Arc::clone(&counted))));
    let settings = [WRITABLE, WRITER_THROWS, READER_THROWS, GET_ROUTEES, TEXT_NAME]
      .into_iter()
      .fold(SerializationSettings::default().with_serializer("codec", CODEC), |settings, name| {
        settings.with_binding(name, "codec")
      })
      .with_serialize_messages(verifies)
      .with_warn_about_java_serializer_usage(warns_of_java);
    let settings = if exempts_pekko { settings } else { settings.with_no_verification_prefixes(&[]) };
    let setup = ActorSystemSetup::empty()
      .with_setup(settings)
      .with_setup(types)
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
      .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off));
    let workers = (drive == Drive::OnThreads).then(WorkerThreads::new);
    let setup = workers.iter().fold(setup, |setup, workers| workers.run(setup));
    let mut system = ActorSystem::with_setup("SerializeMessages", Arc::new(ChannelBoundary::new()), setup);
    let [first, second, logged, routed, answers, unhandled, letters] = array::from_fn(|_| Kept::default());
    let mut keeper = |kept: &Kept, router: Option<RouterConfig>| {
      let kept = Arc::clone(kept);
      let props = Props::new(move || Keeper(Arc::clone(&kept)));
      system.actor_of(router.into_iter().fold(props, Props::with_router))
    };
    let receivers = [keeper(&first, None), keeper(&second, None)];
    let listener = keeper(&logged, None);
    let [router, stopped] = [0, 1].map(|_| keeper(&routed, Some(RouterConfig::new(PoolKind::RoundRobin, 1))));
    stopped.tell(PoisonPill, stopped.no_sender());
    let listeners = [("asker", &answers), ("refusals", &unhandled), ("letters", &letters)];
    let [asker, refusals, turning_away] = listeners.map(|(name, kept)| {
      let kept = Arc::clone(kept);
      system.downgrade().function_ref(name, move |_, message| kept.lock().expect("the messages").push(message))
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
    system.event_stream().subscribe(Some(refusals), EventClass::of::<UnhandledMessage>());
    for receiver in &receivers {
      system.event_stream().subscribe(Some(receiver.clone()), EventClass::of::<DeadLetter>());
    }
    let received = [first, second];
    let turned_away = (turning_away, letters);
    let mut world = Self {
      system,
      workers,
      rules,
      receivers,
      received,
      logged,
      router,
      stopped,
      asker,
      routed,
      answers,
      unhandled,
      turned_away,
      given_back: None,
      written,
    };
    world.settle();
    world
  }

  /// Returns when no mailbox has anything left. Worker threads get no help with that.
  fn settle(&mut self) {
    match &self.workers {
      | Some(workers) => workers.wait_for_rest(),
      | None => self.system.run_until_idle(),
    }
  }

  /// Lets the listener of the stopped router hear the dead letters in place of the receivers, whose
  /// sends would be checked, or the other way round.
  fn hear_the_stopped_router(&self, hears: bool) {
    let (stream, topic) = (self.system.event_stream(), EventClass::of::<DeadLetter>());
    let listener = Some(self.turned_away.0.clone());
    if hears {
      for receiver in &self.receivers {
        stream.unsubscribe(Some(receiver.clone()), topic);
      }
      stream.subscribe(listener, topic);
    } else {
      stream.unsubscribe(listener, topic);
      for receiver in &self.receivers {
        stream.subscribe(Some(receiver.clone()), topic);
      }
    }
  }

  fn send(&mut self, way: Way) -> Observed {
    self.written.store(0, Ordering::SeqCst);
    let given_back = self.given_back.take();
    let receiver = &self.receivers[0];
    let nobody = receiver.no_sender();
    let letter = |payload: Payload| DeadLetter::from_message(payload.message(), nobody.clone(), receiver.clone());
    match way {
      | Way::Alone(payload) => Self::send_alone(receiver, payload),
      | Way::InALetter(payload) => receiver.tell(letter(payload), nobody),
      | Way::Published(payload) => self.system.event_stream().publish(letter(payload)),
      | Way::Managed => self.router.tell(GetRoutees, self.asker.clone()),
      | Way::ManagedTooLate => {
        self.hear_the_stopped_router(true);
        self.stopped.tell(GetRoutees, self.asker.clone());
      },
      | Way::SentAgain(_) => {
        let (_, message) = given_back.expect("the last management message came back");
        self.router.tell(message, self.asker.clone());
      },
    }
    self.settle();
    if way == Way::ManagedTooLate {
      self.hear_the_stopped_router(false);
    }
    let logged = take(&self.logged);
    let received = self.received.each_ref().map(take);
    let [arrived, second] = received.each_ref().map(|received| Self::arrival(received, way));
    let letters: Vec<_> = received.iter().flatten().filter_map(Message::downcast_ref::<DeadLetter>).collect();
    Observed {
      written: self.written.load(Ordering::SeqCst),
      arrived,
      second,
      as_any: !letters.is_empty() && letters.into_iter().all(Self::is_read_as_any),
      errors: logged.len(),
      reported: Self::reported(&logged, way),
      handled: self.handled(way),
    }
  }

  fn send_alone(receiver: &ActorRef, payload: Payload) {
    let nobody = receiver.no_sender();
    match payload {
      | Payload::Writable => receiver.tell(Writable(false), nobody),
      | Payload::Unbound => receiver.tell(Unbound(false), nobody),
      | Payload::WriterThrows => receiver.tell(WriterThrows(false), nobody),
      | Payload::ReaderThrows => receiver.tell(ReaderThrows(false), nobody),
      | Payload::Marked => receiver.tell(Marked(false), nobody),
      | Payload::PekkoNamed => receiver.tell(PekkoNamed(false), nobody),
      | Payload::PekkoSerializable => receiver.tell(PekkoSerializable(false), nobody),
      | Payload::JavaSerializable => receiver.tell(JavaSerializable(false), nobody),
    }
  }

  /// Whether the message of a letter, as `Any`, is a message of the model.
  fn is_read_as_any(letter: &DeadLetter) -> bool {
    let of_any = letter.message().inspect_payload(Any::type_id);
    Payload::of(letter.message()).is_some_and(|(payload, _)| payload.message().inspect_payload(Any::type_id) == of_any)
  }

  fn handled(&mut self, way: Way) -> Handled {
    let places = [&self.routed, &self.answers, &self.unhandled, &self.turned_away.1].map(take);
    if way.payload().is_some() {
      assert!(places.iter().all(Vec::is_empty), "the router got a message that nobody sent to it");
      return Handled::NotManaged;
    }
    match places.each_ref().map(Vec::as_slice) {
      | [[message], [], [], []] => {
        assert_eq!(message.downcast_ref::<&str>(), Some(&TEXT), "a routee has the text");
        Handled::TakenByARoutee
      },
      | [[], [answer], [], []] if answer.is::<Routees>() => Handled::Answered,
      | [[], [], [event], []] => {
        let event = event.downcast_ref::<UnhandledMessage>().expect("an unhandled message");
        assert_eq!(event.message().downcast_ref::<&str>(), Some(&TEXT), "the head has what was read");
        assert_eq!(event.recipient(), &self.router);
        self.given_back = Some((Back::Unhandled, event.message().clone()));
        Handled::Refused
      },
      | [[], [], [], [letter]] => {
        let letter = letter.downcast_ref::<DeadLetter>().expect("a dead letter");
        let was_read = self.written.load(Ordering::SeqCst) == 1;
        assert_eq!(letter.message().is::<&str>(), was_read, "the letter has what was read, if it was read");
        assert_eq!(letter.recipient(), &self.stopped);
        self.given_back = Some((Back::InALetter, letter.message().clone()));
        Handled::TurnedAway
      },
      | places => panic!("one place for a message to a router: {places:?}"),
    }
  }

  fn arrival(received: &[Message], way: Way) -> Arrival {
    let message = match received {
      | [] => return Arrival::Nothing,
      | [message] => message,
      | more => panic!("one message arrived {} times", more.len()),
    };
    let letter = message.downcast_ref::<DeadLetter>();
    let (payload, copied) = Payload::of(letter.map_or(message, DeadLetter::message)).expect("a message of the model");
    assert_eq!(Some(payload), way.payload(), "the type of the message stays");
    Arrival::Arrived { copied, in_dead_letter: letter.is_some() }
  }

  /// Each logged cause has the message that failed, without a letter around it, and the reason.
  fn reported(logged: &[Message], way: Way) -> Report {
    let failures = logged.iter().map(|event| {
      let cause = event.downcast_ref::<Error>().and_then(Error::cause).expect("an error with a cause");
      let failure = (*cause).downcast_ref::<SerializationCheckFailed>().expect("the failure of the check");
      let sent = way.payload().expect("a management message does not fail");
      let reason = match sent {
        | Payload::WriterThrows => SerializationErrorKind::IllegalState,
        | Payload::ReaderThrows => SerializationErrorKind::Other,
        | Payload::JavaSerializable => SerializationErrorKind::JavaSerializationDisabled,
        | _ => SerializationErrorKind::NotSerializable,
      };
      assert_eq!(failure.cause().kind(), reason, "{sent:?}");
      Payload::of(failure.message()) == Some((sent, false))
    });
    match failures.collect::<Vec<_>>().as_slice() {
      | [] => Report::Silent,
      | failures if failures.iter().all(|names_the_sent| *names_the_sent) => Report::TheSent,
      | _ => Report::NothingOfIt,
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    if self.workers.is_some() {
      drop(self.system.terminate().try_await_result(WorkerThreads::limit()));
    }
  }
}

impl Way {
  fn payload(self) -> Option<Payload> {
    match self {
      | Self::Alone(payload) | Self::InALetter(payload) | Self::Published(payload) => Some(payload),
      | Self::Managed | Self::ManagedTooLate | Self::SentAgain(_) => None,
    }
  }
}

/// The settings and the messages that a replay compared.
type Compares = BTreeSet<(Rules, Way)>;

struct Verification {
  drive: Drive,
  trail: Rc<RefCell<Trail>>,
  compares: Rc<RefCell<Compares>>,
  world: Option<World>,
  last: Observed,
}

const NOTHING_SENT: Observed = Observed {
  written: 0,
  arrived: Arrival::Nothing,
  second: Arrival::Nothing,
  as_any: false,
  errors: 0,
  reported: Report::Silent,
  handled: Handled::NotManaged,
};

impl Verification {
  fn send(&mut self, way: Way) {
    let world = self.world.as_mut().expect("a started system");
    self.last = world.send(way);
    self.compares.borrow_mut().insert((world.rules, way));
  }
}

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
        self.world = Some(World::start(rules, self.drive));
      },
      | "rest" => {},
      | "manage" | "mutantManagedReachesARoutee" => self.send(Way::Managed),
      | "manageTooLate" => self.send(Way::ManagedTooLate),
      | "sendAgain" | "mutantTextStaysWithTheHead" => {
        let given_back = self.world.as_ref().and_then(|world| world.given_back.as_ref());
        let (back, _) = given_back.ok_or_else(|| io::Error::other("no management message came back"))?;
        self.send(Way::SentAgain(*back));
      },
      | "publish" | "mutantLaterReaderFindsNothing" => self.send(Way::Published(picked(step, "payload")?)),
      | send if send == "send" || send.starts_with("mutant") => {
        let Letter { payload, in_dead_letter } = picked(step, "letter")?;
        self.send(if in_dead_letter { Way::InALetter(payload) } else { Way::Alone(payload) });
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
fn replay(step: &str, drive: Drive, mode: ReplayMode) -> (Compares, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let compares = Rc::<RefCell<Compares>>::default();
  let driver =
    Verification { drive, trail: Rc::clone(&trail), compares: Rc::clone(&compares), world: None, last: NOTHING_SENT };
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
  .unwrap_or_else(|error| panic!("{step} stopped the replay {drive:?}: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, WALKS.0 * (WALKS.1 + 1), "{step}: every step of every walk is replayed");
  (compares.take(), differences)
}

fn assert_matches_the_model(drive: Drive, mode: ReplayMode) {
  let mut compares = Compares::new();
  for step in MODEL_STEPS {
    let (compared, differences) = replay(step, drive, mode);
    assert!(differences.is_empty(), "the system left `{step}` {drive:?}: {differences:#?}");
    compares.extend(compared);
  }
  assert_eq!(compares.len(), CASES, "each message, in each way, under each setting: {compares:?}");
}

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// The system leaves each broken model at the broken action.
fn assert_rejects_each_broken_model(drive: Drive, mode: ReplayMode) {
  let arrived = |copied, in_dead_letter| format!("{:?}", Arrival::Arrived { copied, in_dead_letter });
  let [sent, sent_in_letter] = [false, true].map(|in_letter| arrived(false, in_letter));
  let [copy, copy_in_letter] = [false, true].map(|in_letter| arrived(true, in_letter));
  let silent = ("errors", "0", "1");
  let unnamed = ("reported", "Silent", "TheSent");
  // What does not arrive in a letter is not read as `Any` either.
  let [gone, back] = [("asAny", "true", "false"), ("asAny", "false", "true")];
  let [checked, named] = [("errors", "1", "0"), ("reported", "TheSent", "Silent")];
  let refused: Ways<'_> = &[
    &[("arrived", "Nothing", &*sent), checked, named],
    &[("arrived", "Nothing", &*sent_in_letter), back, checked, named],
  ];
  let expected: [(&str, Ways<'_>); 14] = [
    (
      "SettingIsIgnored",
      &[
        &[("written", "1", "0"), ("arrived", &*copy, &*sent)],
        &[("written", "1", "0"), ("arrived", &*copy_in_letter, &*sent_in_letter)],
      ],
    ),
    ("MarkerIsIgnored", refused),
    ("PrefixIsIgnored", refused),
    ("TheSentArrives", &[&[("arrived", &*sent, &*copy)], &[("arrived", &*sent_in_letter, &*copy_in_letter)]]),
    ("TheFailedArrives", &[&[("arrived", &*sent, "Nothing")], &[("arrived", &*sent_in_letter, "Nothing"), gone]]),
    ("FailureIsNotLogged", &[&[silent, unnamed]]),
    ("DeadLetterStaysClosed", &[&[("arrived", &*sent_in_letter, "Nothing"), gone, silent, unnamed]]),
    ("JavaIsNotSkipped", refused),
    (
      "JavaIsAlwaysSkipped",
      &[
        &[("arrived", &*sent, "Nothing"), silent, unnamed],
        &[("arrived", &*sent_in_letter, "Nothing"), gone, silent, unnamed],
      ],
    ),
    ("LaterReaderFindsNothing", &[&[("written", "1", "2"), ("second", "Nothing", &*copy_in_letter)]]),
    ("FailureLosesTheMessage", &[&[("reported", "NothingOfIt", "TheSent")]]),
    ("ManagedReachesARoutee", &[&[("handled", "TakenByARoutee", "Refused")]]),
    ("TextStaysWithTheHead", &[&[("written", "0", "1"), ("handled", "Refused", "TakenByARoutee")]]),
    ("AnyIsLost", &[&[back]]),
  ];
  for (mutant, found) in expected {
    let differences = replay(&format!("mutantStep{mutant}"), drive, mode).1;
    let action = format!("mutant{mutant}");
    let expected: Differences = found.iter().flat_map(|found| differences_after(&action, found)).collect();
    assert_eq!(differences, expected, "{mutant} {drive:?}: the action and the fields in which the system differs");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn verified_sends_match_quint_spec() {
  assert_matches_the_model(Drive::ByHand, mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn verified_sends_reject_each_mutant() {
  assert_rejects_each_broken_model(Drive::ByHand, mode_of_the_run());
}

#[test]
fn verified_sends_match_cached_walks() {
  assert_matches_the_model(Drive::ByHand, ReplayMode::Cache);
}

#[test]
fn verified_sends_reject_each_cached_mutant() {
  assert_rejects_each_broken_model(Drive::ByHand, ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn verified_sends_match_quint_spec_on_threads() {
  assert_matches_the_model(Drive::OnThreads, mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn verified_sends_reject_each_mutant_on_threads() {
  assert_rejects_each_broken_model(Drive::OnThreads, mode_of_the_run());
}

#[test]
fn verified_sends_match_cached_walks_on_threads() {
  assert_matches_the_model(Drive::OnThreads, ReplayMode::Cache);
}

#[test]
fn verified_sends_reject_each_cached_mutant_on_threads() {
  assert_rejects_each_broken_model(Drive::OnThreads, ReplayMode::Cache);
}
