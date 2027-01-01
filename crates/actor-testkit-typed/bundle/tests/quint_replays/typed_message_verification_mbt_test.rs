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

//! Replays `serialize_messages_verification_contract.qnt` on typed messages (#3708).
//!
//! `fraktor-actor` replays the same walks on classic messages. A typed message lies in an envelope that
//! hands it out by value, so this replay asks the same of the envelope: every subscriber of a letter
//! gets the message, and an error has it.
//!
//! The walks run twice: on a system that the test drives by hand, and on worker threads that only the
//! dispatchers hand work to, where a mailbox that nobody schedules would leave its message (#3738).

use std::{
  any::{type_name, Any},
  array,
  collections::BTreeSet,
  convert::Infallible,
  io,
  ops::RangeFrom,
  result::Result as StdResult,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem as ClassicActorSystem},
    dead_letter::{DeadLetter as ClassicDeadLetter, DeadLetterLogLimit, DeadLetterSettings},
    logging::{Error, LogLevel, LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, NoSerializationVerificationNeeded, Props, UnhandledMessage,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  message::Message,
  routing::{
    management::{GetRoutees, Routees},
    router_config::{PoolKind, RouterConfig},
  },
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    verification::SerializationCheckFailed,
    DeserializeContext, SerializableType, SerializableTypes, SerializationError, SerializationErrorKind,
    SerializationSettings, Serializer, SerializerId,
  },
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  adapter::classic::ClassicActorSystemOps,
  behavior::Behaviors,
  eventstream::{DeadLetter, EventStream},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::TestKitSettings;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::{
  walks::{Divergence, Recorder, Walks},
  worker_pool::WorkerPool,
};

const SPEC: &str = "../../actor/kernel/specs/interface/serialize_messages_verification_contract.qnt";
const SEED: &str = "0x67";
/// The number of walks that meet every case, and of those of a broken model.
const WALKS: [usize; 2] = [400, 100];
const STEPS: usize = 11;

const JAVA: &str = "java.io.Serializable";
const GET_ROUTEES: &str = "org.apache.pekko.routing.GetRoutees";
/// An object of another class than the message that was written.
const TEXT: &str = "read back as text";

/// The payloads of the model, as the parameter of [`Sample`].
const WRITABLE: usize = 0;
const UNBOUND: usize = 1;
const WRITER_THROWS: usize = 2;
const READER_THROWS: usize = 3;
const MARKED: usize = 4;
const PEKKO_NAMED: usize = 5;
const PEKKO_SERIALIZABLE: usize = 6;
const JAVA_SERIALIZABLE: usize = 7;

/// A typed message for each payload. It knows whether a serializer read it.
#[derive(Clone)]
struct Sample<const PAYLOAD: usize> {
  copied: bool,
}

impl NoSerializationVerificationNeeded for Sample<MARKED> {}

/// An erased send that the serializer reads back as a retained `Sample<WRITABLE>`.
struct Original;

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

/// How the system comes by its typed messages.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Variant {
  /// The message is sent through `unsafe_upcast`, which hides its type.
  erased: bool,
  /// The serializer keeps a handle of what it reads.
  kept: bool,
}

impl Variant {
  /// Whether a failing reader gives an object of another class instead of a panic. The envelope of an
  /// erased message takes an object of any class, which then fails in the actor, as in Pekko.
  fn reads_another_class(self) -> bool {
    self.kept && !self.erased
  }
}

const VARIANTS: [Variant; 4] = [
  Variant { erased: false, kept: false },
  Variant { erased: false, kept: true },
  Variant { erased: true, kept: false },
  Variant { erased: true, kept: true },
];

/// Who runs the mailboxes of the system.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Drive {
  /// The test, with `run_until_idle`.
  ByHand,
  /// Worker threads, which get their work from the dispatchers alone.
  OnThreads,
}

struct Codec {
  written: Arc<AtomicUsize>,
  kept: Option<Message>,
  reads_another_class: bool,
}

impl Serializer for Codec {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9001)
  }

  fn class_name(&self) -> &str {
    "replay.Codec"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, message: &Message) -> StdResult<Vec<u8>, SerializationError> {
    self.written.fetch_add(1, Ordering::SeqCst);
    if message.is::<Sample<WRITER_THROWS>>() {
      return Err(SerializationError::new(SerializationErrorKind::IllegalState, "the writer fails"));
    }
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> StdResult<Message, SerializationError> {
    match (manifest.map(SerializableType::name), &self.kept) {
      | (Some("replay.Writable"), None) => Ok(Message::new(Sample::<WRITABLE> { copied: true })),
      | (Some("replay.Writable" | "replay.Original"), Some(kept)) => Ok(kept.clone()),
      | (Some(GET_ROUTEES), _) => Ok(Message::new(TEXT)),
      | _ if self.reads_another_class => Ok(Message::new(TEXT)),
      | _ => panic!("the reader panics"),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Arrival {
  Nothing,
  #[serde(rename_all = "camelCase")]
  Arrived {
    copied: bool,
    in_dead_letter: bool,
  },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Report {
  Silent,
  TheSent,
  NothingOfIt,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Handled {
  NotManaged,
  Answered,
  Refused,
  TakenByARoutee,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Observed {
  written: usize,
  arrived: Arrival,
  second: Arrival,
  errors: usize,
  reported: Report,
  handled: Handled,
}

const NOTHING_SENT: Observed = Observed {
  written: 0,
  arrived: Arrival::Nothing,
  second: Arrival::Nothing,
  errors: 0,
  reported: Report::Silent,
  handled: Handled::NotManaged,
};

/// How a message leaves.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
  Alone,
  InALetter,
  Published,
}

/// Something that several actors write down.
struct Notes<T>(Arc<Mutex<Vec<T>>>);

impl<T> Clone for Notes<T> {
  fn clone(&self) -> Self {
    Self(Arc::clone(&self.0))
  }
}

impl<T> Default for Notes<T> {
  fn default() -> Self {
    Self(Arc::default())
  }
}

impl<T> Notes<T> {
  fn add(&self, note: T) {
    self.0.lock().expect("the notes").push(note);
  }

  fn take(&self) -> Vec<T> {
    self.0.lock().expect("the notes").drain(..).collect()
  }
}

/// A routee. It keeps what it receives.
struct Routee(Notes<Message>);

impl Actor for Routee {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> StdResult<(), ActorError> {
    self.0.add(message);
    Ok(())
  }
}

/// Whether the system verifies its messages, exempts those of Pekko, and warns of the Java serializer.
type Rules = (bool, bool, bool);

struct World {
  classic: ClassicActorSystem,
  /// The workers of a system that runs [on threads](Drive::OnThreads).
  workers: Option<WorkerPool>,
  typed: Arc<ActorSystem<Infallible>>,
  variant: Variant,
  written: Arc<AtomicUsize>,
  /// The numbers in the names of the receivers.
  receivers: RangeFrom<usize>,
  /// Has the letters that each of the two typed subscribers received.
  subscribers: [(ActorRef<DeadLetter>, Notes<DeadLetter>); 2],
  logged: Notes<Message>,
  router: ClassicActorRef,
  asker: ClassicActorRef,
  routed: Notes<Message>,
  answers: Notes<Message>,
  unhandled: Notes<Message>,
}

fn register(types: &mut SerializableTypes) -> Vec<SerializableType> {
  let bound = vec![
    types.register_cloneable::<Sample<WRITABLE>>("replay.Writable"),
    types.register::<Original>("replay.Original"),
    types.register::<Sample<WRITER_THROWS>>("replay.WriterThrows"),
    types.register::<Sample<READER_THROWS>>("replay.ReaderThrows"),
    types.register::<GetRoutees>(GET_ROUTEES),
  ];
  types.register_no_verification::<Sample<MARKED>>("replay.Marked");
  types.register::<Sample<PEKKO_NAMED>>("org.apache.pekko.PekkoNamed");
  types.register::<Sample<PEKKO_SERIALIZABLE>>("org.apache.pekko.PekkoSerializable");
  types.register::<Sample<JAVA_SERIALIZABLE>>("replay.JavaSerializable");
  types.declare_subclass("org.apache.pekko.PekkoSerializable", JAVA);
  types.declare_subclass("replay.JavaSerializable", JAVA);
  bound
}

impl World {
  fn start((verifies, exempts_pekko, warns_of_java): Rules, variant: Variant, drive: Drive) -> Self {
    let written = Arc::<AtomicUsize>::default();
    let kept = variant.kept.then(|| Message::new(Sample::<WRITABLE> { copied: true }));
    let codec =
      Arc::new(Codec { written: Arc::clone(&written), kept, reads_another_class: variant.reads_another_class() });
    let serialization = SerializationSetup::new(move |cx| {
      let bound = register(cx.types());
      vec![SerializerDetails::new("codec", Arc::clone(&codec) as Arc<dyn Serializer>, bound)]
    });
    let settings = SerializationSettings::default()
      .with_serialize_messages(verifies)
      .with_warn_about_java_serializer_usage(warns_of_java);
    let settings = if exempts_pekko { settings } else { settings.with_no_verification_prefixes(&[]) };
    let setup = ActorSystemSetup::empty()
      .with_setup(settings)
      .with_setup(serialization)
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
      .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off));
    let workers = (drive == Drive::OnThreads).then(|| WorkerPool::new_open(WorkerPool::thread_pool_factory()));
    let setup = match &workers {
      | Some(workers) => {
        let dispatchers = [DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID]
          .into_iter()
          .fold(Dispatchers::with_defaults(), |dispatchers, id| {
            dispatchers.with_executor(id, Arc::new(workers.clone()), Throughput::new(5))
          });
        setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
      },
      | None => setup,
    };
    let mut classic = ClassicActorSystem::with_setup("TypedVerification", Arc::new(ChannelBoundary::new()), setup);
    let typed = classic.to_typed().expect("the system converts");
    let subscribers = ["first", "second"].map(|name| {
      let letters = Notes::default();
      let heard = letters.clone();
      let behavior = Behaviors::receive_message(move |letter: DeadLetter| {
        heard.add(letter);
        Behaviors::same()
      });
      let actor = typed.system_actor_of(behavior, name).expect("a subscriber starts");
      (actor, letters)
    });
    let [logged, routed, answers, unhandled] = array::from_fn(|_| Notes::default());
    let props = Props::new({
      let routed = routed.clone();
      move || Routee(routed.clone())
    });
    let router = classic.actor_of(props.with_router(RouterConfig::new(PoolKind::RoundRobin, 1)));
    let [log, asker, refusals] =
      [("log", &logged), ("asker", &answers), ("refusals", &unhandled)].map(|(name, notes)| {
        let notes = notes.clone();
        classic.function_ref(name, move |_, message| notes.add(message))
      });
    classic.event_stream().subscribe(Some(log), EventClass::of::<Error>());
    classic.event_stream().subscribe(Some(refusals), EventClass::of::<UnhandledMessage>());
    let mut world = Self {
      classic,
      workers,
      typed,
      variant,
      written,
      receivers: 0..,
      subscribers,
      logged,
      router,
      asker,
      routed,
      answers,
      unhandled,
    };
    world.settle();
    world
  }

  /// Returns when no mailbox has anything left. Worker threads get no help with that.
  fn settle(&mut self) {
    match &self.workers {
      | Some(workers) => assert!(workers.wait_idle(limit()), "the worker threads do not settle"),
      | None => self.classic.run_until_idle(),
    }
  }

  /// Sends the typed message `PAYLOAD`, and tells what became of it.
  fn send<const PAYLOAD: usize>(&mut self, way: Way) -> Observed {
    self.written.store(0, Ordering::SeqCst);
    let mut alone = Vec::new();
    if way == Way::Alone && PAYLOAD == WRITABLE && self.variant.erased && self.variant.kept {
      alone = self.send_erased_original();
    } else if way == Way::Alone {
      let received = Notes::default();
      let heard = received.clone();
      let behavior = Behaviors::receive_message(move |message: Sample<PAYLOAD>| {
        heard.add(Arrival::Arrived { copied: message.copied, in_dead_letter: false });
        Behaviors::same()
      });
      let name = format!("receiver{}", self.receivers.next().expect("a number"));
      let receiver = self.typed.system_actor_of(behavior, &name).expect("a receiver starts");
      self.settle();
      self.tell(&receiver);
      self.settle();
      alone = received.take();
    } else {
      let listening = if way == Way::Published { 2 } else { 1 };
      let stream = self.typed.event_stream();
      for (subscriber, _) in &self.subscribers[..listening] {
        stream.tell(EventStream::subscribe(subscriber.clone()));
      }
      self.settle();
      self.tell(&self.typed.dead_letters::<Sample<PAYLOAD>>());
      self.settle();
      for (subscriber, _) in &self.subscribers[..listening] {
        stream.tell(EventStream::unsubscribe(subscriber.clone()));
      }
      self.settle();
    }
    let [first, second] = self.subscribers.each_ref().map(|(_, letters)| letters.take());
    let in_letters = first.into_iter().map(read_letter::<PAYLOAD>);
    let logged = self.logged.take();
    Observed {
      written: self.written.load(Ordering::SeqCst),
      arrived: the_one(in_letters.chain(alone)),
      second: the_one(second.into_iter().map(read_letter::<PAYLOAD>)),
      errors: logged.len(),
      reported: self.reported::<PAYLOAD>(&logged),
      handled: Handled::NotManaged,
    }
  }

  fn send_erased_original(&mut self) -> Vec<Arrival> {
    let received = Notes::default();
    let heard = received.clone();
    let behavior = Behaviors::receive_message(move |message: Box<dyn Any + Send>| {
      let copied = match message.downcast_ref::<Sample<WRITABLE>>() {
        | Some(sample) => sample.copied,
        | None => {
          assert!(message.is::<Original>(), "only the original or its decoded copy can arrive");
          false
        },
      };
      heard.add(Arrival::Arrived { copied, in_dead_letter: false });
      Behaviors::same()
    });
    let name = format!("receiver{}", self.receivers.next().expect("a number"));
    let receiver = self.typed.system_actor_of(behavior, &name).expect("a receiver starts");
    self.settle();
    receiver.narrow::<Box<dyn Any + Send>>().tell_erased(Original);
    self.settle();
    received.take()
  }

  fn tell<const PAYLOAD: usize>(&self, receiver: &ActorRef<Sample<PAYLOAD>>) {
    let message = Sample { copied: false };
    if self.variant.erased && self.variant.kept {
      let boxed = receiver.unsafe_upcast::<Box<dyn Any + Send>>();
      boxed.narrow::<Box<dyn Any + Send>>().tell_erased(message);
    } else if self.variant.erased {
      receiver.unsafe_upcast::<Sample<PAYLOAD>>().tell(message);
    } else {
      receiver.tell(message);
    }
  }

  /// Whether every logged error has the message as it was sent. Its cause is that of the payload.
  fn reported<const PAYLOAD: usize>(&self, logged: &[Message]) -> Report {
    let reason = match PAYLOAD {
      | WRITER_THROWS => SerializationErrorKind::IllegalState,
      | READER_THROWS if self.variant.reads_another_class() => SerializationErrorKind::ClassCast,
      | READER_THROWS => SerializationErrorKind::Other,
      | JAVA_SERIALIZABLE => SerializationErrorKind::JavaSerializationDisabled,
      | _ => SerializationErrorKind::NotSerializable,
    };
    let names_the_sent = |event: &Message| {
      let cause = event.downcast_ref::<Error>().and_then(Error::cause).expect("an error with a cause");
      let failure = (*cause).downcast_ref::<SerializationCheckFailed>().expect("the failure of the check");
      assert_eq!(failure.cause().kind(), reason, "{failure}");
      if PAYLOAD == UNBOUND {
        assert!(failure.to_string().contains(type_name::<Sample<UNBOUND>>()), "{failure}");
      }
      // A type without a name stays in its envelope, which the typed view of a letter opens.
      let letter = ClassicDeadLetter::from_message(failure.message().clone(), self.asker.clone(), self.asker.clone());
      DeadLetter::from_classic(letter).with_message(|sent: &Sample<PAYLOAD>| !sent.copied) == Some(true)
    };
    match logged {
      | [] => Report::Silent,
      | logged if logged.iter().all(names_the_sent) => Report::TheSent,
      | _ => Report::NothingOfIt,
    }
  }

  /// Asks a router for its routees.
  fn manage(&mut self) -> Observed {
    self.written.store(0, Ordering::SeqCst);
    self.router.tell(GetRoutees, self.asker.clone());
    self.settle();
    let [routed, answers, unhandled] = [&self.routed, &self.answers, &self.unhandled].map(Notes::take);
    let handled = match (routed.as_slice(), answers.as_slice(), unhandled.as_slice()) {
      | ([_], [], []) => Handled::TakenByARoutee,
      | ([], [answer], []) if answer.is::<Routees>() => Handled::Answered,
      | ([], [], [event]) => {
        let event = event.downcast_ref::<UnhandledMessage>().expect("an unhandled message");
        assert_eq!(event.message().downcast_ref::<&str>(), Some(&TEXT), "the head has what was read");
        Handled::Refused
      },
      | places => panic!("one place for a management message: {places:?}"),
    };
    let errors = self.logged.take().len();
    Observed { written: self.written.load(Ordering::SeqCst), errors, handled, ..NOTHING_SENT }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    if self.workers.is_some() {
      drop(self.classic.terminate().try_await_result(limit()));
    }
  }
}

/// How long the worker threads may take.
fn limit() -> Duration {
  TestKitSettings::new().dilated(Duration::from_secs(10))
}

fn read_letter<const PAYLOAD: usize>(letter: DeadLetter) -> Arrival {
  let copied = letter.with_message(|message: &Sample<PAYLOAD>| message.copied);
  copied.map_or(Arrival::Nothing, |copied| Arrival::Arrived { copied, in_dead_letter: true })
}

fn the_one(arrivals: impl Iterator<Item = Arrival>) -> Arrival {
  let arrivals: Vec<_> = arrivals.collect();
  match arrivals.as_slice() {
    | [] => Arrival::Nothing,
    | [arrival] => *arrival,
    | more => panic!("one message arrived {} times", more.len()),
  }
}

struct Verification {
  variant: Variant,
  drive: Drive,
  world: Option<World>,
  last: Observed,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Letter {
  payload: Payload,
  in_dead_letter: bool,
}

/// The value a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl Verification {
  fn world(&mut self) -> &mut World {
    self.world.as_mut().expect("a started system")
  }

  fn send(&mut self, payload: Payload, way: Way) {
    let world = self.world();
    self.last = match payload {
      | Payload::Writable => world.send::<WRITABLE>(way),
      | Payload::Unbound => world.send::<UNBOUND>(way),
      | Payload::WriterThrows => world.send::<WRITER_THROWS>(way),
      | Payload::ReaderThrows => world.send::<READER_THROWS>(way),
      | Payload::Marked => world.send::<MARKED>(way),
      | Payload::PekkoNamed => world.send::<PEKKO_NAMED>(way),
      | Payload::PekkoSerializable => world.send::<PEKKO_SERIALIZABLE>(way),
      | Payload::JavaSerializable => world.send::<JAVA_SERIALIZABLE>(way),
    };
  }
}

impl ReplayDriver for Verification {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], nondet: &[] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => (self.world, self.last) = (None, NOTHING_SENT),
      | "start" => {
        let rules = (pick(step, "verifies")?, pick(step, "exemptsPekko")?, pick(step, "warnsOfJava")?);
        self.world = Some(World::start(rules, self.variant, self.drive));
      },
      | "rest" => {},
      | "manage" | "mutantManagedReachesARoutee" => self.last = self.world().manage(),
      | "publish" | "mutantLaterReaderFindsNothing" => self.send(pick(step, "payload")?, Way::Published),
      | send if send == "send" || send.starts_with("mutant") => {
        let letter: Letter = pick(step, "letter")?;
        self.send(letter.payload, if letter.in_dead_letter { Way::InALetter } else { Way::Alone });
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(self.last)
  }
}

impl Driver for Verification {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Verification> for Observed {
  fn from_driver(driver: &Verification) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays `samples` walks that take the steps of the action `step`.
fn replay(variant: Variant, drive: Drive, step: &str, samples: usize, mode: ReplayMode) -> Walks {
  let (recorder, walks) = Recorder::over(Verification { variant, drive, world: None, last: NOTHING_SENT });
  let config = Config {
    test_name: format!("typed_message_verification {variant:?} {drive:?} {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("serialize_messages_verification_contract".to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  walks.finish(if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  })
}

fn assert_matches_the_model(drive: Drive, mode: ReplayMode) {
  for variant in VARIANTS {
    let walks = replay(variant, drive, "step", WALKS[0], mode);
    assert!(walks.divergences.is_empty(), "{variant:?} {drive:?} leaves the model at {:?}", walks.divergences);
    let expected = ["init", "manage", "publish", "rest", "send", "start"];
    assert_eq!(walks.actions, expected.map(str::to_owned).into(), "the walks take every action");
  }
}

/// The typed messages part from each broken action at its own step, and only in what it breaks.
fn assert_rejects_each_mutant(drive: Drive, mode: ReplayMode) {
  for variant in VARIANTS {
    for (name, fields) in [
      ("LaterReaderFindsNothing", &["second", "written"][..]),
      ("FailureLosesTheMessage", &["reported"]),
      ("ManagedReachesARoutee", &["handled"]),
      ("TheSentArrives", &["arrived"]),
      ("TheFailedArrives", &["arrived"]),
      ("FailureIsNotLogged", &["errors", "reported"]),
      ("PrefixIsIgnored", &["arrived", "errors", "reported"]),
    ] {
      let action = format!("mutant{name}");
      let expected: BTreeSet<Divergence> =
        [(action.clone(), fields.iter().map(|it| (*it).to_owned()).collect())].into();
      let found = replay(variant, drive, &format!("mutantStep{name}"), WALKS[1], mode).divergences;
      assert_eq!(found, expected, "{variant:?} {drive:?}: `{action}` diverges only in what it breaks");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_message_verification_matches_quint_spec() {
  assert_matches_the_model(Drive::ByHand, mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_message_verification_rejects_each_mutant() {
  assert_rejects_each_mutant(Drive::ByHand, mode_of_the_run());
}

#[test]
fn typed_message_verification_matches_cached_walks() {
  assert_matches_the_model(Drive::ByHand, ReplayMode::Cache);
}

#[test]
fn typed_message_verification_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(Drive::ByHand, ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_message_verification_matches_quint_spec_on_threads() {
  assert_matches_the_model(Drive::OnThreads, mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn typed_message_verification_rejects_each_mutant_on_threads() {
  assert_rejects_each_mutant(Drive::OnThreads, mode_of_the_run());
}

#[test]
fn typed_message_verification_matches_cached_walks_on_threads() {
  assert_matches_the_model(Drive::OnThreads, ReplayMode::Cache);
}

#[test]
fn typed_message_verification_rejects_each_cached_mutant_on_threads() {
  assert_rejects_each_mutant(Drive::OnThreads, ReplayMode::Cache);
}
