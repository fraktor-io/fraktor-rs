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

//! Events of the event stream that the mailbox of a typed subscriber turns away (#3957).
//!
//! In Pekko the subscriber is told the event object itself (`event/EventStream.scala:51-54`), so what
//! refuses it knows a `DeadLetter`. The mailbox of a stopped actor drops one
//! (`dispatch/Mailboxes.scala:69-72`). A full mailbox makes a `DeadLetter` of whatever it refuses, also
//! of a `DeadLetter` (`dispatch/Mailbox.scala:436-450`), and the dead letters publish that
//! (`actor/ActorRef.scala:705-714`). Here a typed subscriber is told a message that was made from the
//! event. What becomes of the refused message has to be what becomes of the event.
//!
//! In Pekko, a live actor that listens to `DeadLetter` with a full mailbox therefore gets dead letters
//! about its dead letters without end. So the tests end the subscription once the event is on its way.

use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{self, RecvTimeoutError},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::{
      DeadLetter as ClassicDeadLetter, DeadLetterLogLimit, DeadLetterSettings,
      SuppressedDeadLetter as ClassicSuppressedDeadLetter,
    },
    setup::ActorSystemSetup,
    Dropped as ClassicDropped, NoSerializationVerificationNeeded, UnhandledMessage as ClassicUnhandledMessage,
  },
  event::{EventClass, EventStream as ClassicEventStream},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationSettings, Serializer, SerializerId,
  },
};
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings, FixedPoolSize};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors},
  eventstream::{AllDeadLetters, DeadLetter, EventStream, EventStreamCommand, SuppressedDeadLetter},
  props::{MailboxSelector, Props},
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use crate::support::{dispatchers, setup};

const ONE_THREAD: &str = "one-thread-dispatcher";

/// What the events are about. The check of a letter opens it and asks for a serializer of this.
struct Unchecked;

impl NoSerializationVerificationNeeded for Unchecked {}

#[derive(Clone, Debug, PartialEq)]
enum Got {
  /// Holds the actor until the test lets it go on.
  Block,
  /// Holds the actor in the same way, and then stops it.
  Stop,
  Filling,
  Event,
}

impl From<DeadLetter> for Got {
  fn from(_: DeadLetter) -> Self {
    Self::Event
  }
}

impl From<SuppressedDeadLetter> for Got {
  fn from(_: SuppressedDeadLetter) -> Self {
    Self::Event
  }
}

impl From<AllDeadLetters> for Got {
  fn from(_: AllDeadLetters) -> Self {
    Self::Event
  }
}

const LETTER: &str = "DeadLetter(message)";
const REFUSED: &str = "Refused(message)";
const REFUSED_LETTER: &str = "Refused(DeadLetter(message))";

/// Names `event` and what it is about. A dead letter about a message that `subscriber` did not take is
/// `Refused`.
fn describe(event: &Message, subscriber: &ClassicActorRef) -> String {
  let (name, inner) = if let Some(letter) = event.downcast_ref::<ClassicDeadLetter>() {
    (if letter.recipient() == subscriber { "Refused" } else { "DeadLetter" }, letter.message())
  } else if let Some(letter) = event.downcast_ref::<ClassicSuppressedDeadLetter>() {
    ("Suppressed", letter.message())
  } else if event.is::<ClassicDropped>() {
    return "Dropped".to_owned();
  } else if event.is::<ClassicUnhandledMessage>() {
    return "Unhandled".to_owned();
  } else {
    return "message".to_owned();
  };
  format!("{name}({})", describe(inner, subscriber))
}

#[derive(Clone, Debug, PartialEq)]
struct Settled;

/// How the subscriber listens to the stream.
#[derive(Clone, Copy, Debug)]
enum Listens {
  /// By the actor itself, to the events as they are.
  Classic,
  ToDeadLetters,
  ToAllDeadLetters,
  ThroughAnAdapter,
  ThroughTheRegisteredAdapter,
}

/// The actor itself is subscribed, and gets an event as the event or as a message made from it.
const DIRECT: [Listens; 3] = [Listens::Classic, Listens::ToDeadLetters, Listens::ToAllDeadLetters];
/// The actor gets what the adapter wraps (`typed/internal/InternalMessage.scala:29-40`), which is no event.
const ADAPTED: [Listens; 2] = [Listens::ThroughAnAdapter, Listens::ThroughTheRegisteredAdapter];

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

struct Scene {
  /// Dropped to let the subscriber go on, before the system of the kit ends.
  held: Option<mpsc::Sender<()>>,
  kit: ActorTestKit,
  subscriber: ActorRef<Got>,
  listens: Listens,
  /// Whether the subscriber has been subscribed since it lost its last subscription.
  subscribed: Arc<AtomicBool>,
  adapter: Option<ActorRef<AllDeadLetters>>,
  published: mpsc::Receiver<String>,
  handled: mpsc::Receiver<Got>,
}

impl Scene {
  /// A subscriber that handles `first` and waits, so its mailbox takes what it has room for and no more.
  /// One that is to be `picked_once` is told the next event, and no later one.
  fn start(setup: ActorSystemSetup, props: impl Into<Props>, listens: Listens, first: Got, picked_once: bool) -> Self {
    let quiet = setup.with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
    let kit = ActorTestKit::with_setup("FullMailbox", quiet);
    let (held, wait_until_released) = mpsc::channel::<()>();
    let (handle, handled) = mpsc::channel();
    let (adapt, adapted) = mpsc::channel();
    let subscriber =
      kit.spawn_with_props(subscriber(Arc::new(Mutex::new(wait_until_released)), handle, listens, adapt), props);
    let adapter = adapted.recv_timeout(limit()).expect("the subscriber starts");
    let (seen, published) = mpsc::channel();
    let subscribed = Arc::<AtomicBool>::default();
    let scene = Self { held: Some(held), kit, subscriber, listens, subscribed, adapter, published, handled };
    scene.record(seen, picked_once);
    scene.subscribe();
    scene.subscriber.tell(first.clone());
    assert_eq!(scene.handled(), first);
    scene
  }

  fn stream(&self) -> ClassicEventStream {
    self.kit.system().classic().event_stream()
  }

  fn classic(&self) -> ClassicActorRef {
    self.subscriber.to_classic().expect("an actor of the system")
  }

  /// Records what the classic stream publishes. The stream tells a function reference before an actor of
  /// the user. So a subscriber that is to be `picked_once` loses its subscription between the pick and the
  /// tell of the first event, and is told that one all the same (`event/EventBus.scala:174-187`).
  /// It loses each subscription once: in a system that ends, `unsubscribe_all` itself makes a dead letter.
  fn record(&self, seen: mpsc::Sender<String>, picked_once: bool) {
    let classic = self.kit.system().classic();
    let (subscriber, adapter) = (self.classic(), self.adapter.as_ref().and_then(|adapter| adapter.to_classic()));
    let subscribed = Arc::clone(&self.subscribed);
    let ending = picked_once.then(|| (self.stream(), adapter.unwrap_or_else(|| subscriber.clone())));
    let recorder = classic.downgrade().function_ref("recorder", move |_, event| {
      // The test may have ended.
      drop(seen.send(describe(&event, &subscriber)));
      let Some((stream, listening)) = &ending else { return };
      if subscribed.swap(false, Ordering::SeqCst) {
        stream.unsubscribe_all(Some(listening.clone()));
      }
    });
    self.subscribe_classic(&recorder);
  }

  fn subscribe_classic(&self, actor: &ClassicActorRef) {
    for class in [
      EventClass::of::<ClassicDeadLetter>(),
      EventClass::of::<ClassicSuppressedDeadLetter>(),
      EventClass::of::<ClassicDropped>(),
      EventClass::of::<ClassicUnhandledMessage>(),
    ] {
      self.stream().subscribe(Some(actor.clone()), class);
    }
  }

  fn subscribe(&self) {
    self.subscribed.store(true, Ordering::SeqCst);
    let command = match (self.listens, &self.adapter) {
      | (Listens::Classic, _) => return self.subscribe_classic(&self.classic()),
      | (_, Some(adapter)) => EventStream::subscribe(adapter.clone()),
      | (Listens::ToDeadLetters, None) => EventStream::subscribe(self.subscriber.narrow::<DeadLetter>()),
      | (_, None) => EventStream::subscribe(self.subscriber.narrow::<AllDeadLetters>()),
    };
    self.kit.system().event_stream().tell(command);
    self.settle();
  }

  /// Waits until the typed stream has carried out the commands that it was sent before.
  fn settle(&self) {
    let probe = self.kit.create_test_probe::<Settled>();
    let stream = self.kit.system().event_stream();
    stream.tell(EventStream::subscribe(probe.actor_ref().clone()));
    stream.tell(EventStream::publish(Settled));
    probe.expect_message(Settled);
    stream.tell(EventStream::unsubscribe(probe.actor_ref().clone()));
  }

  fn handled(&self) -> Got {
    self.handled.recv_timeout(limit()).expect("the subscriber handles the message")
  }

  /// Returns what the classic stream has published since the last call.
  fn published(&self) -> Vec<String> {
    self.settle();
    self.published.try_iter().collect()
  }

  fn release(&mut self) {
    drop(self.held.take());
  }

  fn nobody(&self) -> ClassicActorRef {
    self.kit.system().classic().dead_letters()
  }

  /// Publishes `event` on the classic stream while the subscriber is subscribed.
  fn publish<E: Send + Sync + 'static>(&self, event: E) -> Vec<String> {
    self.subscribe();
    self.stream().publish(event);
    self.published()
  }

  fn publish_typed(&self, event: EventStreamCommand) -> Vec<String> {
    self.subscribe();
    self.kit.system().event_stream().tell(event);
    self.published()
  }

  fn dead_letter(&self) -> ClassicDeadLetter {
    ClassicDeadLetter::new(Unchecked, self.nobody(), self.nobody())
  }

  fn suppressed(&self) -> ClassicSuppressedDeadLetter {
    ClassicSuppressedDeadLetter::new(Unchecked, self.nobody(), self.nobody())
  }

  /// Publishes each other kind of dead letter on the classic stream, and returns what came of each.
  fn publish_the_others(&self) -> [Vec<String>; 3] {
    [
      self.publish(self.suppressed()),
      self.publish(ClassicDropped::new((), "published by the test", None, self.nobody())),
      self.publish(ClassicUnhandledMessage::new((), self.nobody(), self.nobody())),
    ]
  }
}

/// Tells `adapted` the adapter that the actor listens through, if it does.
fn subscriber(
  release: Arc<Mutex<mpsc::Receiver<()>>>,
  handled: mpsc::Sender<Got>,
  listens: Listens,
  adapted: mpsc::Sender<Option<ActorRef<AllDeadLetters>>>,
) -> Behavior<Got> {
  Behaviors::setup(move |context| {
    let adapter = match listens {
      | Listens::ThroughAnAdapter => Some(context.spawn_message_adapter(|event: AllDeadLetters| event.into())),
      | Listens::ThroughTheRegisteredAdapter => Some(context.message_adapter(|event: AllDeadLetters| event.into())),
      | _ => None,
    };
    adapted.send(adapter).expect("the test waits for the subscriber");
    let (release, handled) = (Arc::clone(&release), handled.clone());
    Behaviors::receive_message(move |message: Got| {
      let (stops, waits) = (message == Got::Stop, matches!(message, Got::Block | Got::Stop));
      // The test may have ended.
      drop(handled.send(message));
      if waits {
        let released = release.lock().expect("one actor waits here").recv_timeout(limit());
        assert_eq!(released, Err(RecvTimeoutError::Disconnected), "the test lets the actor go on in time");
      }
      if stops {
        return Behaviors::stopped();
      }
      Behaviors::same()
    })
  })
}

/// A scene whose subscriber has a full mailbox.
fn full(setup: ActorSystemSetup, listens: Listens) -> Scene {
  let scene = Scene::start(setup, MailboxSelector::bounded(1), listens, Got::Block, true);
  scene.subscriber.tell(Got::Filling);
  assert!(scene.published().is_empty(), "the mailbox has room for one message");
  scene
}

#[test]
fn a_dead_letter_that_a_full_mailbox_refuses_is_the_message_of_another() {
  for listens in DIRECT {
    let scene = full(setup(dispatchers()), listens);
    assert_eq!(scene.publish(scene.dead_letter()), [LETTER, REFUSED_LETTER], "{listens:?}");
  }
  for listens in ADAPTED {
    let scene = full(setup(dispatchers()), listens);
    assert_eq!(scene.publish(scene.dead_letter()), [LETTER, REFUSED], "{listens:?}");
  }
}

#[test]
fn every_event_that_a_full_mailbox_refuses_becomes_a_dead_letter() {
  let published = ["Suppressed(message)", "Dropped", "Unhandled"];
  let classic = ["Refused(Suppressed(message))", "Refused(Dropped)", "Refused(Unhandled)"];
  // A typed subscriber gets the other events in the form that it subscribed to (#570).
  let typed = ["Refused(Suppressed(message))", REFUSED, REFUSED];
  for (listens, refused) in [
    (Listens::Classic, classic),
    (Listens::ToAllDeadLetters, typed),
    (Listens::ThroughAnAdapter, [REFUSED; 3]),
    (Listens::ThroughTheRegisteredAdapter, [REFUSED; 3]),
  ] {
    let came = full(setup(dispatchers()), listens).publish_the_others();
    for ((came, event), refused) in came.iter().zip(published).zip(refused) {
      assert_eq!(came, &[event, refused], "{listens:?}");
    }
  }
}

/// The recorder does not listen to the events of the typed stream. It ends the subscription at the first
/// dead letter about one, so the subscriber is told that one as well.
#[test]
fn a_refused_event_of_the_typed_stream_counts_as_the_classic_event() {
  let twice = [REFUSED_LETTER, "Refused(Refused(DeadLetter(message)))"];
  for listens in [Listens::ToDeadLetters, Listens::ToAllDeadLetters] {
    let scene = full(setup(dispatchers()), listens);
    let letter = DeadLetter::from_classic(scene.dead_letter());
    assert_eq!(scene.publish_typed(EventStream::publish(letter)), twice, "{listens:?}");
  }
  let scene = full(setup(dispatchers()), Listens::ToAllDeadLetters);
  let letter = AllDeadLetters::DeadLetter(DeadLetter::from_classic(scene.dead_letter()));
  assert_eq!(scene.publish_typed(EventStream::publish(letter)), twice);
  let suppressed = SuppressedDeadLetter::from_classic(scene.suppressed());
  assert_eq!(
    scene.publish_typed(EventStream::publish(suppressed)),
    ["Refused(Suppressed(message))", "Refused(Refused(Suppressed(message)))"]
  );
}

#[test]
fn a_subscriber_that_has_room_again_gets_the_next_dead_letter() {
  let mut scene = full(setup(dispatchers()), Listens::ToDeadLetters);
  assert_eq!(scene.publish(scene.dead_letter()), [LETTER, REFUSED_LETTER]);
  scene.release();
  assert_eq!(scene.handled(), Got::Filling);
  assert_eq!(scene.publish(scene.dead_letter()), [LETTER]);
  assert_eq!(scene.handled(), Got::Event, "the refused dead letter does not come later");
}

/// Returns what the stream publishes when the subscriber stops, which is still subscribed then and has a
/// dead letter in its mailbox.
fn stopped_with_a_dead_letter(listens: Listens) -> Vec<String> {
  let mut scene = Scene::start(setup(dispatchers()), Props::empty(), listens, Got::Stop, false);
  assert_eq!(scene.publish(scene.dead_letter()), [LETTER], "{listens:?}");
  let watcher = scene.kit.create_test_probe::<Settled>();
  scene.release();
  watcher.expect_terminated(&scene.subscriber);
  scene.published()
}

#[test]
fn a_dead_letter_left_in_the_mailbox_of_a_stopped_subscriber_is_dropped() {
  for listens in DIRECT {
    assert!(stopped_with_a_dead_letter(listens).is_empty(), "{listens:?}");
  }
}

/// What is left is no dead letter, so it becomes one. The adapter stops before the mailbox is emptied
/// (`actor/dungeon/FaultHandling.scala:258-261`), and drops a dead letter itself
/// (`actor/ActorRef.scala:834-838`).
#[test]
fn a_dead_letter_left_behind_an_adapter_becomes_one_more() {
  for listens in ADAPTED {
    assert_eq!(stopped_with_a_dead_letter(listens), [REFUSED], "{listens:?}");
  }
}

/// Reads and writes a [`Got`] as one byte.
struct Codec;

impl Serializer for Codec {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(3957)
  }

  fn class_name(&self) -> &str {
    "full-mailbox.Codec"
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(vec![match message.downcast_ref::<Got>().expect("the codec is bound to one type") {
      | Got::Block => 0,
      | Got::Filling => 1,
      | Got::Event => 2,
      | Got::Stop => 3,
    }])
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new([Got::Block, Got::Filling, Got::Event, Got::Stop][usize::from(bytes[0])].clone()))
  }
}

#[test]
fn a_dead_letter_that_was_written_and_read_back_is_still_one() {
  let serialization = SerializationSetup::new(|cx| {
    let bound = cx.types().register_cloneable::<Got>("full-mailbox.Got");
    cx.types().register_no_verification::<Unchecked>("full-mailbox.Unchecked").expect("the name is free");
    vec![SerializerDetails::new("codec", Arc::new(Codec), vec![bound])]
  });
  let verifying = setup(dispatchers())
    .with_setup(SerializationSettings::default().with_serialize_messages(true))
    .with_setup(serialization);
  let scene = full(verifying, Listens::ToDeadLetters);
  assert_eq!(scene.publish(scene.dead_letter()), [LETTER, REFUSED_LETTER]);
}

#[test]
fn a_publisher_on_the_only_thread_of_the_subscriber_returns() {
  let one_thread =
    ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(FixedPoolSize::Threads(1));
  let dispatchers = dispatchers().with_executor_settings(ONE_THREAD, one_thread);
  let props = Props::from(MailboxSelector::bounded(1)).with_dispatcher_from_config(ONE_THREAD);
  let mut scene = Scene::start(setup(dispatchers), props, Listens::ToDeadLetters, Got::Block, true);
  scene.release();

  // The subscriber cannot run while the publisher does, so its mailbox stays full.
  let (stream, letter) = (scene.stream(), scene.dead_letter());
  let (subscriber, done) = (scene.subscriber.clone(), scene.kit.create_test_probe::<Settled>());
  let report = done.actor_ref().clone();
  let publisher = scene.kit.spawn_with_props(
    Behaviors::receive_message(move |_: Settled| {
      subscriber.tell(Got::Filling);
      stream.publish(letter.clone());
      report.tell(Settled);
      Behaviors::same()
    }),
    Props::empty().with_dispatcher_from_config(ONE_THREAD),
  );
  publisher.tell(Settled);
  done.expect_message(Settled);
  assert_eq!(scene.published(), [LETTER, REFUSED_LETTER]);
  assert_eq!(scene.handled(), Got::Filling);
}
