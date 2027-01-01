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

//! Calls of the test kits that fail while they hold values of the user whose drops panic (#3976).
//!
//! The panic of such a drop meets the unwind of the failed call and aborts the process, so each case
//! runs in a child process of this binary. Pekko throws and leaves the values to the garbage collector
//! (`TestOps.scala:153-263`, `PersistenceTestKit.scala:384-404,512-518`, `SnapshotStorage.scala:38-56`,
//! `DurableStateBehaviorTestKitImpl.scala:108-203`).

use std::{
  env,
  fmt::{Debug, Formatter, Result as FmtResult},
  mem,
  panic::{self, AssertUnwindSafe},
  process::{self, Command as Process},
  sync::{
    atomic::{AtomicU16, AtomicUsize, Ordering},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_testkit::{
  dilated,
  kit::{
    DurableStateTestKitPlugin, PersistenceTestKit, PersistenceTestKitPlugin, PersistenceTestKitSettings,
    ProcessingPolicy, ProcessingResult, SnapshotMeta, SnapshotOperation, SnapshotTestKit,
  },
  memory::InMemoryDurableStateStore,
  state_kit::{DurableStateBehaviorTestKit, SerializationSettings},
};
use fraktor_persistence_typed_kernel::{
  behavior::{Effect as EventEffect, EventSourcedBehavior},
  durable_state::{DurableStateBehavior, Effect},
  signal::{EffectorSignal, EventSourcedSignal},
};
use fraktor_testkit_typed::{
  actor_test_kit::{ActorTestKit, TestKitCommand},
  test_probe::TestProbe,
  TestKitSettings,
};
use Kind::{Changed, Explosive, Sound, Unreadable, Unwritable};
use Origin::{Copied, Given, ReadBack};

const IN_CHILD: &str = "FRAKTOR_PANICKING_DROP_CHILD";
const ID: &str = "holder";
const NAME: &str = "PanickingDropSpec";

/// Where a value comes from.
#[derive(Clone, Copy, Debug)]
enum Origin {
  /// The test or the handler of an actor makes it.
  Given,
  /// It is a clone.
  Copied,
  /// The serializer reads it back.
  ReadBack,
}

/// The values whose drops panic, one bit for each kind and origin.
static ARMED: AtomicU16 = AtomicU16::new(0);
/// How many armed values are dropped well before the others panic.
static SPARED: AtomicUsize = AtomicUsize::new(0);
static ALIVE: AtomicUsize = AtomicUsize::new(0);

/// What the serializer makes of a value.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
  Sound,
  /// Cannot be written.
  Unwritable,
  /// Cannot be read back.
  Unreadable,
  /// Is read back as a [`Sound`] one.
  Changed,
  /// Makes the serializer panic as it is read back.
  Explosive,
}

const fn one(kind: Kind, origin: Origin) -> u16 {
  1 << (3 * kind as u16 + origin as u16)
}

/// The values of every kind that come from `origin`.
const fn each(origin: Origin) -> u16 {
  one(Sound, origin) | one(Unwritable, origin) | one(Unreadable, origin) | one(Changed, origin) | one(Explosive, origin)
}

/// A value of the user.
struct Held {
  kind: Kind,
  origin: Origin,
}

impl Held {
  fn new(kind: Kind, origin: Origin) -> Self {
    ALIVE.fetch_add(1, Ordering::SeqCst);
    Self { kind, origin }
  }
}

impl Debug for Held {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    self.kind.fmt(formatter)
  }
}

impl PartialEq for Held {
  fn eq(&self, other: &Self) -> bool {
    self.kind == other.kind
  }
}

impl Clone for Held {
  fn clone(&self) -> Self {
    Self::new(self.kind, Copied)
  }
}

impl Drop for Held {
  fn drop(&mut self) {
    ALIVE.fetch_sub(1, Ordering::SeqCst);
    if ARMED.load(Ordering::SeqCst) & one(self.kind, self.origin) != 0 {
      let spared = SPARED.try_update(Ordering::SeqCst, Ordering::SeqCst, |spared| spared.checked_sub(1));
      assert!(spared.is_ok(), "the drop of a value panics (expected)");
    }
  }
}

fn given(kind: Kind) -> Held {
  Held::new(kind, Given)
}

/// A command. It asks for a state to persist, for a reply, or for a reply before the actor stops.
#[derive(Clone, Debug, PartialEq)]
struct Command {
  held: Held,
  persist: Option<Kind>,
  reply: Option<(Kind, ActorRef<Held>)>,
}

impl Command {
  const fn new(held: Held) -> Self {
    Self { held, persist: None, reply: None }
  }
}

struct HeldSerializer;

fn refused(what: &str) -> SerializationError {
  SerializationError::new(SerializationErrorKind::NotSerializable, what)
}

impl Serializer for HeldSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(3_976)
  }

  fn class_name(&self) -> &str {
    "example.HeldSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let command = message.downcast_ref::<Command>();
    let held = command.map_or_else(|| message.downcast_ref().expect("a value"), |command| &command.held);
    match held.kind {
      | Unwritable => Err(refused("unwritable")),
      | Explosive => Ok(vec![2]),
      | kind => Ok(vec![u8::from(kind == Unreadable), u8::from(command.is_some())]),
    }
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    match bytes {
      | [0, 0] => Ok(Message::new(Held::new(Sound, ReadBack))),
      | [0, 1] => Ok(Message::new(Command::new(Held::new(Sound, ReadBack)))),
      | [2] => panic!("the serializer fails (expected)"),
      | _ => Err(refused("unreadable")),
    }
  }
}

/// Runs `body` in a child process, which has to end by itself and in time.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    // One line for each panic. Without this, each panic during an unwind prints a full backtrace.
    panic::set_hook(Box::new(|panic| eprintln!("{panic}")));
    thread::spawn(|| {
      thread::sleep(dilated(Duration::from_secs(60)));
      eprintln!("the child takes too long");
      process::exit(1);
    });
    return body();
  }
  let output = Process::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Declares tests that run in child processes.
macro_rules! child_process_tests {
  ($($(#[$doc:meta])* fn $name:ident() $body:block)*) => {$(
    $(#[$doc])*
    #[test]
    fn $name() {
      in_a_child_process(stringify!($name), || $body);
    }
  )*};
}

/// Runs `call`, in which the drops of the `armed` values panic. Returns its message if it fails.
/// What it returns is dropped later, by the test.
fn message_of<R>(armed: u16, call: &mut impl FnMut() -> R) -> Option<String> {
  ARMED.store(armed, Ordering::SeqCst);
  let outcome = panic::catch_unwind(AssertUnwindSafe(call));
  ARMED.store(0, Ordering::SeqCst);
  let panic = outcome.err()?;
  Some(
    panic
      .downcast::<String>()
      .map_or_else(|panic| (*panic.downcast::<&str>().expect("a text")).to_owned(), |text| *text),
  )
}

const ALL: u16 = each(Given) | each(Copied) | each(ReadBack);

/// Asserts that `call` fails with `message` although the drops of the `armed` values panic.
fn fails_holding<R>(armed: u16, message: &str, mut call: impl FnMut() -> R) {
  let failure = message_of(armed, &mut call).expect("the call fails");
  assert!(failure.starts_with(message), "{failure}");
}

/// Asserts that `call` fails with `message`, first when only the values from `held` panic, which it holds
/// as it fails, and then when every value does.
fn fails_with<R>(message: &str, held: Origin, mut call: impl FnMut() -> R) {
  fails_holding(each(held), message, &mut call);
  fails_holding(ALL, message, call);
}

fn passes_holding<R>(armed: u16, mut call: impl FnMut() -> R) {
  assert_eq!(message_of(armed, &mut call), None);
}

fn passes<R>(call: impl FnMut() -> R) {
  passes_holding(ALL, call);
}

fn serializers() -> SerializationSetup {
  SerializationSetup::new(|cx| {
    let types = cx.types();
    let types = vec![types.register::<Held>("example.Held"), types.register::<Command>("example.Command")];
    vec![SerializerDetails::new("held", Arc::new(HeldSerializer), types)]
  })
}

/// The test kits of a journal and of a snapshot store.
struct Kits {
  actors: ActorTestKit,
  events: PersistenceTestKit,
  snapshots: SnapshotTestKit,
}

impl Kits {
  fn new() -> Self {
    let setup =
      ActorSystemSetup::empty().with_setup(serializers()).with_setup(PersistenceTestKitPlugin::persistence_setup());
    let actors = ActorTestKit::with_setup(NAME, setup);
    let (events, snapshots) = Self::unread(&actors);
    Self { actors, events, snapshots }
  }

  /// Test kits that have not seen any stored value yet.
  fn unread(actors: &ActorTestKit) -> (PersistenceTestKit, SnapshotTestKit) {
    let settings = PersistenceTestKitSettings::new().with_assert_timeout(Duration::from_millis(20));
    let system = actors.system().classic();
    let events = PersistenceTestKit::with_settings(system, settings).expect("the journal");
    (events, SnapshotTestKit::with_settings(system, settings).expect("the snapshot store"))
  }

  /// The journal and the snapshot store have `kinds`, which nobody has looked at.
  fn with_stored(kinds: &[Kind]) -> Self {
    let mut kits = Self::new();
    kits.events.persist_for_recovery(ID, events(kinds));
    kits.snapshots.persist_for_recovery(ID, snapshots(kinds));
    (kits.events, kits.snapshots) = Self::unread(&kits.actors);
    kits
  }
}

fn events(kinds: &[Kind]) -> Vec<Message> {
  kinds.iter().map(|kind| Message::new(given(*kind))).collect()
}

fn snapshots(kinds: &[Kind]) -> Vec<(SnapshotMeta, Message)> {
  (1..).zip(events(kinds)).map(|(number, payload)| (SnapshotMeta::new(number, 0), payload)).collect()
}

child_process_tests! {
  /// `PersistenceTestKit.scala:512-515`. The journal gets all events or none.
  fn preload_events() {
    let mut kits = Kits::new();
    let kit = &mut kits.events;
    fails_with("serialize recovery event: ", Given, || kit.persist_for_recovery(ID, events(&[Unwritable])));
    fails_with("serialize recovery event: ", Given, || kit.persist_for_recovery(ID, events(&[Unwritable, Sound])));
    fails_with("serialize recovery event: ", Given, || kit.persist_for_recovery(ID, events(&[Sound, Unwritable])));
    assert_eq!((ALIVE.load(Ordering::SeqCst), kit.persisted_in_storage(ID).len()), (0, 0));
    passes(|| kit.persist_for_recovery(ID, events(&[Sound, Sound])));
    assert_eq!((ALIVE.load(Ordering::SeqCst), kit.persisted_in_storage(ID).len()), (0, 2));
  }

  /// `PersistenceTestKit.scala:384-389`. The snapshot store gets each snapshot before the next one.
  fn preload_snapshots() {
    let mut kits = Kits::new();
    let kit = &mut kits.snapshots;
    let message = "serialize recovery snapshot: ";
    fails_with(message, Given, || kit.persist_for_recovery(ID, snapshots(&[Unwritable])));
    fails_with(message, Given, || kit.persist_for_recovery(ID, snapshots(&[Unwritable, Sound])));
    fails_with(message, Given, || kit.persist_for_recovery("other", snapshots(&[Sound, Unwritable])));
    assert_eq!((ALIVE.load(Ordering::SeqCst), kit.persisted_in_storage(ID).len()), (0, 0));
    // Both calls stored their first snapshot, and nobody waits for a snapshot that a call stored.
    assert_eq!(kit.persisted_in_storage("other").len(), 2);
    let message = "assertion `left == right` failed: Could read only 0 snapshots for [other]";
    fails_holding(ALL, message, || kit.receive_persisted::<Held>("other", 1));
    passes(|| kit.persist_for_recovery(ID, snapshots(&[Sound, Sound])));
    assert_eq!((ALIVE.load(Ordering::SeqCst), kit.persisted_in_storage(ID).len()), (0, 2));
  }

  /// `PersistenceTestKit.scala:517-518`.
  fn read_all_events() {
    let kits = Kits::with_stored(&[Sound, Sound, Unreadable]);
    let kit = &kits.events;
    fails_with("deserialize stored event: ", ReadBack, || kit.persisted_in_storage(ID));
    assert_eq!(ALIVE.load(Ordering::SeqCst), 0);
    let kits = Kits::with_stored(&[Sound, Sound]);
    let kit = &kits.events;
    passes(|| kit.persisted_in_storage(ID));
  }

  /// `PersistenceTestKit.scala:400-404`.
  fn read_all_snapshots() {
    let kits = Kits::with_stored(&[Sound, Sound, Unreadable]);
    let kit = &kits.snapshots;
    fails_with("deserialize stored snapshot: ", ReadBack, || kit.persisted_in_storage(ID));
    assert_eq!(ALIVE.load(Ordering::SeqCst), 0);
    let kits = Kits::with_stored(&[Sound, Sound]);
    let kit = &kits.snapshots;
    passes(|| kit.persisted_in_storage(ID));
  }

  /// `TestOps.scala:153-164`.
  fn expect_an_event() {
    let mut kits = Kits::new();
    let kit = &mut kits.events;
    fails_with("Failed to persist Sound for [holder], got None instead", Given, || {
      kit.expect_next_persisted(ID, given(Sound))
    });
    let mut kits = Kits::with_stored(&[Unreadable]);
    let kit = &mut kits.events;
    fails_with("deserialize event: ", Given, || kit.expect_next_persisted(ID, given(Sound)));
    let mut kits = Kits::with_stored(&[Sound]);
    let kit = &mut kits.events;
    for origin in [Given, Copied, ReadBack] {
      let other = "assertion `left == right` failed: Failed to persist Changed, got Sound instead\n  left: Sound\n right: Changed";
      fails_with(other, origin, || kit.expect_next_persisted(ID, given(Changed)));
    }
    fails_with("Failed to persist 1 for [holder], expected type [u8] but got [", ReadBack, || {
      mem::size_of_val(&kit.expect_next_persisted(ID, 1_u8))
    });
    assert_eq!(ALIVE.load(Ordering::SeqCst), 0);
    passes(|| kit.expect_next_persisted(ID, given(Sound)));
  }

  /// `PersistenceTestKit.scala:343-351`.
  fn expect_a_snapshot() {
    let mut kits = Kits::new();
    let kit = &mut kits.snapshots;
    fails_with("Failed to persist snapshot Sound for [holder], got None instead", Given, || {
      kit.expect_next_persisted(ID, given(Sound))
    });
    let mut kits = Kits::with_stored(&[Unreadable]);
    let kit = &mut kits.snapshots;
    fails_with("deserialize snapshot: ", Given, || kit.expect_next_persisted(ID, given(Sound)));
    let mut kits = Kits::with_stored(&[Sound]);
    let kit = &mut kits.snapshots;
    for origin in [Given, Copied, ReadBack] {
      let other = "assertion `left == right` failed: Failed to persist snapshot Changed, got Sound instead\n  left: Sound\n right: Changed";
      fails_with(other, origin, || kit.expect_next_persisted(ID, given(Changed)));
    }
    fails_with("Failed to persist snapshot 1 for [holder], expected [u8] but got [", ReadBack, || {
      mem::size_of_val(&kit.expect_next_persisted(ID, 1_u8))
    });
    assert_eq!(ALIVE.load(Ordering::SeqCst), 0);
    passes(|| kit.expect_next_persisted(ID, given(Sound)));
  }

  /// `TestOps.scala:187-199`.
  fn expect_a_type() {
    let Kits { mut events, mut snapshots, actors: _actors } = Kits::with_stored(&[Sound]);
    fails_with("Expected [u8] for [holder] but got unexpected [", ReadBack, || {
      mem::size_of_val(&events.expect_next_persisted_type::<u8>(ID))
    });
    fails_with("Expected snapshot [u8] for [holder] but got unexpected [", ReadBack, || {
      mem::size_of_val(&snapshots.expect_next_persisted_type::<u8>(ID))
    });
    assert_eq!(ALIVE.load(Ordering::SeqCst), 0);
    passes(|| events.expect_next_persisted_type::<Held>(ID));
    passes(|| snapshots.expect_next_persisted_type::<Held>(ID));
  }

  /// `TestOps.scala:241-263`.
  fn receive_events_and_snapshots() {
    let Kits { mut events, mut snapshots, actors: _actors } = Kits::with_stored(&[Sound, Sound, Unreadable]);
    fails_with("deserialize event: ", Copied, || events.receive_persisted::<Held>(ID, 3));
    fails_with("deserialize snapshot: ", Copied, || snapshots.receive_persisted::<Held>(ID, 3));
    fails_with("Persisted event for [holder] has type [", ReadBack, || events.receive_persisted::<u8>(ID, 2));
    fails_with("Persisted snapshot for [holder] has type [", ReadBack, || snapshots.receive_persisted::<u8>(ID, 2));
    assert_eq!(ALIVE.load(Ordering::SeqCst), 0);
    passes(|| events.receive_persisted::<Held>(ID, 2));
    passes(|| snapshots.receive_persisted::<Held>(ID, 2));
  }
}

struct FailingPolicy;

impl ProcessingPolicy<SnapshotOperation> for FailingPolicy {
  fn try_process(&self, _: &str, _: &SnapshotOperation) -> ProcessingResult {
    panic!("the policy fails (expected)")
  }
}

/// An aggregate that saves its state after each command and tells how that ended.
fn saver(told: ActorRef<String>) -> EventSourcedBehavior<String, String, Held> {
  EventSourcedBehavior::new(
    ID,
    given(Sound),
    |_: &Held, command: &String| -> EventEffect<String, Held> { EventEffect::persist(command.clone()).into() },
    |state: Held, _: &String| state,
  )
  .snapshot_when(|_, _, _| true)
  .receive_signal(move |_, signal, _| {
    let EffectorSignal::Persistence(signal) = signal else { return Ok(false) };
    told.tell(match signal {
      | EventSourcedSignal::RecoveryCompleted => "recovered".to_owned(),
      | EventSourcedSignal::RecoveryFailed(cause) => format!("not recovered: {cause}"),
      | EventSourcedSignal::SnapshotCompleted(_) => "saved".to_owned(),
      | EventSourcedSignal::SnapshotFailed { cause, .. } => format!("not saved: {cause}"),
      | _ => return Ok(false),
    });
    Ok(true)
  })
}

fn assert_told(told: &TestProbe<String>, start: &str) {
  let text = told.receive_message();
  assert!(text.starts_with(start), "{text}");
}

child_process_tests! {
  /// `SnapshotStorage.scala:38-46`. The plugin reads the snapshot back for the policy.
  fn save_a_snapshot() {
    let kits = Kits::new();
    let told = kits.actors.create_test_probe();
    let actor = kits.actors.spawn(saver(told.actor_ref().clone()).into_behavior());
    assert_told(&told, "recovered");
    ARMED.store(each(ReadBack), Ordering::SeqCst);
    actor.tell("save".to_owned());
    assert_told(&told, "saved");
    kits.snapshots.with_policy(Arc::new(FailingPolicy));
    actor.tell("save".to_owned());
    assert_told(&told, "not saved: the policy fails (expected)");
    ARMED.store(0, Ordering::SeqCst);
  }

  /// `SnapshotStorage.scala:48-56`.
  fn load_a_snapshot() {
    let kits = Kits::with_stored(&[Sound]);
    kits.snapshots.with_policy(Arc::new(FailingPolicy));
    let told = kits.actors.create_test_probe();
    ARMED.store(each(ReadBack), Ordering::SeqCst);
    kits.actors.spawn(saver(told.actor_ref().clone()).into_behavior());
    assert_told(&told, "not recovered: ");
    ARMED.store(0, Ordering::SeqCst);
  }
}

/// An aggregate that persists a sound event and then one that makes the serializer panic.
fn writer() -> EventSourcedBehavior<String, Held, ()> {
  let persist = |_: &(), _: &String| -> EventEffect<Held, ()> {
    EventEffect::persist_all(vec![given(Sound), given(Explosive)]).into()
  };
  EventSourcedBehavior::new(ID, (), persist, |(), _: &Held| ())
}

child_process_tests! {
  /// `EventStorage.scala:57-99`. The plugin reads the events of an operation back for the policy.
  fn read_events_back_for_the_policy() {
    let kits = Kits::new();
    let actor = kits.actors.spawn(writer().into_behavior());
    let told = kits.actors.create_test_probe::<String>();
    ARMED.store(each(ReadBack), Ordering::SeqCst);
    actor.tell("persist".to_owned());
    told.expect_terminated(&actor);
    ARMED.store(0, Ordering::SeqCst);
    assert_eq!(kits.events.persisted_in_storage(ID).len(), 0);
  }
}

type StateKit<'a> = DurableStateBehaviorTestKit<'a, Command, Held, TestKitCommand>;

fn on_command(_: &Held, command: &Command) -> Effect<Held> {
  match (&command.reply, command.persist) {
    | (Some((kind, reply_to)), Some(_)) => {
      let kind = *kind;
      Effect::stop().then_reply(reply_to.clone(), move |_| given(kind)).into()
    },
    | (Some((kind, reply_to)), None) => Effect::reply(reply_to.clone(), given(*kind)).into(),
    | (None, Some(kind)) => Effect::persist(given(kind)).into(),
    | (None, None) => Effect::none().into(),
  }
}

/// Lets `body` run commands against an aggregate that starts with a state of the kind `empty`.
fn with_aggregate(empty: Kind, settings: SerializationSettings, body: impl FnOnce(StateKit<'_>)) {
  let store = Arc::new(InMemoryDurableStateStore::new());
  let persistence = DurableStateTestKitPlugin::persistence_setup(&store);
  let setup = ActorSystemSetup::empty().with_setup(serializers()).with_setup(persistence);
  let quick = TestKitSettings::new().with_single_expect_default_timeout(dilated(Duration::from_millis(100)));
  let actors = ActorTestKit::with_setup_and_settings(NAME, setup, quick);
  let aggregate = DurableStateBehavior::new(ID, given(empty), on_command).into_behavior();
  body(StateKit::with_settings(&actors, store, aggregate, settings));
}

const ON: SerializationSettings = SerializationSettings::ENABLED;
const EQUAL: SerializationSettings = ON.with_verify_equality(true);

fn command(kind: Kind) -> Command {
  Command::new(given(kind))
}

fn persist(kind: Kind) -> Command {
  Command { persist: Some(kind), ..command(Changed) }
}

/// Makes a command that asks for a reply of the kind `reply`.
fn ask(kind: Kind, reply: Kind) -> impl Fn(ActorRef<Held>) -> Command {
  move |reply_to| Command { reply: Some((reply, reply_to)), ..command(kind) }
}

// The actor lets go of its own copy of a command and of its old state. Those drops are not armed. The kit
// holds the command that it was given, copies of the state, the reply, and what its checks make.
child_process_tests! {
  /// `DurableStateBehaviorTestKitImpl.scala:108-117`.
  fn run_a_command() {
    with_aggregate(Sound, ON, |mut kit| {
      for origin in [Given, Copied] {
        fails_holding(one(Unwritable, origin), "Command [Command { held: Unwritable, ", || {
          kit.run_command(command(Unwritable))
        });
        fails_holding(one(Unreadable, origin), "Command [Command { held: Unreadable, ", || {
          kit.run_command(command(Unreadable))
        });
      }
      passes_holding(one(Changed, Given) | each(ReadBack) | one(Sound, Copied), || kit.run_command(command(Changed)));
      let message = "State [Unreadable] isn't serializable: ";
      fails_holding(one(Changed, Given), message, || kit.run_command(persist(Unreadable)));
      fails_holding(one(Unreadable, Copied), message, || kit.run_command(command(Changed)));
    });
    with_aggregate(Sound, EQUAL, |mut kit| {
      let message = "Command [Command { held: Changed, persist: None, reply: None }] isn't serializable: it was read back";
      fails_holding(one(Sound, ReadBack), message, || kit.run_command(command(Changed)));
    });
  }

  /// `DurableStateBehaviorTestKitImpl.scala:173-184`.
  fn check_the_empty_state() {
    with_aggregate(Unwritable, ON, |mut kit| {
      for held in [one(Changed, Given), one(Unwritable, Copied)] {
        fails_holding(held, "Empty State [Unwritable] isn't serializable: ", || kit.run_command(command(Changed)));
      }
    });
  }

  /// `DurableStateBehaviorTestKitImpl.scala:142-145`. The store refuses the state, which stops the actor.
  fn miss_the_state() {
    with_aggregate(Sound, ON.with_verify_state(false), |mut kit| {
      let message = "The DurableStateBehavior did not tell its state. See logs.";
      fails_holding(one(Changed, Given), message, || kit.run_command(persist(Unwritable)));
    });
  }

  /// `DurableStateBehaviorTestKitImpl.scala:119-140`.
  fn run_a_command_with_a_reply() {
    with_aggregate(Sound, ON, |mut kit| {
      fails_holding(one(Unwritable, Given), "Command [Command { held: Unwritable, ", || {
        kit.run_command_with_reply(ask(Unwritable, Sound))
      });
      fails_holding(one(Changed, Given), "Missing expected reply for command [Command { held: Changed, ", || {
        kit.run_command_with_reply(|_: ActorRef<Held>| command(Changed))
      });
      for held in [one(Changed, Given), one(Sound, Copied), one(Unwritable, Given)] {
        fails_holding(held, "Reply [Unwritable] isn't serializable: ", || {
          kit.run_command_with_reply(ask(Changed, Unwritable))
        });
      }
      let held = one(Changed, Given) | one(Sound, Given) | one(Sound, Copied) | each(ReadBack);
      passes_holding(held, || kit.run_command_with_reply(ask(Changed, Sound)));
    });
    with_aggregate(Sound, ON.with_verify_state(false), |mut kit| {
      let message = "The DurableStateBehavior did not tell its state. See logs.";
      fails_holding(one(Sound, Given), message, || {
        kit.run_command_with_reply(|reply_to| Command { persist: Some(Sound), ..ask(Changed, Sound)(reply_to) })
      });
    });
  }

  /// `DurableStateBehaviorTestKitImpl.scala:158-161`. Nobody gets the state that the restart returns.
  fn clear_the_state() {
    with_aggregate(Sound, ON, |mut kit| {
      // The actor drops copies of the empty state, too, and the kit the last one.
      SPARED.store(usize::MAX, Ordering::SeqCst);
      passes_holding(one(Sound, Copied), || kit.clear());
      let drops = usize::MAX - SPARED.load(Ordering::SeqCst);
      SPARED.store(drops - 1, Ordering::SeqCst);
      passes_holding(one(Sound, Copied), || kit.clear());
      assert_eq!(SPARED.load(Ordering::SeqCst), 0);
    });
  }
}
