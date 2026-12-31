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

//! What a test process needs to make one call of a persistence test kit and to write down what it sees
//! (#3976): values whose drops panic, test kits that hold them, and the notes for the test.

use std::{
  env,
  fmt::{Debug, Formatter, Result as FmtResult},
  io::{self, Write},
  panic::{self, AssertUnwindSafe},
  process::Command as Process,
  sync::{
    atomic::{AtomicU16, AtomicUsize, Ordering},
    Arc, Mutex,
  },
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
use serde::{Deserialize, Serialize};
use Kind::{Changed, Sound, Unreadable, Unwritable};
use Origin::{Copied, Given, ReadBack};

pub(super) const ID: &str = "holder";
const NAME: &str = "TestKitPanicDrop";
const DROP: &str = "the drop of a value panics (expected)";
const POLICY: &str = "the policy fails (expected)";

/// Where a value comes from.
#[derive(Clone, Copy, Debug)]
pub(super) enum Origin {
  /// The test or the handler of an actor makes it.
  Given,
  /// It is a clone.
  Copied,
  /// The serializer reads it back.
  ReadBack,
}

/// The values whose drops panic, one bit for each kind and origin.
pub(super) static ARMED: AtomicU16 = AtomicU16::new(0);
/// How many armed values are dropped well before the others panic.
pub(super) static SPARED: AtomicUsize = AtomicUsize::new(0);

/// What the serializer makes of a value.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Kind {
  Sound,
  /// Cannot be written.
  Unwritable,
  /// Cannot be read back.
  Unreadable,
  /// Is read back as a [`Sound`] one.
  Changed,
}

pub(super) const fn one(kind: Kind, origin: Origin) -> u16 {
  1 << (3 * kind as u16 + origin as u16)
}

/// The values of every kind that come from `origin`.
pub(super) const fn each(origin: Origin) -> u16 {
  one(Sound, origin) | one(Unwritable, origin) | one(Unreadable, origin) | one(Changed, origin)
}

/// A value of the user.
pub(super) struct Held {
  kind: Kind,
  origin: Origin,
}

impl Held {
  pub(super) fn new(kind: Kind, origin: Origin) -> Self {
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
    if ARMED.load(Ordering::SeqCst) & one(self.kind, self.origin) != 0 {
      let spared = SPARED.try_update(Ordering::SeqCst, Ordering::SeqCst, |spared| spared.checked_sub(1));
      assert!(spared.is_ok(), "{DROP}");
    }
  }
}

pub(super) fn given(kind: Kind) -> Held {
  Held::new(kind, Given)
}

/// A command. It asks for a state to persist, for a reply, or for a reply before the actor stops.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Command {
  pub(super) held: Held,
  pub(super) persist: Option<Kind>,
  pub(super) reply: Option<(Kind, ActorRef<Held>)>,
}

impl Command {
  pub(super) const fn new(held: Held) -> Self {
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
      | _ => Err(refused("unreadable")),
    }
  }
}

pub(super) const ALL: u16 = each(Given) | each(Copied) | each(ReadBack);

/// The start of the message with which the call fails.
static MESSAGE: Mutex<String> = Mutex::new(String::new());

/// Writes a line that the test reads, also if the process aborts later.
pub(super) fn note(text: &str) {
  writeln!(io::stdout(), "@{text}").expect("the test reads the notes");
}

/// Makes `call`, in which the drops of the `armed` values panic, and writes down how it ends. A failing
/// call starts its message with `message`. What the call returns is dropped later.
pub(super) fn watch<R>(message: &str, armed: u16, call: impl FnOnce() -> R) {
  message.clone_into(&mut MESSAGE.lock().expect("the message"));
  ARMED.store(armed, Ordering::SeqCst);
  let outcome = panic::catch_unwind(AssertUnwindSafe(call));
  ARMED.store(0, Ordering::SeqCst);
  MESSAGE.lock().expect("the message").clear();
  match outcome {
    | Ok(_) => note("returned"),
    | Err(panic) => {
      let text = panic.downcast_ref::<String>().expect("a formatted message");
      if text == DROP {
        note("hidden");
      } else {
        assert!(!message.is_empty() && text.starts_with(message), "{text}");
        note("failed");
      }
    },
  }
}

/// Writes down the panics of drops and the message of the call.
pub(super) fn note_panics() {
  panic::set_hook(Box::new(|panic| {
    let message = MESSAGE.lock().map(|message| message.clone()).unwrap_or_default();
    match panic.payload_as_str() {
      | Some(DROP) => note("drop"),
      | Some(text) if !message.is_empty() && text.starts_with(&message) => note("raised"),
      | _ => eprintln!("{panic}"),
    }
  }));
}

fn serializers() -> SerializationSetup {
  SerializationSetup::new(|cx| {
    let types = cx.types();
    let types = vec![types.register::<Held>("example.Held"), types.register::<Command>("example.Command")];
    vec![SerializerDetails::new("held", Arc::new(HeldSerializer), types)]
  })
}

/// The test kits of a journal and of a snapshot store.
pub(super) struct Kits {
  pub(super) actors: ActorTestKit,
  pub(super) events: PersistenceTestKit,
  pub(super) snapshots: SnapshotTestKit,
}

impl Kits {
  pub(super) fn new() -> Self {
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
  pub(super) fn with_stored(kinds: &[Kind]) -> Self {
    let mut kits = Self::new();
    kits.events.persist_for_recovery(ID, events(kinds));
    kits.snapshots.persist_for_recovery(ID, snapshots(kinds));
    (kits.events, kits.snapshots) = Self::unread(&kits.actors);
    kits
  }
}

pub(super) fn events(kinds: &[Kind]) -> Vec<Message> {
  kinds.iter().map(|kind| Message::new(given(*kind))).collect()
}

pub(super) fn snapshots(kinds: &[Kind]) -> Vec<(SnapshotMeta, Message)> {
  (1..).zip(events(kinds)).map(|(number, payload)| (SnapshotMeta::new(number, 0), payload)).collect()
}

pub(super) struct FailingPolicy;

impl ProcessingPolicy<SnapshotOperation> for FailingPolicy {
  fn try_process(&self, _: &str, _: &SnapshotOperation) -> ProcessingResult {
    panic!("{POLICY}")
  }
}

/// An aggregate that saves its state after each command and tells how that ended.
pub(super) fn saver(told: ActorRef<String>) -> EventSourcedBehavior<String, String, Held> {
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

/// What the aggregate tells is how the call of the plugin ended.
pub(super) fn watch_plugin(told: &TestProbe<String>, good: &str, act: impl FnOnce()) {
  POLICY.clone_into(&mut MESSAGE.lock().expect("the message"));
  ARMED.store(each(ReadBack), Ordering::SeqCst);
  act();
  let text = told.receive_message();
  ARMED.store(0, Ordering::SeqCst);
  match text {
    | text if text == good => note("returned"),
    | text if text.contains(DROP) => note("hidden"),
    | text => {
      assert!(text.starts_with("not "), "{text}");
      note("failed");
    },
  }
}

pub(super) type StateKit<'a> = DurableStateBehaviorTestKit<'a, Command, Held, TestKitCommand>;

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
pub(super) fn with_aggregate(empty: Kind, settings: SerializationSettings, body: impl FnOnce(StateKit<'_>)) {
  let store = Arc::new(InMemoryDurableStateStore::new());
  let persistence = DurableStateTestKitPlugin::persistence_setup(&store);
  let setup = ActorSystemSetup::empty().with_setup(serializers()).with_setup(persistence);
  let quick = TestKitSettings::new().with_single_expect_default_timeout(dilated(Duration::from_millis(100)));
  let actors = ActorTestKit::with_setup_and_settings(NAME, setup, quick);
  let aggregate = DurableStateBehavior::new(ID, given(empty), on_command).into_behavior();
  body(StateKit::with_settings(&actors, store, aggregate, settings));
}

/// How the test process of a call ended.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Outcome {
  Open,
  Returned,
  Failed,
  Hidden,
  Aborted,
}

/// What a test process has written down.
pub(super) struct Report {
  /// The call has panicked with its own message.
  pub(super) has_raised: bool,
  /// A drop has panicked, after that message if there is one.
  pub(super) has_let_go: bool,
  pub(super) outcome: Outcome,
  pub(super) stored: usize,
  pub(super) unseen: usize,
}

impl Report {
  /// Runs `test` of this binary in a new process, with `case` in the variable `variable`.
  pub(super) fn of(test: &str, variable: &str, case: &str) -> Self {
    let output = Process::new(env::current_exe().expect("the path of this test binary"))
      .args(["--exact", test, "--nocapture"])
      .env(variable, case)
      .output()
      .expect("the test binary runs again");
    let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    let notes: Vec<_> = stdout.lines().filter_map(|line| line.split_once('@')).map(|(_, note)| note).collect();
    let number = |name: &str| {
      notes.iter().find_map(|note| note.strip_prefix(name)).map_or(0, |number| number.trim().parse().expect("a number"))
    };
    let end = notes.iter().find_map(|note| match *note {
      | "returned" => Some(Outcome::Returned),
      | "failed" => Some(Outcome::Failed),
      | "hidden" => Some(Outcome::Hidden),
      | _ => None,
    });
    let is_aborted = !output.status.success() && stderr.contains("panic in a destructor during cleanup");
    let outcome = match end {
      | Some(end) if output.status.success() => end,
      | None if is_aborted => Outcome::Aborted,
      | _ => panic!("{case} ended with {}:\n{stdout}\n{stderr}", output.status),
    };
    let raised = notes.iter().position(|note| *note == "raised");
    let has_let_go = notes[raised.unwrap_or(0)..].contains(&"drop");
    let (stored, unseen) = (number("stored "), number("unseen "));
    Self { has_raised: raised.is_some(), has_let_go, outcome, stored, unseen }
  }
}
