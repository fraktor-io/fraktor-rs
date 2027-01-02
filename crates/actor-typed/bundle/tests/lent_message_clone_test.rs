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

//! The `Clone` of a message that a serializer keeps, run by a reader and by an actor (#4178).
//!
//! In Pekko the event, the serializer and the actor refer to one object
//! (`actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564`), so nobody copies it, and a
//! reader may read it while another reading goes on. Here a reader of the box and an actor get a
//! clone while the serializer keeps the message. So the `Clone` of the user runs in the middle of a
//! reading, and it may read the same event, or panic beside other values of the user.
//!
//! Every test runs in a process of its own, as a second panic during an unwind ends the process, and
//! a reader that waits for itself never returns.

use std::{
  any::Any,
  env,
  panic::{self, AssertUnwindSafe},
  process::{Command, Stdio},
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{dead_letter::DeadLetter as ClassicDeadLetter, setup::ActorSystemSetup},
  event::EventClass,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationSettings, Serializer, SerializerId,
  },
};
use fraktor_actor_typed_kernel::{actor_system::ActorSystem, behavior::Behaviors, eventstream::DeadLetter};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const IN_CHILD: &str = "FRAKTOR_LENT_MESSAGE_CLONE_CHILD";
const CLONE_PANIC: &str = "the clone panics (expected)";

/// Runs `body` in a child process of this binary, which has to end by itself and without an abort.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let mut child = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    // A backtrace for each panic would take most of the time.
    .env("RUST_BACKTRACE", "0")
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .expect("the test binary runs again");
  let factor = TestTimeFactor::from_env();
  let deadline = Instant::now() + factor.dilated(Duration::from_secs(20));
  let is_stuck = loop {
    if child.try_wait().expect("the state of the child").is_some() {
      break false;
    }
    if Instant::now() >= deadline {
      child.kill().expect("the child that waits for itself is ended");
      break true;
    }
    thread::sleep(factor.dilated(Duration::from_millis(5)));
  };
  let output = child.wait_with_output().expect("the output of the child");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(!is_stuck, "{name} waits for itself:\n{stdout}\n{stderr}");
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// What the next `Clone` of a [`Kept`] does.
static ON_CLONE: Mutex<Option<fn()>> = Mutex::new(None);
/// The handle that the serializer keeps.
static HELD_BY_SERIALIZER: Mutex<Option<Message>> = Mutex::new(None);
/// The event that everybody reads.
static EVENT: Mutex<Option<Arc<DeadLetter>>> = Mutex::new(None);
/// What the readings inside a `Clone` have found.
static READ_IN_CLONE: Mutex<Vec<Option<u8>>> = Mutex::new(Vec::new());
/// Whether the drops of the values of the user panic.
static ARMED: AtomicBool = AtomicBool::new(false);

fn drop_of_a_user_value(name: &str) {
  assert!(!ARMED.load(Ordering::SeqCst), "the drop of {name} panics (expected)");
}

/// The message that the serializer keeps.
#[derive(Debug, PartialEq)]
struct Kept(u8);

impl Clone for Kept {
  fn clone(&self) -> Self {
    let on_clone = ON_CLONE.lock().unwrap().take();
    if let Some(on_clone) = on_clone {
      on_clone();
    }
    Self(self.0)
  }
}

impl Drop for Kept {
  fn drop(&mut self) {
    drop_of_a_user_value("a message");
  }
}

/// A value that the closure of a reader owns.
struct Captured(u8);

impl Captured {
  /// Borrows the whole value, so that a closure owns it and no copy of its number.
  const fn number(&self) -> u8 {
    self.0
  }
}

impl Drop for Captured {
  fn drop(&mut self) {
    drop_of_a_user_value("a captured value");
  }
}

/// Keeps what it has read back.
struct Keeper;

impl Serializer for Keeper {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9002)
  }

  fn class_name(&self) -> &str {
    "app.Keeper"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(HELD_BY_SERIALIZER.lock().unwrap().insert(Message::new(Kept(2))).clone())
  }
}

/// Makes the event whose message the serializer keeps, in its box.
fn keep_an_event() -> Arc<DeadLetter> {
  let serialization = SerializationSetup::new(|cx| {
    let bound = cx.types().register_cloneable::<Kept>("app.Kept");
    vec![SerializerDetails::new("app", Arc::new(Keeper) as Arc<dyn Serializer>, vec![bound])]
  });
  let settings = SerializationSettings::default().with_serialize_messages(true).with_no_verification_prefixes(&[]);
  let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(serialization);
  let mut system = ActorSystem::<()>::with_setup(Behaviors::ignore(), "Kept", Arc::new(ChannelBoundary::new()), setup);
  let (sender, letters) = mpsc::channel();
  let subscriber = Behaviors::receive_message(move |letter: ClassicDeadLetter| {
    sender.send(letter).unwrap();
    Behaviors::same()
  });
  let subscriber = system.system_actor_of(subscriber, "subscriber").unwrap().classic_ref().unwrap();
  system.classic().event_stream().subscribe(Some(subscriber), EventClass::of::<ClassicDeadLetter>());
  system.run_until_idle();
  system.dead_letters::<Kept>().unsafe_upcast::<Kept>().tell(Kept(1));
  system.run_until_idle();
  let event = Arc::new(DeadLetter::from_classic(letters.try_recv().expect("the subscriber gets the dead letter")));
  *EVENT.lock().unwrap() = Some(event.clone());
  event
}

fn read_by_type() -> Option<u8> {
  let event = EVENT.lock().unwrap().clone().expect("the event");
  event.with_message(|kept: &Kept| kept.0)
}

fn read_as_a_box(event: &DeadLetter) -> Option<u8> {
  event.with_message(|boxed: &Box<dyn Any + Send>| boxed.downcast_ref::<Kept>().expect("the message").0)
}

/// Reads the event in the middle of a `Clone`, on its thread and on another one that it waits for.
fn read_in_the_clone() {
  let here = read_by_type();
  let elsewhere = thread::spawn(read_by_type).join().expect("the other reader returns");
  READ_IN_CLONE.lock().unwrap().extend([here, elsewhere]);
}

/// Hands the envelope of `event` to an actor of a system without `serialize-messages`, and returns what
/// that actor got.
fn taken_by_an_actor(event: &DeadLetter) -> Option<Kept> {
  let (sender, received) = mpsc::channel();
  let guardian = Behaviors::receive_message(move |kept: Kept| {
    sender.send(kept).unwrap();
    Behaviors::same()
  });
  let mut system = ActorSystem::new(guardian, "Taker", Arc::new(ChannelBoundary::new()));
  system.run_until_idle();
  let target = system.guardian().classic_ref().unwrap();
  target.tell(event.classic().message().clone(), target.no_sender());
  system.run_until_idle();
  received.try_recv().ok()
}

#[test]
fn a_clone_reads_the_event_that_a_reader_of_the_box_reads() {
  in_a_child_process("a_clone_reads_the_event_that_a_reader_of_the_box_reads", || {
    let event = keep_an_event();
    *ON_CLONE.lock().unwrap() = Some(read_in_the_clone);
    assert_eq!(read_as_a_box(&event), Some(2));
    assert_eq!(*READ_IN_CLONE.lock().unwrap(), [Some(2), Some(2)]);
    assert_eq!(read_by_type(), Some(2));
  });
}

#[test]
fn a_clone_reads_the_event_whose_message_an_actor_takes() {
  in_a_child_process("a_clone_reads_the_event_whose_message_an_actor_takes", || {
    let event = keep_an_event();
    *ON_CLONE.lock().unwrap() = Some(read_in_the_clone);
    assert_eq!(taken_by_an_actor(&event), Some(Kept(2)));
    assert_eq!(*READ_IN_CLONE.lock().unwrap(), [Some(2), Some(2)]);
    // The actor has taken the message for good.
    assert_eq!(read_by_type(), None);
  });
}

#[test]
fn a_panicking_clone_reaches_the_reader_when_the_drop_of_its_closure_panics() {
  in_a_child_process("a_panicking_clone_reaches_the_reader_when_the_drop_of_its_closure_panics", || {
    let event = keep_an_event();
    *ON_CLONE.lock().unwrap() = Some(|| {
      ARMED.store(true, Ordering::SeqCst);
      panic!("{CLONE_PANIC}");
    });
    let captured = Captured(3);
    let read = move |_: &Box<dyn Any + Send>| captured.number();
    let failure = panic::catch_unwind(AssertUnwindSafe(|| event.with_message(read))).expect_err("the clone panics");
    ARMED.store(false, Ordering::SeqCst);
    assert_eq!(failure.downcast_ref::<String>().map(String::as_str), Some(CLONE_PANIC));
    // The message is still in its envelope.
    assert_eq!(read_by_type(), Some(2));
    assert_eq!(read_as_a_box(&event), Some(2));
  });
}

#[test]
fn an_actor_gets_its_message_when_the_serializer_lets_go_of_it_during_the_clone() {
  in_a_child_process("an_actor_gets_its_message_when_the_serializer_lets_go_of_it_during_the_clone", || {
    let event = keep_an_event();
    *ON_CLONE.lock().unwrap() = Some(|| {
      let held = HELD_BY_SERIALIZER.lock().unwrap().take();
      drop(held);
      ARMED.store(true, Ordering::SeqCst);
    });
    // The kernel drops one of the two values, and the actor gets the other one.
    let taken = taken_by_an_actor(&event);
    ARMED.store(false, Ordering::SeqCst);
    assert_eq!(taken, Some(Kept(2)));
  });
}
