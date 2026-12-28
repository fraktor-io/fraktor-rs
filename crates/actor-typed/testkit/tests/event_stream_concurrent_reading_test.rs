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

// Pekko's `DeadLetter` and `UnhandledMessage` hold their message as a plain
// reference (`actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564`,
// `Actor.scala:297`), so every subscriber of the same event reads it, at any
// time, even at once with another subscriber (#2476).

use std::{
  sync::mpsc::{self, RecvTimeoutError},
  thread,
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  eventstream::{DeadLetter, UnhandledMessage},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, FishingOutcome, TestKitSettings};

/// Reads one event from two threads: `first` stays inside its closure until
/// `second` has returned, or until the second subscriber could not return
/// for the dilated wait, and returns what `second` read and whether it
/// returned while `first` was still reading.
fn read_at_once<E, Read, Value>(first: E, second: E, read: Read, value: Value) -> (Option<u32>, bool)
where
  E: Send + 'static,
  Read: FnOnce(&E, &mut dyn FnMut(&u32)) -> Option<()> + Send + 'static,
  Value: FnOnce(&E) -> Option<u32>,
{
  let (entered_tx, entered_rx) = mpsc::channel();
  let (read_tx, read_rx) = mpsc::channel();
  let wait = TestKitSettings::new().dilated(Duration::from_millis(500));
  let first = thread::spawn(move || {
    let mut returned_while_reading = false;
    let read_first = read(&first, &mut |_| {
      entered_tx.send(()).unwrap();
      returned_while_reading = match read_rx.recv_timeout(wait) {
        | Ok(()) => true,
        | Err(RecvTimeoutError::Timeout) => false,
        | Err(RecvTimeoutError::Disconnected) => panic!("the second reader went away"),
      };
    });
    assert_eq!(read_first, Some(()), "the first subscriber reads the message");
    returned_while_reading
  });
  entered_rx.recv().unwrap();
  let read_second = value(&second);
  // The first reader may already have given up waiting.
  let _ignored = read_tx.send(());
  let returned_while_reading = first.join().unwrap();
  (read_second, returned_while_reading)
}

#[test]
fn two_subscribers_read_the_same_dead_letter_at_once() {
  let kit = ActorTestKit::new("ConcurrentDeadLetter");
  let first = kit.create_dead_letter_probe();
  let second = kit.create_dead_letter_probe();
  let actor = kit.spawn(Behaviors::ignore::<u32>());
  kit.stop(&actor);
  actor.tell(7);

  let first_letter = first
    .fish_for_message(first.remaining_or_default(), "dead letter carrying u32", |letter| {
      if letter.with_message::<u32, _>(|_| ()).is_some() {
        FishingOutcome::Complete
      } else {
        FishingOutcome::ContinueAndIgnore
      }
    })
    .pop()
    .expect("first probe received dead letter");
  let (read_second, returned_while_reading) = read_at_once(
    first_letter,
    second.receive_message(),
    |letter: &DeadLetter, f| letter.with_message::<u32, _>(|message| f(message)),
    |letter: &DeadLetter| letter.with_message::<u32, _>(|message| *message),
  );

  assert_eq!(read_second, Some(7), "the second subscriber reads the message the first one is reading");
  assert!(!returned_while_reading, "the second subscriber waits for the message instead of reading nothing");
}

fn unstashing() -> Behavior<u32> {
  Behaviors::receive_message(|_: u32| Behaviors::unhandled())
}

#[test]
fn two_subscribers_read_the_same_unhandled_message_at_once() {
  let kit = ActorTestKit::new("ConcurrentUnhandled");
  let first = kit.create_unhandled_message_probe();
  let second = kit.create_unhandled_message_probe();
  // A message unstashed into a behavior that leaves it unhandled is
  // published with its value, as `StashBuffer.unstash` does.
  let actor = kit.spawn(Behaviors::with_stash(1, |stash| {
    stash.stash(7);
    Behaviors::receive(move |context, _: u32| stash.unstash_all(context, unstashing()))
  }));
  actor.tell(0);

  let first_unhandled = first
    .fish_for_message(first.remaining_or_default(), "unhandled message carrying u32", |unhandled| {
      if unhandled.with_message::<u32, _>(|_| ()).is_some() {
        FishingOutcome::Complete
      } else {
        FishingOutcome::ContinueAndIgnore
      }
    })
    .pop()
    .expect("first probe received unhandled message");
  let (read_second, returned_while_reading) = read_at_once(
    first_unhandled,
    second.receive_message(),
    |unhandled: &UnhandledMessage, f| unhandled.with_message::<u32, _>(|message| f(message)),
    |unhandled: &UnhandledMessage| unhandled.with_message::<u32, _>(|message| *message),
  );

  assert_eq!(read_second, Some(7), "the second subscriber reads the message the first one is reading");
  assert!(!returned_while_reading, "the second subscriber waits for the message instead of reading nothing");
}
