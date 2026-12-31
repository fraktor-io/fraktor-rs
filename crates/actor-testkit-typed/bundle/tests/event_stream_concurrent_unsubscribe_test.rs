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

//! A publication on the classic stream that another thread unsubscribes from, between the moment the
//! stream picks its recipients and the moment it hands the event to them (#3957).
//!
//! Pekko picks the recipients of an event and then tells each one
//! (`actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-186`), and the typed stream
//! subscribes the typed actor itself (`EventStreamAdapter.scala:35-45`). An `unsubscribe` in between
//! takes the actor out of later publications only.
//!
//! The stream tells the subscribers of the class of the event before those of its superclasses, and a
//! function reference runs on the thread of the publisher. So a function that listens to the classic
//! event itself holds the publication open before the typed subscriber gets it.

use std::{
  sync::{
    mpsc::{self, RecvTimeoutError},
    Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    dead_letter::DeadLetter as ClassicDeadLetter,
    logging::{Error, LogEvent},
    Dropped as ClassicDropped,
  },
  event::EventClass,
};
use fraktor_actor_typed_kernel::{
  behavior::Behaviors,
  eventstream::{AllDeadLetters, DeadLetter, Dropped, EventStream},
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const CONVERSION_PANIC: &str = "the subscriber cannot read the event";

/// What the subscriber receives. It tells the class that it had subscribed to when it was picked.
#[derive(Debug, PartialEq)]
enum Got {
  Dropped(u32),
  AnyDeadLetter(u32),
  Fence(u32),
}

#[derive(Clone, Debug, PartialEq)]
struct Fence(u32);

impl From<Fence> for Got {
  fn from(fence: Fence) -> Self {
    Self::Fence(fence.0)
  }
}

impl From<Dropped> for Got {
  fn from(event: Dropped) -> Self {
    Self::Dropped(event.with_message::<u32, _>(|number| *number).expect("a number"))
  }
}

impl From<AllDeadLetters> for Got {
  fn from(event: AllDeadLetters) -> Self {
    let number = match &event {
      | AllDeadLetters::Dropped(event) => event.with_message::<u32, _>(|number| *number),
      | other => panic!("no other event is published: {other:?}"),
    };
    Self::AnyDeadLetter(number.expect("a number"))
  }
}

fn dropped(kit: &ActorTestKit, number: u32) -> ClassicDropped {
  ClassicDropped::new(number, "published by the test", None, kit.system().classic().dead_letters())
}

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

/// Waits until the typed stream has carried out every command that it was sent before.
fn settle(kit: &ActorTestKit, number: u32) {
  let probe = kit.create_test_probe::<Fence>();
  let stream = kit.system().event_stream();
  stream.tell(EventStream::subscribe(probe.actor_ref().clone()));
  stream.tell(EventStream::publish(Fence(number)));
  probe.expect_message(Fence(number));
  stream.tell(EventStream::unsubscribe(probe.actor_ref().clone()));
}

/// Publishes `event` on the classic stream from a thread of its own, and runs `between` once the
/// stream has picked the recipients and before it tells the typed ones. Returns how often the event
/// class was published.
fn publish_around<E: Send + Sync + 'static>(kit: &ActorTestKit, event: E, between: impl FnOnce()) -> usize {
  let classic = kit.system().classic();
  let stream = classic.event_stream();
  let (picked, wait_until_picked) = mpsc::channel();
  let (release, wait_for_release) = mpsc::channel::<()>();
  let wait_for_release = Mutex::new(wait_for_release);
  let limit = limit();
  let gate = classic.downgrade().function_ref("gate", move |_, _| {
    picked.send(()).expect("the test counts the publications");
    // The test lets go of the sender to release every publication.
    let released = wait_for_release.lock().expect("no publication panics here").recv_timeout(limit);
    assert_eq!(released, Err(RecvTimeoutError::Disconnected), "the test releases the publication in time");
  });
  assert!(stream.subscribe(Some(gate.clone()), EventClass::of::<E>()));
  let publisher = thread::spawn({
    let stream = stream.clone();
    move || stream.publish(event)
  });
  wait_until_picked.recv_timeout(limit).expect("the stream picks the recipients");
  between();
  drop(release);
  publisher.join().expect("the publication returns");
  stream.unsubscribe_all(Some(gate));
  1 + wait_until_picked.try_iter().count()
}

#[test]
fn an_event_reaches_the_subscriber_that_unsubscribes_after_it_was_picked() {
  let kit = ActorTestKit::new("ConcurrentUnsubscribe");
  let stream = kit.system().event_stream();
  let probe = kit.create_test_probe::<Got>();
  stream.tell(EventStream::subscribe(probe.actor_ref().narrow::<Dropped>()));
  settle(&kit, 0);

  publish_around(&kit, dropped(&kit, 1), || {
    stream.tell(EventStream::unsubscribe(probe.actor_ref().clone()));
    settle(&kit, 1);
  });
  probe.expect_message(Got::Dropped(1));

  // A later publication no longer picks the subscriber.
  kit.system().classic().event_stream().publish(dropped(&kit, 2));
  stream.tell(EventStream::subscribe(probe.actor_ref().narrow::<Fence>()));
  stream.tell(EventStream::publish(Fence(2)));
  probe.expect_message(Got::Fence(2));
}

#[test]
fn an_event_keeps_the_conversion_of_the_subscription_that_it_was_picked_for() {
  let kit = ActorTestKit::new("ConcurrentResubscribe");
  let stream = kit.system().event_stream();
  let probe = kit.create_test_probe::<Got>();
  stream.tell(EventStream::subscribe(probe.actor_ref().narrow::<Dropped>()));
  settle(&kit, 0);

  publish_around(&kit, dropped(&kit, 1), || {
    stream.tell(EventStream::unsubscribe(probe.actor_ref().clone()));
    stream.tell(EventStream::subscribe(probe.actor_ref().narrow::<AllDeadLetters>()));
    settle(&kit, 1);
  });
  probe.expect_message(Got::Dropped(1));

  kit.system().classic().event_stream().publish(dropped(&kit, 2));
  probe.expect_message(Got::AnyDeadLetter(2));
}

#[test]
fn a_dead_letter_for_a_subscriber_that_stops_after_it_was_picked_is_dropped() {
  let kit = ActorTestKit::new("ConcurrentStop");
  let stream = kit.system().event_stream();
  let subscriber = kit.spawn(Behaviors::ignore::<DeadLetter>());
  stream.tell(EventStream::subscribe(subscriber.clone()));
  settle(&kit, 0);

  let nobody = kit.system().classic().dead_letters();
  let letter = ClassicDeadLetter::new(1_u32, nobody.clone(), nobody);
  // A dead letter of the dead letter would go to the same subscriber again, and so on
  // (`dispatch/Mailboxes.scala:70`).
  let published = publish_around(&kit, letter, || kit.stop(&subscriber));
  assert_eq!(published, 1, "the stream does not publish the dead letter again");
}

/// Panics as the event is turned into the message of the subscriber.
#[derive(Debug)]
struct Unreadable;

impl From<Dropped> for Unreadable {
  fn from(_: Dropped) -> Self {
    panic!("{CONVERSION_PANIC}");
  }
}

#[test]
fn a_conversion_that_panics_reaches_neither_the_publisher_nor_the_other_subscribers() {
  let kit = ActorTestKit::new("PanickingConversion");
  let stream = kit.system().event_stream();
  let (log, errors) = mpsc::channel();
  let classic = kit.system().classic();
  let broken = kit.create_test_probe::<Unreadable>();
  let listener = classic.downgrade().function_ref("errors", move |_, message| {
    let error = message.downcast_ref::<Error>().expect("an error");
    // Nobody listens any more once the test has ended.
    drop(log.send((error.log_source().to_string(), error.cause_message().map(str::to_string))));
  });
  assert!(classic.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
  let probe = kit.create_test_probe::<Got>();
  stream.tell(EventStream::subscribe(broken.actor_ref().narrow::<Dropped>()));
  stream.tell(EventStream::subscribe(probe.actor_ref().narrow::<Dropped>()));
  settle(&kit, 0);

  for number in 1..=2 {
    classic.event_stream().publish(dropped(&kit, number));
    probe.expect_message(Got::Dropped(number));
    let logged = errors.recv_timeout(limit()).expect("the panic is logged");
    assert_eq!(logged, (broken.actor_ref().path().to_string(), Some(CONVERSION_PANIC.to_string())));
  }
}
