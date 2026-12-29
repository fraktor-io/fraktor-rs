// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamSpec.scala`.

use std::{
  sync::{Arc, Condvar, Mutex, PoisonError},
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  behavior::Behaviors,
  context::ActorContext,
  eventstream::{DeadLetter, EventStream},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

#[derive(Clone, Debug, PartialEq, Eq)]
struct EventObj;

#[derive(Clone, Debug, PartialEq, Eq)]
struct EventClass;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Depth1;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Depth2;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Level1 {
  Depth2(Depth2),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Root {
  Depth1(Depth1),
  Level1(Level1),
}

impl From<Depth2> for Level1 {
  fn from(event: Depth2) -> Self {
    Self::Depth2(event)
  }
}

impl From<Depth1> for Root {
  fn from(event: Depth1) -> Self {
    Self::Depth1(event)
  }
}

impl From<Level1> for Root {
  fn from(event: Level1) -> Self {
    Self::Level1(event)
  }
}

struct CountDownLatch {
  released: Mutex<bool>,
  condvar: Condvar,
}

impl CountDownLatch {
  fn new() -> Self {
    Self { released: Mutex::new(false), condvar: Condvar::new() }
  }

  fn count_down(&self) {
    let mut guard = self.released.lock().unwrap_or_else(PoisonError::into_inner);
    *guard = true;
    self.condvar.notify_all();
  }

  fn await_timeout(&self, timeout: Duration) -> bool {
    let guard = self.released.lock().unwrap_or_else(PoisonError::into_inner);
    let (guard, _) =
      self.condvar.wait_timeout_while(guard, timeout, |released| !*released).unwrap_or_else(PoisonError::into_inner);
    *guard
  }
}

#[test]
fn system_event_stream_can_register_subscribers() {
  let kit = ActorTestKit::new("EventStreamSpecRegister");
  let event_obj_listener: TestProbe<EventObj> = kit.create_test_probe();
  let event_class_listener: TestProbe<EventClass> = kit.create_test_probe();

  let event_stream = kit.system().event_stream();
  event_stream.tell(EventStream::subscribe(event_obj_listener.actor_ref().clone()));
  event_stream.tell(EventStream::subscribe(event_class_listener.actor_ref().clone()));

  event_stream.tell(EventStream::publish(EventObj));
  event_stream.tell(EventStream::publish(EventClass));
  event_obj_listener.expect_message(EventObj);
  event_class_listener.expect_message(EventClass);
}

#[test]
fn system_event_stream_can_accept_published_events() {
  let kit = ActorTestKit::new("EventStreamSpecPublish");
  let event_obj_listener: TestProbe<EventObj> = kit.create_test_probe();

  let event_stream = kit.system().event_stream();
  event_stream.tell(EventStream::publish(EventClass));
  event_stream.tell(EventStream::subscribe(event_obj_listener.actor_ref().clone()));
  event_stream.tell(EventStream::publish(EventObj));
  event_obj_listener.expect_message(EventObj);
}

#[test]
fn system_event_stream_can_dispatch_events_to_subscribers_of_that_type() {
  let kit = ActorTestKit::new("EventStreamSpecDispatch");
  let short_wait = kit.test_kit_settings().dilated(Duration::from_millis(100));
  let event_obj_listener: TestProbe<EventObj> = kit.create_test_probe();
  let event_class_listener: TestProbe<EventClass> = kit.create_test_probe();

  let event_stream = kit.system().event_stream();
  event_stream.tell(EventStream::subscribe(event_obj_listener.actor_ref().clone()));
  event_stream.tell(EventStream::subscribe(event_class_listener.actor_ref().clone()));

  event_stream.tell(EventStream::publish(EventObj));
  event_obj_listener.expect_message(EventObj);
  event_class_listener.expect_no_message_within(short_wait);

  event_stream.tell(EventStream::publish(EventClass));
  event_class_listener.expect_message(EventClass);
  event_obj_listener.expect_no_message_within(short_wait);
}

#[test]
fn system_event_stream_can_unsubscribe_subscribers() {
  let kit = ActorTestKit::new("EventStreamSpecUnsubscribe");
  let short_wait = kit.test_kit_settings().dilated(Duration::from_millis(100));
  let event_obj_listener: TestProbe<EventObj> = kit.create_test_probe();

  let event_stream = kit.system().event_stream();
  event_stream.tell(EventStream::subscribe(event_obj_listener.actor_ref().clone()));
  event_stream.tell(EventStream::unsubscribe(event_obj_listener.actor_ref().clone()));
  event_stream.tell(EventStream::publish(EventObj));

  event_obj_listener.expect_no_message_within(short_wait);
}

#[test]
fn system_event_stream_can_be_subscribed_by_message_adapter_for_dead_letter() {
  let kit = ActorTestKit::new("EventStreamSpecDeadLetterAdapter");
  let short_wait = kit.test_kit_settings().dilated(Duration::from_millis(100));
  let probe: TestProbe<String> = kit.create_test_probe();
  let probe_ref = probe.actor_ref().clone();

  let actor_ref = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let adapter = context.message_adapter::<DeadLetter>(|dead_letter| {
      dead_letter.with_message::<String, _>(Clone::clone).unwrap_or_default()
    });
    context.system().event_stream().tell(EventStream::subscribe(adapter));

    let probe_ref = probe_ref.clone();
    Behaviors::receive_message(move |msg: String| {
      probe_ref.tell(msg);
      Behaviors::same()
    })
  }));

  actor_ref.tell(String::from("init"));
  probe.expect_message(String::from("init"));
  probe.expect_no_message_within(short_wait);

  kit.system().dead_letters::<String>().tell(String::from("msg1"));
  kit.system().dead_letters::<String>().tell(String::from("msg2"));
  kit.system().dead_letters::<String>().tell(String::from("msg3"));

  probe.expect_message(String::from("msg1"));
  probe.expect_message(String::from("msg2"));
  probe.expect_message(String::from("msg3"));
}

#[test]
fn system_event_stream_does_not_cause_infinite_loop_when_stopping_subscribed_by_message_adapter_for_dead_letter() {
  let kit = ActorTestKit::new("EventStreamSpecDeadLetterStop");
  let latch = Arc::new(CountDownLatch::new());
  let actor_latch = Arc::clone(&latch);
  let wait_timeout = kit.test_kit_settings().dilated(Duration::from_secs(10));

  let actor_ref = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let adapter = context.message_adapter::<DeadLetter>(|dead_letter| {
      dead_letter.with_message::<String, _>(Clone::clone).unwrap_or_default()
    });
    context.system().event_stream().tell(EventStream::subscribe(adapter));

    let actor_latch = Arc::clone(&actor_latch);
    Behaviors::receive_message(move |msg: String| {
      assert!(actor_latch.await_timeout(wait_timeout), "latch should be released before timeout");
      if msg == "stop" {
        Behaviors::stopped()
      } else {
        Behaviors::same()
      }
    })
  }));

  actor_ref.tell(String::from("msg1"));
  actor_ref.tell(String::from("stop"));
  actor_ref.tell(String::from("msg2"));
  actor_ref.tell(String::from("msg3"));
  latch.count_down();

  kit.create_test_probe::<()>().expect_terminated(&actor_ref);
}

#[test]
fn system_event_stream_subscriber_listens_for_all_subclasses_of_events() {
  let kit = ActorTestKit::new("EventStreamSpecSubclasses");
  let short_wait = kit.test_kit_settings().dilated(Duration::from_millis(100));
  let root_event_listener: TestProbe<Root> = kit.create_test_probe();
  let level1_event_listener: TestProbe<Level1> = kit.create_test_probe();
  let root_event_listener_for_level1: TestProbe<Root> = kit.create_test_probe();

  let event_stream = kit.system().event_stream();
  event_stream.tell(EventStream::declare_subclass::<Depth1, Root>());
  event_stream.tell(EventStream::declare_subclass::<Depth2, Level1>());
  event_stream.tell(EventStream::declare_subclass::<Level1, Root>());
  event_stream.tell(EventStream::subscribe(root_event_listener.actor_ref().clone()));
  event_stream.tell(EventStream::subscribe(level1_event_listener.actor_ref().clone()));
  event_stream.tell(EventStream::subscribe(root_event_listener_for_level1.actor_ref().narrow::<Level1>()));

  event_stream.tell(EventStream::publish(Depth1));
  root_event_listener.expect_message(Root::Depth1(Depth1));
  level1_event_listener.expect_no_message_within(short_wait);
  root_event_listener_for_level1.expect_no_message_within(short_wait);

  event_stream.tell(EventStream::publish(Depth2));
  root_event_listener.expect_message(Root::Level1(Level1::Depth2(Depth2)));
  level1_event_listener.expect_message(Level1::Depth2(Depth2));
  root_event_listener_for_level1.expect_message(Root::Level1(Level1::Depth2(Depth2)));
}
