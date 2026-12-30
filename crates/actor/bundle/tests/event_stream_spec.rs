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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala
// First ported from v1.7.1 (SHA 9a54d1294c3ac7821bbed3c940769c3d5027d1ff).
// v2.0.0 adds the case "remove one unrelated subscription or all subscriptions
// for the same actor" (upstream 25f8b12436, #3658).
//
// The original file holds one suite of 18 cases. The port keeps every case and
// its name, and it keeps the class hierarchy (A, B2, B3, C) and the trait
// hierarchy (T, AT, ATT, BT, BTT, CC, CCATBT) the original declares. Rust has
// no run-time class hierarchy, so each case declares the super-type relation
// explicitly on the stream before it subscribes: Pekko reads the relation from
// `Class.isAssignableFrom`, the port from the declared subclasses.
//
// Four differences need a note:
//   * The original names loggers, the log level, the unhandled-message
//     switch, and the event stream debug flag in configuration text. The goal
//     does not read configuration text, so the port passes the same choices
//     programmatically: the loggers and the level go to
//     `start_default_loggers`, the unhandled forwarder is started by
//     `start_unhandled_message_forwarder`, the debug flag of a stream the case
//     builds itself is the second argument of `EventStream::new`, and the
//     debug flag of a system's stream (`configUnhandledWithDebug`) is
//     `DebugSettings::with_event_stream` in the system's setup.
//   * The two null cases (subscribe and unsubscribe) pass `None`, which is the
//     owner decision that maps Scala's `null` to `Option`; the rejection is a
//     panic whose message is "subscriber is null", as the original's
//     `IllegalArgumentException` is a broken precondition.
//   * Case 14 uses an actor of the same system as the stream, and cases 16 and
//     17 use probes of that system. The original takes them from another
//     system; the cross-system variants of cases 14 and 16-17 are
//     `r1_event_stream_unsubscribes_already_terminated_actor_from_other_system`
//     and `r3_event_stream_debug_watching_and_unwatching_for_cross_system_probe`
//     in `cross_system_death_watch_test.rs` (#449, #649).
//   * `within` runs its body with the waits clamped to the time that is left, so
//     the final `expectNoMessage()` inside it checks up to the end of the scope,
//     as Pekko's `remainingOrDefault` does.
//
// Two helpers stand in for original helpers: `expect_msg_all_of` cannot be
// ported as value equality over heterogeneous messages, so case 4 takes both
// messages with `receive_n` and looks each one up by type; and
// `expectMsgType[AT]` cannot downcast to a declared parent in Rust, so the
// cases assert the concrete event the message carries (`CCATBT`), which is the
// value the original's cast yields.

use core::any::Any;
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetterLogLimit;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetterSettings;
use fraktor_actor_kernel::kernel::actor::logging::{
  Debug, Error, Info, InitializeLogger, LogEvent, LogLevel, LoggerInitialized, Warning,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::UnhandledMessage;
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::ImplicitSender;

// Pekko's argument-less expects use `single-expect-default`; the port spells
// that wait out.
use core::fmt;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
fn default_timeout() -> Duration {
  Duration::from_secs(3)
}

fn one_second() -> Duration {
  Duration::from_secs(1)
}

fn poll_interval() -> Duration {
  Duration::from_millis(100)
}

// Original: `EventStreamSpec.M(i: Int)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct M(i32);

// Original: `EventStreamSpec.SetTarget(ref: ActorRef)`.
//
// The field is called `target` because `ref` is a Rust keyword.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SetTarget {
  target: ActorRef,
}

// Original: `EventStreamSpec.MyLog`. The logger subscribes to `SetTarget` and
// `UnhandledMessage` when it is initialized, answers "OK" when it learns where
// to forward, and forwards every log event and unhandled message to that
// destination.
//
// Pekko starts the destination at `context.system.deadLetters`; nothing is
// forwarded before `SetTarget` arrives, so the port keeps no destination until
// then.
struct MyLog {
  destination: Option<ActorRef>,
}

impl MyLog {
  fn new() -> Self {
    Self { destination: None }
  }
}

impl Actor for MyLog {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(initialize) = message.downcast_ref::<InitializeLogger>() {
      let bus = initialize.bus();
      bus.subscribe(Some(context.self_ref()), EventClass::of::<SetTarget>());
      bus.subscribe(Some(context.self_ref()), EventClass::of::<UnhandledMessage>());
      let sender = context.sender();
      context.tell(&sender, LoggerInitialized);
      return Ok(());
    }
    if let Some(set_target) = message.downcast_ref::<SetTarget>() {
      self.destination = Some(set_target.target.clone());
      let target = set_target.target.clone();
      context.tell(&target, Message::new("OK"));
      return Ok(());
    }
    if message.is::<Debug>()
      || message.is::<Info>()
      || message.is::<Warning>()
      || message.is::<Error>()
      || message.is::<UnhandledMessage>()
    {
      if let Some(destination) = self.destination.clone() {
        context.tell(&destination, message);
      }
    };
    Ok(())
  }
}

// Original: the actor of case 13 that forwards every message to a probe.
struct ForwardToProbe {
  target: ActorRef,
}

impl ForwardToProbe {
  fn new(target: ActorRef) -> Self {
    Self { target }
  }
}

impl Actor for ForwardToProbe {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.target.forward(message, context);
    Ok(())
  }
}

// Original: the actor of case 14 that ignores every message.
struct IgnoringActor;

impl Actor for IgnoringActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

// Original: `EventStreamSpec.A`, `B2`, `B3`, `C`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct A;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct B2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct B3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct C;

// Original: `EventStreamSpec.T`, `AT`, `ATT`, `BT`, `BTT`, `CC`, `CCATBT`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct T;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct At;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Att;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Bt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Btt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Cc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CcAtBt;

// Original: `configUnhandledWithDebug`, which turns on
// `pekko.actor.debug.event-stream` and `pekko.actor.debug.unhandled` and turns
// off `pekko.log-dead-letters`. The cases that use it read only the debug
// events of the subscriptions and of the unsubscriber, so the port passes the
// two settings those depend on: the event stream debug flag and no dead letter
// listener.
fn spec_with_event_stream_debug(system_name: &str) -> FraktorSpec {
  let setup = ActorSystemSetup::empty()
    .and(DebugSettings::defaults().with_event_stream(true))
    .and(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  FraktorSpec::with_setup(system_name, setup)
}

// Original: the class and trait hierarchy that `classOf` answers in Pekko.
// `CcAtBt` extends `CC`, `ATT`, and `BTT`; the declarations repeat the original
// parents instead of only the direct ones, as Scala writes them.
fn declare_event_stream_hierarchy(stream: &EventStream) {
  stream.declare_subclass::<B2, A>();
  stream.declare_subclass::<B3, A>();
  stream.declare_subclass::<C, B2>();
  stream.declare_subclass::<At, T>();
  stream.declare_subclass::<Att, At>();
  stream.declare_subclass::<Bt, T>();
  stream.declare_subclass::<Btt, Bt>();
  stream.declare_subclass::<CcAtBt, Cc>();
  stream.declare_subclass::<CcAtBt, Att>();
  stream.declare_subclass::<CcAtBt, Btt>();
}

// Original: `expectMsg(event)`.
fn expect_event<E: Any + Clone + PartialEq + fmt::Debug>(spec: &mut FraktorSpec, expected: &E) {
  let received: E = spec.expect_msg_type();
  assert_eq!(&received, expected);
}

// Original: `fishForDebugMessage(a, messagePrefix)`.
fn fish_for_debug_message(probe: &mut TestProbe, message_prefix: &str) {
  probe.fish_for_message(default_timeout(), |message| match message.downcast_ref::<Debug>() {
    | Some(debug) => debug.message().is_some_and(|text| text.starts_with(message_prefix)),
    | None => false,
  });
}

// Original: `verifyLevel(bus, level)`.
//
// The original builds one `Seq[LogEvent]`; a Rust `publish` names the concrete
// type, so the port publishes each event on its own and then takes the events
// whose level the logger accepted, in the same order the original publishes.
fn verify_level(bus: &EventStream, spec: &mut FraktorSpec, level: LogLevel) {
  let debug = Debug::new(String::new(), 0, "debug");
  let info = Info::new(String::new(), 0, "info");
  let warning = Warning::new(String::new(), 0, "warning");
  let error = Error::new(String::new(), 0, "error");
  bus.publish(debug);
  bus.publish(info);
  bus.publish(warning);
  bus.publish(error);
  if LogLevel::Debug <= level {
    let event: Debug = spec.expect_msg_type();
    assert_eq!(event.message(), Some("debug"));
  }
  if LogLevel::Info <= level {
    let event: Info = spec.expect_msg_type();
    assert_eq!(event.message(), Some("info"));
  }
  if LogLevel::Warning <= level {
    let event: Warning = spec.expect_msg_type();
    assert_eq!(event.message(), Some("warning"));
  }
  if LogLevel::Error <= level {
    let event: Error = spec.expect_msg_type();
    assert_eq!(event.message(), Some("error"));
  }
}

// Original: `"remove one unrelated subscription or all subscriptions for the same actor" in { ... }`
//
// The original builds `new EventStream(system, false)`, a stream without debug
// output whose unsubscriber is not started; the port builds the same stream and
// does not start one either. The two channels are `M` and `String`, which are
// unrelated, so removing the `M` subscription leaves the `String` one in place.
#[test]
fn an_event_stream_must_remove_one_unrelated_subscription_or_all_subscriptions_for_the_same_actor() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  let mut listener = TestProbe::new(spec.system_mut());
  assert!(bus.subscribe(Some(listener.ref_handle()), EventClass::of::<M>()));
  assert!(bus.subscribe(Some(listener.ref_handle()), EventClass::of::<String>()));
  bus.publish(M(1));
  bus.publish(String::from("both subscriptions"));
  let received: M = listener.expect_msg_type();
  assert_eq!(received, M(1));
  let received: String = listener.expect_msg_type();
  assert_eq!(received, "both subscriptions");

  assert!(bus.unsubscribe(Some(listener.ref_handle()), EventClass::of::<M>()));
  bus.publish(M(2));
  bus.publish(String::from("remaining subscription"));
  let received: String = listener.expect_msg_type();
  assert_eq!(received, "remaining subscription");
  listener.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(100)));

  bus.unsubscribe_all(Some(listener.ref_handle()));
  bus.publish(M(3));
  bus.publish(String::from("no subscriptions"));
  listener.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(100)));
  spec.terminate();
}

// Original: `"manage subscriptions" in { ... }`
#[test]
fn an_event_stream_must_manage_subscriptions() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), true);
  bus.start_unsubscriber();
  let subscriber = spec.test_actor();

  bus.subscribe(Some(subscriber.clone()), EventClass::of::<M>());
  bus.publish(M(42));
  spec.within(default_timeout(), |spec| {
    expect_event(spec, &M(42));
    bus.unsubscribe_all(Some(subscriber.clone()));
    bus.publish(M(13));
    spec.test_kit_mut().expect_no_message(TestTimeFactor::from_env().dilated(default_timeout()));
  });
  spec.terminate();
}

// Original: `"not allow null as subscriber" in { ... }`
#[test]
fn an_event_stream_must_not_allow_null_as_subscriber() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), true);

  assert_eq!(panic_text(|| bus.subscribe(None, EventClass::of::<M>())), "subscriber is null");
  spec.terminate();
}

// Original: `"not allow null as unsubscriber" in { ... }`
#[test]
fn an_event_stream_must_not_allow_null_as_unsubscriber() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), true);

  assert_eq!(panic_text(|| bus.unsubscribe(None, EventClass::of::<M>())), "subscriber is null");
  assert_eq!(panic_text(|| bus.unsubscribe_all(None)), "subscriber is null");
  spec.terminate();
}

/// Returns the text of the panic `body` raises, as `intercept` returns the
/// exception the original expects; a body that returns fails the test.
fn panic_text<R>(body: impl FnOnce() -> R) -> String {
  let payload = panic::catch_unwind(panic::AssertUnwindSafe(body))
    .err()
    .expect("a null subscriber is refused with a panic, as Pekko throws IllegalArgumentException");
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_string()))
    .expect("the panic carries text")
}

// Original: `"be able to log unhandled messages" in { ... }`
//
// The original publishes into the stream of a second system and compares the
// published message and the Debug event with `expectMsgAllOf`. The port takes
// both messages under one deadline and looks each one up by type, which is the
// same "one of each, nothing else" contract without depending on the order the
// stream delivers them in.
#[test]
fn an_event_stream_must_be_able_to_log_unhandled_messages() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  // `configUnhandled` of the original.
  let setup = ActorSystemSetup::empty().with_setup(DebugSettings::defaults().with_unhandled(true));
  let mut other = FraktorSpec::with_setup("EventStreamSpecUnhandled", setup);
  other.system_mut().start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  let stream = other.system().event_stream();
  let dead_letters = other.system().dead_letters();
  let subscriber = spec.test_actor();
  stream.subscribe(Some(subscriber.clone()), EventClass::any());

  stream.publish(UnhandledMessage::new(42, dead_letters.clone(), dead_letters.clone()));
  let messages = spec.test_kit_mut().receive_n(2, default_timeout());
  assert_eq!(messages.len(), 2);

  let unhandled = messages
    .iter()
    .find_map(|message| message.downcast_ref::<UnhandledMessage>())
    .expect("the unhandled message was not delivered");
  assert_eq!(unhandled.message().downcast_ref::<i32>(), Some(&42));
  assert_eq!(unhandled.sender(), &dead_letters);
  assert_eq!(unhandled.recipient(), &dead_letters);

  let debug =
    messages.iter().find_map(|message| message.downcast_ref::<Debug>()).expect("the debug event was not delivered");
  assert_eq!(debug.level(), LogLevel::Debug);
  let path = dead_letters.path().to_string();
  let text = format!("unhandled message from Actor[{path}]: 42");
  assert_eq!(
    (debug.log_source(), debug.log_class(), debug.message().expect("the event carries a message")),
    (path.as_str(), -1, text.as_str())
  );

  stream.unsubscribe_all(Some(subscriber));
  spec.terminate();
  other.terminate();
}

// Original: `"manage log levels" in { ... }`
#[test]
fn an_event_stream_must_manage_log_levels() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  let logger = spec.system_mut().actor_of(Props::new(MyLog::new));
  bus.start_default_loggers(&[logger], LogLevel::Info).expect("the loggers start");

  bus.publish(SetTarget { target: spec.test_actor() });
  spec.expect_msg("OK");
  spec.within(default_timeout(), |spec| {
    verify_level(&bus, spec, LogLevel::Info);
    bus.set_log_level(LogLevel::Warning);
    verify_level(&bus, spec, LogLevel::Warning);
    bus.set_log_level(LogLevel::Debug);
    verify_level(&bus, spec, LogLevel::Debug);
    bus.set_log_level(LogLevel::Error);
    verify_level(&bus, spec, LogLevel::Error);
  });
  spec.terminate();
}

// Original: `"manage sub-channels using classes" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let a = A;
  let b2 = B2;
  let b3 = B3;
  let c = C;
  let subscriber = spec.test_actor();

  spec.within(default_timeout(), |spec| {
    assert!(bus.subscribe(Some(subscriber.clone()), EventClass::of::<B3>()));
    bus.publish(c);
    bus.publish(b3);
    expect_event(spec, &b3);

    assert!(bus.subscribe(Some(subscriber.clone()), EventClass::of::<A>()));
    bus.publish(c);
    expect_event(spec, &c);
    bus.publish(b2);
    expect_event(spec, &b2);

    // Pekko's `unsubscribe(B2)` removes the value from the B2 key although B2
    // was only reached through the subscription to A, and answers `true`.
    assert!(bus.unsubscribe(Some(subscriber.clone()), EventClass::of::<B2>()));
    bus.publish(c);
    bus.publish(b3);
    bus.publish(a);
    expect_event(spec, &b3);
    expect_event(spec, &a);
    spec.test_kit_mut().expect_no_message(TestTimeFactor::from_env().dilated(default_timeout()));
  });
  spec.terminate();
}

// Original: `"... (update on subscribe)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_update_on_subscribe() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = Cc;
  let tm2 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());
  let mut a3 = TestProbe::new(spec.system_mut());
  let mut a4 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()));
  assert!(bus.subscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()));
  assert!(bus.subscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()));
  bus.publish(tm1);
  bus.publish(tm2);
  // The original casts the received value to the subscribed trait; the port
  // asserts the concrete event, which is the value that cast yields.
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm2);
  let received: Cc = a3.expect_msg_type();
  assert_eq!(received, tm1);
  // The second event is a CCATBT, which reaches a3 through its CC
  // subscription; the port keeps the concrete type the message carries.
  let received: CcAtBt = a3.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a4.expect_msg_type();
  assert_eq!(received, tm2);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()));
  assert!(bus.unsubscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()));
  assert!(bus.unsubscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()));
  spec.terminate();
}

// Original: `"... (update on unsubscribe)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_update_on_unsubscribe() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = Cc;
  let tm2 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());
  let mut a3 = TestProbe::new(spec.system_mut());
  let mut a4 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()));
  assert!(bus.subscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()));
  assert!(bus.subscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()));
  assert!(bus.unsubscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()));
  bus.publish(tm1);
  bus.publish(tm2);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm2);
  a3.expect_no_message(TestTimeFactor::from_env().dilated(one_second()));
  let received: CcAtBt = a4.expect_msg_type();
  assert_eq!(received, tm2);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()));
  assert!(bus.unsubscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()));
  spec.terminate();
}

// Original: `"... (update on unsubscribe all)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_update_on_unsubscribe_all() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = Cc;
  let tm2 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());
  let mut a3 = TestProbe::new(spec.system_mut());
  let mut a4 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()));
  assert!(bus.subscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()));
  assert!(bus.subscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()));
  bus.unsubscribe_all(Some(a3.ref_handle()));
  bus.publish(tm1);
  bus.publish(tm2);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm2);
  a3.expect_no_message(TestTimeFactor::from_env().dilated(one_second()));
  let received: CcAtBt = a4.expect_msg_type();
  assert_eq!(received, tm2);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()));
  assert!(bus.unsubscribe(Some(a4.ref_handle()), EventClass::of::<CcAtBt>()));
  spec.terminate();
}

// Original: `"... (update on publish)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_update_on_publish() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = Cc;
  let tm2 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()));
  bus.publish(tm1);
  bus.publish(tm2);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm2);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()));
  spec.terminate();
}

// Original: `"... (unsubscribe classes used with trait)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_unsubscribe_classes_used_with_trait() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = Cc;
  let tm2 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());
  let mut a3 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Cc>()));
  assert!(bus.subscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Cc>()));
  // The probe subscribed to CC, so unsubscribing it from CCATBT removes the
  // subscription CC gave it to that sub-channel, and answers `true`.
  assert!(bus.unsubscribe(Some(a3.ref_handle()), EventClass::of::<CcAtBt>()));
  bus.publish(tm1);
  bus.publish(tm2);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm2);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm2);
  let received: Cc = a3.expect_msg_type();
  assert_eq!(received, tm1);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Bt>()));
  assert!(bus.unsubscribe(Some(a3.ref_handle()), EventClass::of::<Cc>()));
  spec.terminate();
}

// Original: `"... (subscribe after publish)" in { ... }`
#[test]
fn an_event_stream_must_manage_sub_channels_using_classes_and_traits_subscribe_after_publish() {
  let mut spec = FraktorSpec::new("EventStreamSpec");
  let bus = EventStream::new(spec.system().downgrade(), false);
  declare_event_stream_hierarchy(&bus);
  let tm1 = CcAtBt;
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());

  assert!(bus.subscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  bus.publish(tm1);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm1);
  a2.expect_no_message(TestTimeFactor::from_env().dilated(one_second()));
  assert!(bus.subscribe(Some(a2.ref_handle()), EventClass::of::<Btt>()));
  bus.publish(tm1);
  let received: CcAtBt = a1.expect_msg_type();
  assert_eq!(received, tm1);
  let received: CcAtBt = a2.expect_msg_type();
  assert_eq!(received, tm1);

  assert!(bus.unsubscribe(Some(a1.ref_handle()), EventClass::of::<At>()));
  assert!(bus.unsubscribe(Some(a2.ref_handle()), EventClass::of::<Btt>()));
  spec.terminate();
}

// Original: `"unsubscribe an actor on its termination" in { ... }`
#[test]
fn an_event_stream_must_unsubscribe_an_actor_on_its_termination() {
  let mut spec = spec_with_event_stream_debug("EventStreamSpecUnsubscribeOnTerminated");
  let stream = spec.system().event_stream();
  let mut a1 = TestProbe::new(spec.system_mut());
  let mut a2 = TestProbe::new(spec.system_mut());
  let a1_ref = a1.ref_handle();
  let target = spec.system_mut().actor_of(Props::new(move || ForwardToProbe::new(a1_ref.clone())));
  let tm = A;

  assert!(stream.subscribe(Some(a2.ref_handle()), EventClass::any()));
  assert!(stream.subscribe(Some(target.clone()), EventClass::of::<A>()));
  assert!(!stream.subscribe(Some(target.clone()), EventClass::of::<A>()));

  let sender = ImplicitSender::self_actor_ref(&spec);
  target.tell(PoisonPill, sender);
  fish_for_debug_message(&mut a2, &format!("unsubscribing {target} from all channels"));
  fish_for_debug_message(&mut a2, &format!("unwatching {target}"));

  stream.publish(tm);
  a1.expect_no_message(TestTimeFactor::from_env().dilated(one_second()));
  let received: A = a2.expect_msg_type();
  assert_eq!(received, tm);
  spec.terminate();
}

// Original: `"unsubscribe the actor, when it subscribes already in terminated state" in { ... }`
#[test]
fn an_event_stream_must_unsubscribe_the_actor_when_it_subscribes_already_in_terminated_state() {
  let mut spec = spec_with_event_stream_debug("EventStreamSpecUnsubscribeTerminated");
  let stream = spec.system().event_stream();
  let mut probe = TestProbe::new(spec.system_mut());

  let terminated = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  spec.test_kit_mut().watch(&terminated);
  let sender = ImplicitSender::self_actor_ref(&spec);
  terminated.tell(PoisonPill, sender);
  spec.test_kit_mut().expect_msg_terminated(default_timeout());

  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::any()));
  // The actor is terminated; the subscription is removed again right away.
  assert!(stream.subscribe(Some(terminated.clone()), EventClass::of::<A>()));
  fish_for_debug_message(&mut probe, &format!("unsubscribing {terminated} from all channels"));

  // Once unsubscribed, the same terminated actor can subscribe again.
  let resubscribed = spec.await_assert(default_timeout(), TestTimeFactor::from_env().dilated(poll_interval()), || {
    stream.subscribe(Some(terminated.clone()), EventClass::of::<A>())
  });
  assert!(resubscribed);
  fish_for_debug_message(&mut probe, &format!("unsubscribing {terminated} from all channels"));
  spec.terminate();
}

// Original: `"not allow initializing a TerminatedUnsubscriber twice" in { ... }`
#[test]
fn an_event_stream_must_not_allow_initializing_a_terminated_unsubscriber_twice() {
  let mut spec = FraktorSpec::new("MustNotAllowDoubleInitOfTerminatedUnsubscriber");
  let stream = spec.system().event_stream();
  let probe = TestProbe::new(spec.system_mut());

  let used_as_unsubscriber = stream.init_unsubscriber(probe.ref_handle());
  assert!(!used_as_unsubscriber);
  spec.terminate();
}

// Original: `"unwatch an actor from unsubscriber when that actor unsubscribes from the stream" in { ... }`
#[test]
fn an_event_stream_must_unwatch_an_actor_from_unsubscriber_when_that_actor_unsubscribes_from_the_stream() {
  let mut spec = spec_with_event_stream_debug("MustUnregisterDuringUnsubscribe");
  let stream = spec.system().event_stream();
  let mut a1 = TestProbe::new(spec.system_mut());
  let a2 = TestProbe::new(spec.system_mut());
  let a2_ref = a2.ref_handle();

  assert!(stream.subscribe(Some(a1.ref_handle()), EventClass::of::<Debug>()));
  assert!(stream.subscribe(Some(a2_ref.clone()), EventClass::of::<A>()));
  fish_for_debug_message(&mut a1, &format!("watching {a2_ref}"));

  stream.unsubscribe_all(Some(a2_ref.clone()));
  fish_for_debug_message(&mut a1, &format!("unwatching {a2_ref}"));
  spec.terminate();
}

// Original: `"unwatch an actor from unsubscriber when that actor unsubscribes from channels it subscribed" in { ... }`
#[test]
fn an_event_stream_must_unwatch_an_actor_from_unsubscriber_when_that_actor_unsubscribes_from_channels_it_subscribed() {
  let mut spec = spec_with_event_stream_debug("MustUnregisterWhenNoMoreChannelSubscriptions");
  let stream = spec.system().event_stream();
  declare_event_stream_hierarchy(&stream);
  let mut a1 = TestProbe::new(spec.system_mut());
  let a2 = TestProbe::new(spec.system_mut());
  let a2_ref = a2.ref_handle();

  assert!(stream.subscribe(Some(a1.ref_handle()), EventClass::of::<Debug>()));
  assert!(stream.subscribe(Some(a2_ref.clone()), EventClass::of::<A>()));
  assert!(stream.subscribe(Some(a2_ref.clone()), EventClass::of::<T>()));
  // The unsubscriber starts to watch each time; watching is idempotent.
  fish_for_debug_message(&mut a1, &format!("watching {a2_ref}"));
  fish_for_debug_message(&mut a1, &format!("watching {a2_ref}"));

  assert!(stream.unsubscribe(Some(a2_ref.clone()), EventClass::of::<A>()));
  fish_for_debug_message(&mut a1, &format!("unsubscribing {a2_ref} from channel {}", EventClass::of::<A>()));
  a1.expect_no_message(TestTimeFactor::from_env().dilated(one_second()));

  assert!(stream.unsubscribe(Some(a2_ref.clone()), EventClass::of::<T>()));
  // The two entries are produced on different paths, so their order is not
  // fixed; both must arrive.
  let first: Debug = a1.expect_msg_type();
  let second: Debug = a1.expect_msg_type();
  let entries = [
    first.message().expect("the event carries a message").to_string(),
    second.message().expect("the event carries a message").to_string(),
  ];
  let channel_t = format!("unsubscribing {a2_ref} from channel {}", EventClass::of::<T>());
  let unwatching = format!("unwatching {a2_ref}, since has no subscriptions");
  assert!(entries.iter().any(|entry| entry.starts_with(&channel_t)));
  assert!(entries.iter().any(|entry| entry.starts_with(&unwatching)));
  a1.expect_no_message(TestTimeFactor::from_env().dilated(one_second()));

  assert!(!stream.unsubscribe(Some(a2_ref), EventClass::of::<T>()));
  spec.terminate();
}
