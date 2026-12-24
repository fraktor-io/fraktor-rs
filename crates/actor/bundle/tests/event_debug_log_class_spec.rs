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

// Regression tests for the Debug classes emitted by the unhandled-message
// forwarder, EventStream subscriptions and ActorEventBus.

use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetterLogLimit;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetterSettings;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, LogClass, LogEvent, LogLevel, LogPublisher};
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::UnhandledMessage;
use fraktor_actor_kernel::kernel::event::{ActorEventBus, EventClass, EventStream};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::TestActorRef;
use fraktor_testkit::test_kit::ReceiveWhile;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct IgnoringActor;

impl Actor for IgnoringActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn expect_unhandled_debug(spec: &mut FraktorSpec, sender: &ActorRef, recipient: &ActorRef, expected_class: i32) {
  let messages = spec.test_kit_mut().receive_n(2, Duration::from_secs(3));
  assert_eq!(messages.len(), 2);
  spec.system_mut().run_until_idle();
  spec.test_kit_mut().expect_no_message(Duration::ZERO);

  let unhandled = messages
    .iter()
    .find_map(|message| message.downcast_ref::<UnhandledMessage>())
    .expect("the unhandled message was not delivered");
  assert_eq!(unhandled.message().downcast_ref::<i32>(), Some(&42));
  assert_eq!(unhandled.sender(), sender);
  assert_eq!(unhandled.recipient(), recipient);

  let debug =
    messages.iter().find_map(|message| message.downcast_ref::<Debug>()).expect("the debug event was not delivered");
  assert_eq!(debug.level(), LogLevel::Debug);
  assert!(debug.mdc().is_empty());
  let expected_path = recipient.path().to_string();
  let expected_text = format!("unhandled message from {sender}: 42");
  assert_eq!(
    (debug.log_source(), debug.log_class(), debug.message()),
    (expected_path.as_str(), expected_class, Some(expected_text.as_str())),
    "forwarded Debug (recipient path, recipient class, text naming sender)"
  );
}

fn observe_unhandled(spec: &FraktorSpec) -> EventStream {
  let stream = spec.system().event_stream();
  stream.start_unhandled_message_forwarder();
  for channel in [EventClass::of::<UnhandledMessage>(), EventClass::of::<Debug>()] {
    assert!(stream.subscribe(Some(spec.test_actor()), channel));
  }
  stream
}

#[test]
fn unhandled_delivery_reports_the_recipients_path_and_class_and_names_the_sender() {
  let mut spec = FraktorSpec::new("UnhandledDelivery");
  observe_unhandled(&spec);
  let sender = spec.system().dead_letters();
  let recipient = spec.system_mut().actor_of_named(Props::empty(), "receiver").unwrap();
  assert_ne!(sender.path(), recipient.path());
  recipient.tell(42_i32, sender.clone());
  expect_unhandled_debug(&mut spec, &sender, &recipient, -2);
  spec.terminate();
}

#[test]
fn unhandled_delivery_to_a_guardian_keeps_its_class_through_direct_and_selected_delivery() {
  let mut spec = FraktorSpec::new("UnhandledGuardians");
  observe_unhandled(&spec);
  let sender = spec.system().dead_letters();
  let root = sender.path().parent();
  for (path, class) in [(root.with_child("user"), -3), (root.with_child("system"), -3), (root, -4)] {
    let guardian = spec.system().resolve_actor_ref(&path);
    guardian.tell(42_i32, sender.clone());
    expect_unhandled_debug(&mut spec, &sender, &guardian, class);
    spec.system().actor_selection(&path).tell(42_i32, sender.clone());
    expect_unhandled_debug(&mut spec, &sender, &guardian, class);
  }
  spec.terminate();
}

#[test]
fn unhandled_delivery_distinguishes_children_router_heads_and_test_actor_refs() {
  let mut spec = FraktorSpec::new("UnhandledActorRefs");
  let stream = observe_unhandled(&spec);
  let sender = spec.system().dead_letters();
  let parent = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  spec.system_mut().run_until_idle();
  let child = spec
    .system()
    .downgrade()
    .try_spawn_child(&parent, Props::empty(), Some("child"), SupervisorStrategy::default_strategy())
    .unwrap();
  let router = Props::empty().with_router(RouterConfig::new(PoolKind::Broadcast, 2));
  let head = spec.system_mut().actor_of(router);
  let test_ref = TestActorRef::from_props(spec.system_mut(), Props::empty()).actor_ref();
  for (recipient, class) in [(child, -3), (test_ref, -6)] {
    recipient.tell(42_i32, sender.clone());
    expect_unhandled_debug(&mut spec, &sender, &recipient, class);
  }
  // Pool routers route normal messages to routees and auto-answer `Identify`,
  // so verify the router head's unhandled-message log class (-5) directly.
  stream.publish(UnhandledMessage::new(42_i32, sender.clone(), head.clone()));
  expect_unhandled_debug(&mut spec, &sender, &head, -5);
  spec.terminate();
}

#[test]
fn unhandled_delivery_names_the_sender_as_its_reference_prints_itself() {
  let mut spec = FraktorSpec::new("UnhandledSenderText");
  observe_unhandled(&spec);
  let recipient = spec.system_mut().actor_of_named(Props::empty(), "receiver").unwrap();
  let test_sender = TestActorRef::from_props(spec.system_mut(), Props::empty()).actor_ref();
  let actor_sender = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  spec.system_mut().run_until_idle();
  for (sender, prefix, suffix) in [
    (test_sender.clone(), format!("unhandled message from TestActor[{}]: ", test_sender.path()), "]: 42"),
    (actor_sender.clone(), format!("unhandled message from Actor[{}#", actor_sender.path()), "]: 42"),
  ] {
    recipient.tell(42_i32, sender);
    let messages = spec.test_kit_mut().receive_n(2, Duration::from_secs(3));
    let debug =
      messages.iter().find_map(|message| message.downcast_ref::<Debug>()).expect("the debug event was not delivered");
    let text = debug.message().expect("the event carries a message");
    assert!(text.starts_with(&prefix) && text.ends_with(suffix), "Logging.scala writes the sender's toString: {text}");
  }
  spec.terminate();
}

struct MakeDetachedRef;

impl Actor for MakeDetachedRef {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let stopped = message.downcast_ref::<ActorRef>().unwrap();
    context.sender().tell(context.stopped_noop_ref(stopped), context.self_ref());
    Ok(())
  }
}

#[test]
fn synthetic_unhandled_notifications_keep_zero_for_unclassified_refs() {
  let mut spec = FraktorSpec::new("UnhandledSynthetic");
  let stream = observe_unhandled(&spec);
  let sender = spec.system().dead_letters();
  let observer = spec.test_actor();
  let function = spec.system_mut().function_ref("capture-ask", move |reply_to, _| {
    observer.tell(reply_to.cloned().expect("an ask carries its replier"), observer.clone());
  });
  let _ask = function.ask("capture");
  let reply_to: ActorRef = spec.expect_msg_type();
  let missing = spec.system().resolve_actor_ref(&sender.path().parent().with_child("missing"));
  let old = spec.system_mut().actor_of(Props::empty());
  spec.system_mut().stop(&old);
  spec.system_mut().run_until_idle();
  let maker = spec.system_mut().actor_of(Props::new(|| MakeDetachedRef));
  maker.tell(old.clone(), spec.test_actor());
  let detached: ActorRef = spec.expect_msg_type();
  assert_eq!(old, detached);
  assert_eq!(old.path(), detached.path());
  for recipient in [function, reply_to, missing, detached] {
    stream.publish(UnhandledMessage::new(42_i32, sender.clone(), recipient.clone()));
    expect_unhandled_debug(&mut spec, &sender, &recipient, 0);
  }
  stream.publish(UnhandledMessage::new(42_i32, sender.clone(), old.clone()));
  expect_unhandled_debug(&mut spec, &sender, &old, -2);
  spec.terminate();
}

#[test]
fn subscription_debug_keeps_class_zero_and_explicit_debug_keeps_the_publishers_class() {
  let mut spec = FraktorSpec::new("SubscriptionDebugClass");
  let stream = EventStream::new(spec.system().downgrade(), true);
  assert!(stream.subscribe(Some(spec.test_actor()), EventClass::of::<Debug>()));
  let target = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  let channel = EventClass::of::<i32>();
  assert!(stream.subscribe(Some(target.clone()), channel));
  assert!(stream.unsubscribe(Some(target.clone()), channel));
  stream.unsubscribe_all(Some(target.clone()));
  for text in [
    format!("subscribing {target} to channel {channel}"),
    format!("unsubscribing {target} from channel {channel}"),
    format!("unsubscribing {target} from all channels"),
  ] {
    let debug: Debug = spec.expect_msg_type();
    assert_eq!(
      (debug.log_source(), debug.log_class(), debug.message().expect("the event carries a message")),
      ("EventStream", 0, text.as_str())
    );
  }
  // A stream made directly passes no level until one is set (#1616).
  stream.set_log_level(LogLevel::Debug);
  for class in [i32::MIN, -1, 0, 3, i32::MAX] {
    LogPublisher::new(&stream, "manual", LogClass::new(class)).log::<i32>(LogLevel::Debug, "manual", &[]);
    let debug: Debug = spec.expect_msg_type();
    assert_eq!(debug.log_class(), class);
  }
  spec.terminate();
}

#[test]
fn direct_dead_letters_publication_delivers_exactly_one_notification_and_one_debug_with_empty_mdc() {
  let mut observer = FraktorSpec::new("UnhandledObserver");
  let mut publisher = FraktorSpec::new("UnhandledPublisher");
  publisher.system_mut().start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  let stream = publisher.system().event_stream();
  stream.start_unhandled_message_forwarder();
  stream.subscribe(Some(observer.test_actor()), EventClass::any());
  let dead_letters = publisher.system().dead_letters();
  stream.publish(UnhandledMessage::new(42, dead_letters.clone(), dead_letters.clone()));
  publisher.system_mut().run_until_idle();
  expect_unhandled_debug(&mut observer, &dead_letters, &dead_letters, -1);
  stream.unsubscribe_all(Some(observer.test_actor()));
  observer.terminate();
  publisher.terminate();
}

// The executor and the stream can publish these events in either order.
fn expect_zero_class_logs(spec: &mut FraktorSpec, messages: &[&str]) {
  let mut observed = Vec::new();
  for _ in messages {
    let debug: Debug = spec.expect_msg_type();
    assert_eq!(debug.log_class(), 0, "{}", debug.message().expect("the event carries a message"));
    observed.push(debug.message().expect("the event carries a message").to_string());
  }
  observed.sort();
  let mut expected = messages.to_vec();
  expected.sort();
  assert_eq!(observed, expected);
}

#[test]
fn stream_watch_unwatch_and_termination_debug_keep_class_zero() {
  let mut spec = FraktorSpec::new("StreamWatchDebug");
  let stream = EventStream::new(spec.system().downgrade(), true);
  stream.start_unsubscriber();
  let observer = spec.test_actor();
  let target = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  let watch =
    |actor: &ActorRef| format!("watching {actor} in order to unsubscribe from EventStream when it terminates");
  let terminated = format!("unsubscribe {target} from EventStream, because it was terminated");
  let unwatch = format!("unwatching {target}, since has no subscriptions");
  let all = format!("unsubscribing {target} from all channels");
  let first = EventClass::of::<i32>();
  let second = EventClass::of::<bool>();
  stream.subscribe(Some(observer.clone()), EventClass::of::<Debug>());
  expect_zero_class_logs(&mut spec, &[&watch(&observer)]);

  for channel in [first, second] {
    stream.subscribe(Some(target.clone()), channel);
    expect_zero_class_logs(&mut spec, &[&format!("subscribing {target} to channel {channel}"), &watch(&target)]);
  }
  stream.unsubscribe(Some(target.clone()), first);
  expect_zero_class_logs(&mut spec, &[&format!("unsubscribing {target} from channel {first}")]);
  stream.unsubscribe(Some(target.clone()), second);
  expect_zero_class_logs(&mut spec, &[&format!("unsubscribing {target} from channel {second}"), &unwatch]);

  stream.subscribe(Some(target.clone()), first);
  expect_zero_class_logs(&mut spec, &[&format!("subscribing {target} to channel {first}"), &watch(&target)]);
  stream.unsubscribe_all(Some(target.clone()));
  expect_zero_class_logs(&mut spec, &[&all, &unwatch]);

  stream.subscribe(Some(target.clone()), first);
  expect_zero_class_logs(&mut spec, &[&format!("subscribing {target} to channel {first}"), &watch(&target)]);
  target.tell(PoisonPill, observer);
  expect_zero_class_logs(&mut spec, &[&terminated, &all, &unwatch]);

  stream.subscribe(Some(target.clone()), first);
  expect_zero_class_logs(
    &mut spec,
    &[&format!("subscribing {target} to channel {first}"), &watch(&target), &terminated, &all, &unwatch],
  );
  spec.terminate();
}

#[test]
fn actor_event_bus_watch_removal_and_termination_debug_keep_class_zero() {
  let mut spec = FraktorSpec::new("ActorBusWatchDebug");
  let stream = spec.system().event_stream();
  stream.subscribe(Some(spec.test_actor()), EventClass::of::<Debug>());
  let mut bus = ActorEventBus::new(spec.system().downgrade(), stream, "bus", true, ActorRef::clone);
  expect_zero_class_logs(&mut spec, &["will monitor bus"]);
  let target = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  let classifier = spec.system().dead_letters();
  let registered = format!("registered watch for {target} in bus");
  let unregistered = format!("unregistered watch of {target} in bus");

  assert!(bus.subscribe(target.clone(), classifier.clone()));
  expect_zero_class_logs(&mut spec, &[&registered]);
  assert!(bus.unsubscribe(&target, &classifier));
  expect_zero_class_logs(&mut spec, &[&unregistered]);
  assert!(bus.subscribe(target.clone(), classifier));
  expect_zero_class_logs(&mut spec, &[&registered]);
  target.tell(PoisonPill, spec.test_actor());
  expect_zero_class_logs(
    &mut spec,
    &[&format!("actor {target} has terminated, unsubscribing it from bus"), &unregistered],
  );
  spec.terminate();
}

fn bus_debug(message: &str) -> (String, i32, String) {
  (String::from("ActorClassificationUnsubscriber"), 0, String::from(message))
}

// ActorClassificationUnsubscriber.scala:44-50: Register logs the watch first,
// and `context.watch` then reports an actor that has stopped before.
#[test]
fn actor_event_bus_debug_tells_the_watch_and_then_the_end_of_a_subscriber_that_had_stopped() {
  let mut spec = FraktorSpec::new("ActorBusStoppedSubscriberDebug");
  let stream = spec.system().event_stream();
  stream.subscribe(Some(spec.test_actor()), EventClass::of::<Debug>());
  let mut bus = ActorEventBus::new(spec.system().downgrade(), stream, "bus", true, ActorRef::clone);
  assert_eq!(take_queued_debug_events(&mut spec), [bus_debug("will monitor bus")]);
  let target = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  target.tell(PoisonPill, spec.test_actor());
  assert!(take_queued_debug_events(&mut spec).is_empty());

  assert!(bus.subscribe(target.clone(), spec.system().dead_letters()));
  assert_eq!(
    take_queued_debug_events(&mut spec),
    [
      bus_debug(&format!("registered watch for {target} in bus")),
      bus_debug(&format!("actor {target} has terminated, unsubscribing it from bus")),
      bus_debug(&format!("unregistered watch of {target} in bus")),
    ],
  );
  spec.terminate();
}

// ActorClassificationUnsubscriber.scala:44-50: Register logs the watch before
// `context.watch`, so an end that comes meanwhile is told after it.
#[test]
fn actor_event_bus_debug_tells_an_end_after_the_watch_that_a_listener_hears_of_first() {
  let mut spec = FraktorSpec::new("ActorBusEndDuringRegisterDebug");
  let stream = spec.system().event_stream();
  let target = spec.system_mut().function_ref("target", |_, _| {});
  let registered = format!("registered watch for {target} in bus");
  let system = spec.system().downgrade();
  let ends_the_target = spec.system_mut().function_ref("endsTheTarget", {
    let (target, registered) = (target.clone(), registered.clone());
    move |_, message: Message| {
      if message.downcast_ref::<Debug>().and_then(LogEvent::message) == Some(registered.as_str()) {
        system.stop(&target);
      }
    }
  });
  stream.subscribe(Some(ends_the_target), EventClass::of::<Debug>());
  stream.subscribe(Some(spec.test_actor()), EventClass::of::<Debug>());
  let mut bus = ActorEventBus::new(spec.system().downgrade(), stream, "bus", true, ActorRef::clone);
  assert_eq!(take_queued_debug_events(&mut spec), [bus_debug("will monitor bus")]);

  assert!(bus.subscribe(target.clone(), spec.system().dead_letters()));
  assert_eq!(
    take_queued_debug_events(&mut spec),
    [
      bus_debug(&registered),
      bus_debug(&format!("actor {target} has terminated, unsubscribing it from bus")),
      bus_debug(&format!("unregistered watch of {target} in bus")),
    ],
  );
  assert!(!bus.unsubscribe(&target, &spec.system().dead_letters()));
  spec.terminate();
}

// Subscribes a listener that panics at the lines with `text` in them, as long as
// the flag is set.
fn listener_that_fails_at(spec: &mut FraktorSpec, text: &'static str) -> Arc<AtomicBool> {
  let fails = Arc::new(AtomicBool::new(true));
  let listener = spec.system_mut().function_ref("fails", {
    let fails = Arc::clone(&fails);
    move |_, message: Message| {
      let line = message.downcast_ref::<Debug>().and_then(LogEvent::message);
      let hears_it = line.is_some_and(|line| line.contains(text));
      assert!(!(hears_it && fails.load(Ordering::SeqCst)), "the listener fails");
    }
  });
  spec.system().event_stream().subscribe(Some(listener), EventClass::of::<Debug>());
  fails
}

const REACHES_THE_CALLER: &str = "the panic of the listener reaches the caller";

// ActorClassificationUnsubscriber.scala:44-50: a listener that fails at the line
// of a registration makes Register fail before `context.watch`. So nobody hears
// of the end, and the subscription stays.
#[test]
fn actor_event_bus_debug_listener_that_panics_at_the_first_registration_starts_no_watch() {
  let mut spec = FraktorSpec::new("ActorBusPanicAtFirstRegister");
  let fails = listener_that_fails_at(&mut spec, "registered watch for ");
  let stream = spec.system().event_stream();
  let mut bus = ActorEventBus::new(spec.system().downgrade(), stream, "bus", true, ActorRef::clone);
  let classifier = spec.system().dead_letters();
  let target = spec.system_mut().function_ref("target", |_, _| {});

  let answer = catch_unwind(AssertUnwindSafe(|| bus.subscribe(target.clone(), classifier.clone())));
  fails.store(false, Ordering::SeqCst);
  assert!(answer.is_err(), "{REACHES_THE_CALLER}");

  spec.system_mut().stop(&target);
  assert!(bus.unsubscribe(&target, &classifier), "the end of an actor that is not watched changes nothing");
  spec.terminate();
}

// The same for an actor that is watched already: a restart of the unsubscriber
// keeps its watches (ActorCell.scala:737-740).
#[test]
fn actor_event_bus_debug_listener_that_panics_at_a_registration_ends_no_watch() {
  let mut spec = FraktorSpec::new("ActorBusPanickingListenerDebug");
  let fails = listener_that_fails_at(&mut spec, "registered watch for ");
  let stream = spec.system().event_stream();
  let mut bus = ActorEventBus::new(spec.system().downgrade(), stream, "bus", true, ActorRef::clone);
  let (first, second) = (spec.system().dead_letters(), spec.test_actor());
  let target = spec.system_mut().function_ref("target", |_, _| {});
  fails.store(false, Ordering::SeqCst);
  assert!(bus.subscribe(target.clone(), first.clone()));

  fails.store(true, Ordering::SeqCst);
  let answer = catch_unwind(AssertUnwindSafe(|| bus.subscribe(target.clone(), second.clone())));
  assert!(answer.is_err(), "{REACHES_THE_CALLER}");

  spec.system_mut().stop(&target);
  let left = [&first, &second].map(|classifier| bus.unsubscribe(&target, classifier));
  assert_eq!(left, [false, false], "the end removes both subscriptions");
  spec.terminate();
}

// ActorClassificationUnsubscriber.scala:55-61: a listener that fails at the line
// of a removal makes Unregister fail before `context.unwatch`.
#[test]
fn actor_event_bus_debug_listener_that_panics_at_a_removal_ends_no_watch() {
  let mut spec = FraktorSpec::new("ActorBusPanicAtUnregister");
  let fails = listener_that_fails_at(&mut spec, "unregistered watch of ");
  let stream = spec.system().event_stream();
  let mut bus = ActorEventBus::new(spec.system().downgrade(), stream, "bus", true, ActorRef::clone);
  let (first, second) = (spec.system().dead_letters(), spec.test_actor());
  let target = spec.system_mut().function_ref("target", |_, _| {});
  assert!(bus.subscribe(target.clone(), first.clone()));
  assert!(bus.subscribe(target.clone(), second.clone()));

  let answer = catch_unwind(AssertUnwindSafe(|| bus.unsubscribe(&target, &first)));
  fails.store(false, Ordering::SeqCst);
  assert!(answer.is_err(), "{REACHES_THE_CALLER}");

  spec.system_mut().stop(&target);
  let left = [&first, &second].map(|classifier| bus.unsubscribe(&target, classifier));
  assert_eq!(left, [false, false], "the call removed the first subscription, and the end the second one");
  spec.terminate();
}

// ActorClassificationUnsubscriber.scala:66-72: a listener that fails at the line
// of an end makes Terminated fail before `unsubscribe`. The watch is gone by
// then (DeathWatch.scala:104-109).
#[test]
fn actor_event_bus_debug_listener_that_panics_at_an_end_leaves_the_subscriptions() {
  let mut spec = FraktorSpec::new("ActorBusPanicAtTerminated");
  let fails = listener_that_fails_at(&mut spec, " has terminated, ");
  let stream = spec.system().event_stream();
  let mut bus = ActorEventBus::new(spec.system().downgrade(), stream, "bus", true, ActorRef::clone);
  let classifier = spec.system().dead_letters();
  let target = spec.system_mut().function_ref("target", |_, _| {});
  spec.system_mut().stop(&target);

  let answer = catch_unwind(AssertUnwindSafe(|| bus.subscribe(target.clone(), classifier.clone())));
  fails.store(false, Ordering::SeqCst);
  assert!(answer.is_err(), "{REACHES_THE_CALLER}");

  assert!(bus.unsubscribe(&target, &classifier), "nothing was removed after the line");
  spec.terminate();
}

// EventBus.scala:343-357: the end of a subscriber dissociates it from each of
// its classifiers, and each of them sends an Unregister.
#[test]
fn actor_event_bus_debug_tells_the_end_of_a_subscriber_once_and_each_unregister() {
  let mut spec = FraktorSpec::new("ActorBusTwoClassifiersDebug");
  let stream = spec.system().event_stream();
  stream.subscribe(Some(spec.test_actor()), EventClass::of::<Debug>());
  let mut bus = ActorEventBus::new(spec.system().downgrade(), stream, "bus", true, ActorRef::clone);
  assert_eq!(take_queued_debug_events(&mut spec), [bus_debug("will monitor bus")]);
  let target = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  let registered = bus_debug(&format!("registered watch for {target} in bus"));
  let unregistered = bus_debug(&format!("unregistered watch of {target} in bus"));
  assert!(bus.subscribe(target.clone(), spec.system().dead_letters()));
  assert!(bus.subscribe(target.clone(), spec.test_actor()));
  assert_eq!(take_queued_debug_events(&mut spec), [registered.clone(), registered]);

  target.tell(PoisonPill, spec.test_actor());
  assert_eq!(
    take_queued_debug_events(&mut spec),
    [
      bus_debug(&format!("actor {target} has terminated, unsubscribing it from bus")),
      unregistered.clone(),
      unregistered,
    ],
  );
  spec.terminate();
}

fn watch_message(actor: &ActorRef) -> String {
  format!("watching {actor} in order to unsubscribe from EventStream when it terminates")
}

fn take_queued_debug_events(spec: &mut FraktorSpec) -> Vec<(String, i32, String)> {
  spec.system_mut().run_until_idle();
  let events = spec.test_kit_mut().receive_while(ReceiveWhile::new().max(Duration::ZERO), |message| {
    message.downcast_ref::<Debug>().map(|debug| {
      (
        debug.log_source().to_owned(),
        debug.log_class(),
        debug.message().expect("the event carries a message").to_owned(),
      )
    })
  });
  spec.test_kit_mut().expect_no_message(Duration::ZERO);
  events
}

#[test]
fn terminated_subscriber_debug_reports_unsubscriber_then_event_stream_then_unwatching() {
  let mut spec = FraktorSpec::new("TerminatedSubscriberDebugOrder");
  let stream = EventStream::new(spec.system().downgrade(), true);
  stream.start_unsubscriber();
  let observer = spec.test_actor();
  let target = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  let channel = EventClass::of::<i32>();

  assert!(stream.subscribe(Some(observer.clone()), EventClass::of::<Debug>()));
  expect_zero_class_logs(&mut spec, &[&watch_message(&observer)]);
  assert!(stream.subscribe(Some(target.clone()), channel));
  expect_zero_class_logs(&mut spec, &[&format!("subscribing {target} to channel {channel}"), &watch_message(&target)]);
  spec.system_mut().run_until_idle();
  spec.test_kit_mut().expect_no_message(Duration::ZERO);

  target.tell(PoisonPill, observer);
  let actual = take_queued_debug_events(&mut spec);
  assert_eq!(
    actual,
    vec![
      (
        String::from("EventStreamUnsubscriber"),
        0,
        format!("unsubscribe {target} from EventStream, because it was terminated"),
      ),
      (String::from("EventStream"), 0, format!("unsubscribing {target} from all channels")),
      (String::from("EventStreamUnsubscriber"), 0, format!("unwatching {target}, since has no subscriptions")),
    ],
  );
  spec.terminate();
}

#[test]
fn terminated_subscriber_emits_no_debug_when_stream_debug_is_disabled() {
  let mut spec = FraktorSpec::new("TerminatedSubscriberDebugDisabled");
  let stream = EventStream::new(spec.system().downgrade(), false);
  stream.start_unsubscriber();
  let observer = spec.test_actor();
  let target = spec.system_mut().actor_of(Props::new(|| IgnoringActor));

  assert!(stream.subscribe(Some(observer.clone()), EventClass::of::<Debug>()));
  assert!(stream.subscribe(Some(target.clone()), EventClass::of::<i32>()));
  target.tell(PoisonPill, observer);
  assert!(take_queued_debug_events(&mut spec).is_empty());

  stream.publish(Debug::new(String::from("manual"), 7, "probe"));
  assert_eq!(take_queued_debug_events(&mut spec), vec![(String::from("manual"), 7, String::from("probe"))]);
  spec.terminate();
}

#[test]
fn explicit_unsubscribe_all_with_unsubscriber_emits_event_stream_and_unwatching_without_terminated() {
  let mut spec = FraktorSpec::new("ExplicitUnsubscribeAllWithUnsubscriber");
  let stream = EventStream::new(spec.system().downgrade(), true);
  stream.start_unsubscriber();
  let observer = spec.test_actor();
  let target = spec.system_mut().actor_of(Props::new(|| IgnoringActor));
  let channel = EventClass::of::<i32>();

  assert!(stream.subscribe(Some(observer.clone()), EventClass::of::<Debug>()));
  expect_zero_class_logs(&mut spec, &[&watch_message(&observer)]);
  assert!(stream.subscribe(Some(target.clone()), channel));
  expect_zero_class_logs(&mut spec, &[&format!("subscribing {target} to channel {channel}"), &watch_message(&target)]);
  spec.system_mut().run_until_idle();
  spec.test_kit_mut().expect_no_message(Duration::ZERO);

  stream.unsubscribe_all(Some(target.clone()));
  let actual = take_queued_debug_events(&mut spec);
  assert_eq!(
    actual,
    vec![
      (String::from("EventStream"), 0, format!("unsubscribing {target} from all channels")),
      (String::from("EventStreamUnsubscriber"), 0, format!("unwatching {target}, since has no subscriptions")),
    ],
  );
  spec.terminate();
}

#[test]
fn explicit_unsubscribe_all_without_unsubscriber_or_subscriptions_emits_only_event_stream_debug() {
  let mut spec = FraktorSpec::new("ExplicitUnsubscribeAllWithoutUnsubscriber");
  let stream = EventStream::new(spec.system().downgrade(), true);
  let observer = spec.test_actor();
  let target = spec.system_mut().actor_of(Props::new(|| IgnoringActor));

  assert!(stream.subscribe(Some(observer), EventClass::of::<Debug>()));
  assert!(take_queued_debug_events(&mut spec).is_empty());

  stream.unsubscribe_all(Some(target.clone()));
  assert_eq!(
    take_queued_debug_events(&mut spec),
    vec![(String::from("EventStream"), 0, format!("unsubscribing {target} from all channels"))],
  );
  spec.terminate();
}

// #2525, #2446, Pekko v2.0.0 EventStreamUnsubscriber.scala:91-93 and
// EventStream.scala:111-118: starting EventStreamUnsubscriber with debug
// enabled logs `registering unsubscriber with EventStream`, then
// `initialized unsubscriber to: ...`, then `watching ...`.
#[test]
fn starting_event_stream_unsubscriber_with_debug_logs_registering_event() {
  let mut spec = FraktorSpec::new("EventStreamUnsubscriberStartDebug");
  let stream = EventStream::new(spec.system().downgrade(), true);
  let observer = spec.test_actor();
  assert!(stream.subscribe(Some(observer.clone()), EventClass::of::<Debug>()));
  assert!(take_queued_debug_events(&mut spec).is_empty());

  stream.start_unsubscriber();
  let events = take_queued_debug_events(&mut spec);
  assert_eq!(events.len(), 3, "expected registering, initialized, and watching Debug events: {events:?}");
  assert_eq!(
    events[0],
    (String::from("EventStreamUnsubscriber"), 0, String::from("registering unsubscriber with EventStream")),
  );
  assert_eq!(events[1].0, "EventStream");
  assert_eq!(events[1].1, 0);
  assert!(
    events[1].2.starts_with(
      "initialized unsubscriber to: Actor[fraktor://EventStreamUnsubscriberStartDebug/system/eventStreamUnsubscriber-"
    ) && events[1].2.ends_with(", registering 1 initial subscribers with it"),
    "unexpected initialized Debug line: {:?}",
    events[1].2,
  );
  assert_eq!(events[2], (String::from("EventStreamUnsubscriber"), 0, watch_message(&observer)));
  spec.terminate();
}
