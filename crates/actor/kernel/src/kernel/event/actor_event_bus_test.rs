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

use std::panic::{self, AssertUnwindSafe};
use std::slice;
use std::string::{String, ToString};
use std::sync::{mpsc, Arc};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::{Debug, Error, LogEvent};
use crate::kernel::actor::Terminated;
use crate::kernel::event::{EventClass, EventStream};
use crate::kernel::message::Message;
use crate::kernel::tests::ChannelBoundary;

use super::ActorEventBus;

mod actor_event_bus_order_mbt_test;
mod actor_event_bus_swap_mbt_test;
mod event_bus_classification_mbt_test;
mod event_bus_classification_pbt_test;
mod event_bus_cleanup_mbt_test;

#[test]
fn dropping_a_bus_releases_its_subscriptions_before_the_subscriber_stops() {
  let mut system = ActorSystem::new("DroppedBusTable", Arc::new(ChannelBoundary::new()));
  let subscriber = system.function_ref("subscriber", |_, _| {});
  let classifier = system.dead_letters();
  let mut bus = ActorEventBus::new(system.downgrade(), system.event_stream(), "DroppedBusTable.Bus", true, {
    let classifier = classifier.clone();
    move |_: &u32| classifier.clone()
  });
  assert!(bus.subscribe(subscriber.clone(), classifier));
  let mappings = Arc::downgrade(&bus.mappings);
  assert!(mappings.upgrade().is_some());
  assert!(!system.is_actor_terminated(&subscriber));

  drop(bus);

  assert!(
    mappings.upgrade().is_none(),
    "the termination callback must not retain the subscriptions after the bus is dropped"
  );
  assert!(!system.is_actor_terminated(&subscriber));
  system.terminate();
}

#[test]
fn an_expired_stream_leaves_the_subscriptions_unchanged_on_termination() {
  let mut system = ActorSystem::new("ExpiredBusStream", Arc::new(ChannelBoundary::new()));
  // The system retains its default stream, so use an independently owned stream.
  let stream = EventStream::new(system.downgrade(), false);
  let stream_weak = stream.downgrade();
  let subscriber = system.function_ref("subscriber", |_, _| {});
  let classifier = system.dead_letters();
  let mut bus = ActorEventBus::new(system.downgrade(), stream, "ExpiredBusStream.Bus", true, {
    let classifier = classifier.clone();
    move |_: &u32| classifier.clone()
  });
  assert!(bus.subscribe(subscriber.clone(), classifier.clone()));
  // Retain only the subscriptions, to exercise the expiration of the stream
  // independently of theirs.
  let mappings = Arc::clone(&bus.mappings);
  let before = mappings.get();
  assert_eq!(before.subscribers_of(&classifier), slice::from_ref(&subscriber));
  assert!(before.watches(&subscriber));
  assert!(stream_weak.upgrade().is_some());

  drop(bus);
  assert!(stream_weak.upgrade().is_none(), "the callback must not retain the independent stream");
  system.stop(&subscriber);

  assert!(system.is_actor_terminated(&subscriber));
  assert!(
    Arc::ptr_eq(&mappings.get(), &before),
    "stream upgrade failure must leave the subscription and its registration unchanged"
  );
  system.terminate();
}

/// Pekko's `ManagedActorClassification.publish` sends `_ ! event` from the
/// bus, which is no actor, so the subscribers get `Actor.noSender`
/// (EventBus.scala:395-398), which a function reference receives as `None`
/// (#1810).
#[test]
fn publish_reaches_a_subscriber_with_no_sender() {
  let mut system = ActorSystem::new("ActorBusPublishSender", Arc::new(ChannelBoundary::new()));
  let (senders_to, senders) = mpsc::channel();
  let subscriber = system.function_ref("subscriber", move |sender: Option<&ActorRef>, message: Message| {
    if message.downcast_ref::<u32>().is_some() {
      drop(senders_to.send(sender.cloned()));
    }
  });
  let classifier = system.dead_letters();
  let mut bus = ActorEventBus::new(system.downgrade(), system.event_stream(), "ActorBusPublishSender.Bus", false, {
    let classifier = classifier.clone();
    move |_: &u32| classifier.clone()
  });
  assert!(bus.subscribe(subscriber, classifier));

  bus.publish(&7_u32);
  system.run_until_idle();

  assert_eq!(senders.try_recv().expect("the subscriber receives the event"), None);
}

/// A bus of `home` that delivers every event to the subscribers of its dead letters.
fn dead_letters_bus(home: &ActorSystem) -> (ActorEventBus<u32>, ActorRef) {
  let classifier = home.dead_letters();
  let bus = ActorEventBus::new(home.downgrade(), home.event_stream(), "ForeignSubscriber.Bus", true, {
    let classifier = classifier.clone();
    move |_: &u32| classifier.clone()
  });
  (bus, classifier)
}

/// #2830: the bus holds a reference of its own system that watches the
/// subscribers of others. The subscriber holds it for the watch, so it must go
/// with the bus, and the subscriber must go once nobody else holds it.
#[test]
fn dropping_a_bus_releases_the_watcher_of_another_systems_subscriber() {
  let home = ActorSystem::new("DroppedBusHome", Arc::new(ChannelBoundary::new()));
  let mut other = ActorSystem::new("DroppedBusSubscriber", Arc::new(ChannelBoundary::new()));
  let subscriber = other.function_ref("subscriber", |_, _| {});
  let (mut bus, classifier) = dead_letters_bus(&home);
  assert!(bus.subscribe(subscriber.clone(), classifier));
  let mappings = Arc::downgrade(&bus.mappings);
  let watcher = bus.foreign_watcher.as_ref().expect("the bus watches the subscriber").downgrade();

  drop(bus);

  assert!(watcher.is_gone(), "neither /system nor the live subscriber keeps the watcher");
  assert!(mappings.upgrade().is_none());
  assert!(!other.is_actor_terminated(&subscriber));
  let released = subscriber.downgrade();
  other.stop(&subscriber);
  drop(subscriber);
  assert!(released.is_gone(), "the system of the bus does not keep the subscriber");
  home.terminate();
  other.terminate();
}

/// #2830, Pekko v2.0.0 event/ActorClassificationUnsubscriber.scala:55-61:
/// every way out of the bus ends the watch in the other system as well.
#[test]
fn leaving_the_bus_ends_the_watch_in_the_other_system() {
  let leave: [fn(&mut ActorEventBus<u32>, &ActorRef, &ActorRef); 2] = [
    |bus, subscriber, classifier| assert!(bus.unsubscribe(subscriber, classifier)),
    |bus, subscriber, _| bus.unsubscribe_all(subscriber),
  ];
  for (leaves, told) in [(None, 1), (Some(leave[0]), 0), (Some(leave[1]), 0)] {
    let mut home = ActorSystem::new("LeftBusHome", Arc::new(ChannelBoundary::new()));
    let mut other = ActorSystem::new("LeftBusSubscriber", Arc::new(ChannelBoundary::new()));
    let subscriber = other.function_ref("subscriber", |_, _| {});
    let (mut bus, classifier) = dead_letters_bus(&home);
    let (ends_to, ends) = mpsc::channel();
    // It stands in for the watcher of the bus, to see what the watch brings.
    bus.foreign_watcher = Some(home.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<Terminated>() {
        match ends_to.send(()) {
          | Ok(()) | Err(_) => {},
        }
      }
    }));
    assert!(bus.subscribe(subscriber.clone(), classifier.clone()));

    if let Some(leaves) = leaves {
      leaves(&mut bus, &subscriber, &classifier);
    }
    other.stop(&subscriber);

    assert_eq!(ends.try_iter().count(), told);
    drop(bus);
    home.terminate();
    other.terminate();
  }
}

/// A subscriber that had stopped before needs no watch (#2830).
#[test]
fn a_stopped_subscriber_of_another_system_leaves_at_once() {
  let home = ActorSystem::new("StoppedBusHome", Arc::new(ChannelBoundary::new()));
  let mut other = ActorSystem::new("StoppedBusSubscriber", Arc::new(ChannelBoundary::new()));
  let subscriber = other.function_ref("subscriber", |_, _| {});
  other.stop(&subscriber);
  let (mut bus, classifier) = dead_letters_bus(&home);
  assert!(bus.subscribe(subscriber.clone(), classifier.clone()));
  assert!(bus.mappings.get().subscribers_of(&classifier).is_empty());
  assert!(!bus.unsubscribe(&subscriber, &classifier));
  assert!(bus.foreign_watcher.is_none());
  home.terminate();
  other.terminate();
}

/// #2830: once a subscriber has stopped, the bus and its watcher hold neither
/// the subscriber nor its system, though the bus goes on.
#[test]
fn a_live_bus_releases_a_stopped_subscriber_and_its_system() {
  let home = ActorSystem::new("LiveBusHome", Arc::new(ChannelBoundary::new()));
  let mut other = ActorSystem::new("LiveBusSubscriber", Arc::new(ChannelBoundary::new()));
  let other_system = other.downgrade();
  let subscriber = other.function_ref("subscriber", |_, _| {});
  let released = subscriber.downgrade();
  let (mut bus, classifier) = dead_letters_bus(&home);
  assert!(bus.subscribe(subscriber.clone(), classifier));

  other.stop(&subscriber);
  // The bus lets go of the state it saw last when it is used again.
  bus.publish(&1);
  drop(subscriber);
  assert!(released.is_gone(), "the live bus does not keep the stopped subscriber");

  other.terminate();
  drop(other);
  assert!(other_system.boundary_gate().is_none(), "the live bus does not keep the other system");
  assert!(bus.foreign_watcher.is_some());
  drop(bus);
  home.terminate();
}

/// #2830: a termination callback that fails at the end of the watcher does not
/// reach the owner that drops the bus, also while that owner unwinds.
#[test]
fn a_failing_termination_callback_does_not_escape_the_drop_of_a_bus() {
  for unwinds in [false, true] {
    let home = ActorSystem::new("FailingDropHome", Arc::new(ChannelBoundary::new()));
    let mut other = ActorSystem::new("FailingDropSubscriber", Arc::new(ChannelBoundary::new()));
    let subscriber = other.function_ref("subscriber", |_, _| {});
    let (mut bus, classifier) = dead_letters_bus(&home);
    assert!(bus.subscribe(subscriber, classifier));
    let watcher = bus.foreign_watcher.clone().expect("the bus watches the subscriber");
    home.downgrade().on_termination({
      let watcher = watcher.clone();
      move |ended| assert!(*ended != watcher, "the callback fails")
    });

    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      let _bus = bus;
      assert!(!unwinds, "the owner fails");
    }));

    assert_eq!(outcome.is_err(), unwinds, "only the owner's own panic gets out");
    assert!(home.is_actor_terminated(&watcher));
    home.terminate();
    other.terminate();
  }
}

/// Records the debug lines of the bus. It lives in `other`, so it outlasts `home`.
fn bus_lines(home: &ActorSystem, other: &mut ActorSystem) -> mpsc::Receiver<String> {
  let (lines_to, lines) = mpsc::channel();
  let listener = other.function_ref("lines", move |_: Option<&ActorRef>, message: Message| {
    let line = message.downcast_ref::<Debug>().and_then(LogEvent::message);
    if let Some(line) = line.filter(|line| line.ends_with("ForeignSubscriber.Bus")) {
      drop(lines_to.send(line.to_string()));
    }
  });
  assert!(home.event_stream().subscribe(Some(listener), EventClass::of::<Debug>()));
  lines
}

/// #2830: the end of its system stops the watcher of the bus. Pekko's bus then
/// tells a stopped unsubscriber (v2.0.0 event/EventBus.scala:419-430): the call
/// answers `true`, the pair stays, and nobody claims to watch the subscriber.
#[test]
fn a_bus_with_a_stopped_watcher_claims_no_watch_in_another_system() {
  let mut home = ActorSystem::new("EndedBusHome", Arc::new(ChannelBoundary::new()));
  let mut other = ActorSystem::new("EndedBusSubscriber", Arc::new(ChannelBoundary::new()));
  let before = other.function_ref("before", |_, _| {});
  let after = other.function_ref("after", |_, _| {});
  let (mut bus, classifier) = dead_letters_bus(&home);
  let lines = bus_lines(&home, &mut other);
  assert!(bus.subscribe(before.clone(), classifier.clone()));
  assert_eq!(lines.try_iter().count(), 1, "the first subscriber is registered");
  home.terminate_and_run();
  assert!(home.is_actor_terminated(bus.foreign_watcher.as_ref().expect("the bus watches the subscriber")));

  assert!(bus.subscribe(after.clone(), classifier.clone()));

  assert!(!bus.mappings.get().watches(&after), "nobody watches the new subscriber");
  assert_eq!(bus.mappings.get().subscribers_of(&classifier).len(), 2);
  assert!(bus.unsubscribe(&after, &classifier));
  assert!(bus.unsubscribe(&before, &classifier));
  assert!(!bus.mappings.get().watches(&before), "the bus keeps no subscriber that has left");
  assert_eq!(lines.try_iter().next(), None, "nobody handles these messages");
  drop(bus);
  other.terminate();
}

/// #2830: a listener that fails at the end of a subscriber is a failure of the
/// system of the bus, whichever system the subscriber lives in. That system
/// reports it once, and the subscriber stops as usual.
#[test]
fn a_failing_listener_of_the_bus_does_not_fail_the_stop_of_a_subscriber() {
  for is_foreign in [false, true] {
    let mut home = ActorSystem::new("FailingListenerHome", Arc::new(ChannelBoundary::new()));
    let mut other = ActorSystem::new("FailingListenerOther", Arc::new(ChannelBoundary::new()));
    let (mut bus, classifier) = dead_letters_bus(&home);
    let failing = home.function_ref("failing", |_: Option<&ActorRef>, message: Message| {
      let line = message.downcast_ref::<Debug>().and_then(LogEvent::message).unwrap_or_default();
      assert!(!line.contains("has terminated"), "the listener fails");
    });
    assert!(home.event_stream().subscribe(Some(failing), EventClass::of::<Debug>()));
    let [home_failures, other_failures] = [&mut home, &mut other].map(|system| {
      let (to, failures) = mpsc::channel();
      let listener = system.function_ref("failures", move |_: Option<&ActorRef>, message: Message| {
        if message.is::<Error>() {
          match to.send(()) {
            | Ok(()) | Err(_) => {},
          }
        }
      });
      assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
      failures
    });
    let subscriber_home = if is_foreign { &mut other } else { &mut home };
    let subscriber = subscriber_home.function_ref("subscriber", |_, _| {});
    let (ends_to, ends) = mpsc::channel();
    let watcher = subscriber_home.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
      if message.is::<Terminated>() {
        match ends_to.send(()) {
          | Ok(()) | Err(_) => {},
        }
      }
    });
    assert!(bus.subscribe(subscriber.clone(), classifier));
    subscriber_home.watch(&watcher, &subscriber);

    let outcome = panic::catch_unwind(AssertUnwindSafe(|| subscriber_home.stop(&subscriber)));

    assert!(outcome.is_ok(), "the panic does not reach the caller of stop");
    assert!(subscriber_home.is_actor_terminated(&subscriber));
    assert_eq!(ends.try_iter().count(), 1, "the other watchers hear of the end");
    assert_eq!(home_failures.try_iter().count(), 1, "the system of the bus reports the failure");
    assert_eq!(other_failures.try_iter().count(), 0, "the other system does not");
    drop(bus);
    home.terminate();
    other.terminate();
  }
}
