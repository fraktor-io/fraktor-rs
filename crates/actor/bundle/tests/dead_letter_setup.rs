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

use core::num::NonZeroU32;
use core::time::Duration;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Info, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings},
  Dropped, Terminated, UnhandledMessage,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestKit;

fn dead_letter_logs(limit: DeadLetterLogLimit, messages: i32) -> Vec<String> {
  let setup = ActorSystemSetup::empty().and(DeadLetterSettings::new(limit, None));
  let mut system = ActorSystem::with_setup("ConfiguredListener", Arc::new(ChannelBoundary::new()), setup);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let logs = seen.clone();
  let probe = system.function_ref("info", move |_: Option<&ActorRef>, message: Message| {
    logs
      .lock()
      .unwrap()
      .push(message.downcast_ref::<Info>().unwrap().message().expect("the event carries a message").to_string());
  });
  system.event_stream().subscribe(Some(probe), EventClass::of::<Info>());
  let actor = system.actor_of(echo_actor_props());
  system.stop(&actor);
  system.run_until_idle();
  for i in 0..messages {
    actor.tell(i, system.dead_letters());
  }
  system.run_until_idle();
  let recorded = seen.lock().unwrap().clone();
  recorded
}

#[test]
fn off_in_setup_disables_the_default_listener() {
  assert!(dead_letter_logs(DeadLetterLogLimit::Off, 1).is_empty());
}

#[test]
fn off_in_setup_leaves_the_listener_paths_unregistered() {
  let setup = ActorSystemSetup::empty().and(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  let system = ActorSystem::with_setup("NoListener", Arc::new(ChannelBoundary::new()), setup);
  for uri in ["fraktor://NoListener/system/deadLetterListener", "fraktor://NoListener/system/DeadLetterListener"] {
    let path = ActorPath::from_string(uri).unwrap();
    assert_ne!(system.resolve_actor_ref(&path), system.resolve_actor_ref(&path), "{uri} must be unregistered");
  }
}

#[test]
fn explicitly_started_off_listener_is_registered_without_subscriptions() {
  let mut system = ActorSystem::new("ExplicitOffListener", Arc::new(ChannelBoundary::new()));
  let listener = system.start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  let path = listener.path();
  assert_eq!(system.resolve_actor_ref(&path), listener);
  assert_eq!(system.resolve_actor_ref(&path), listener);

  let stream = system.event_stream();
  for class in [EventClass::of::<DeadLetter>(), EventClass::of::<Dropped>(), EventClass::of::<UnhandledMessage>()] {
    assert!(!stream.unsubscribe(Some(listener.clone()), class), "the Off listener subscribed to {class}");
  }
}

#[test]
fn count_in_setup_stops_logging_after_two_dead_letters() {
  let logs = dead_letter_logs(DeadLetterLogLimit::Count(NonZeroU32::new(2).unwrap()), 3);
  assert_eq!(logs.len(), 2);
  assert!(logs[0].contains("[1] dead letters encountered. "));
  assert!(logs[1].contains("[2] dead letters encountered, no more dead letters will be logged. "));
}

// Fraktor exposes listener replacement. Pekko v2.0.0's
// DeadLetterListener.receiveWithMaxCountLogging defines the stop target as self.
struct ListenerRestart {
  kit: TestKit,
  settings: DeadLetterSettings,
  final_logs: Arc<AtomicUsize>,
}

impl ListenerRestart {
  fn new() -> Self {
    let settings = DeadLetterSettings::new(DeadLetterLogLimit::Count(NonZeroU32::MIN), None);
    let setup = ActorSystemSetup::empty().and(settings);
    let mut system = ActorSystem::with_setup("ListenerRestart", Arc::new(ChannelBoundary::new()), setup);
    let final_logs = Arc::new(AtomicUsize::new(0));
    let logs = final_logs.clone();
    let probe = system.function_ref("info", move |_: Option<&ActorRef>, message: Message| {
      if message
        .downcast_ref::<Info>()
        .unwrap()
        .message()
        .is_some_and(|text| text.contains("[1] dead letters encountered, no more dead letters will be logged"))
      {
        logs.fetch_add(1, Ordering::SeqCst);
      }
    });
    system.event_stream().subscribe(Some(probe), EventClass::of::<Info>());
    Self { kit: TestKit::new(system), settings, final_logs }
  }

  fn start_listener(&mut self) -> ActorRef {
    self.kit.system_mut().start_dead_letter_listener(self.settings)
  }

  #[track_caller]
  fn reach_limit(&mut self) {
    let before = self.final_logs.load(Ordering::SeqCst);
    self.kit.system().dead_letters().tell("lost", self.kit.test_actor());
    // The listener is a mailbox actor now, so its counting and the final
    // log run when the system is driven, not on the telling stack.
    self.kit.system_mut().run_until_idle();
    let delta = self.final_logs.load(Ordering::SeqCst) - before;
    assert_eq!(delta, 1, "expected one final dead-letter log, observed {delta}");
  }

  /// Triggers the limit but leaves the listener's own `Terminate` queued,
  /// so a replacement can be installed before the old listener finishes.
  #[track_caller]
  fn reach_limit_without_driving(&mut self) {
    let before = self.final_logs.load(Ordering::SeqCst);
    self.kit.system().dead_letters().tell("lost", self.kit.test_actor());
    // One message step runs the listener's mailbox and its final log; the
    // `Terminate` it asks for waits for `run_until_idle`.
    self.kit.system_mut().run_one();
    let delta = self.final_logs.load(Ordering::SeqCst) - before;
    assert_eq!(delta, 1, "expected one final dead-letter log, observed {delta}");
  }
}

#[test]
fn pending_stop_preserves_replacement() {
  let mut test = ListenerRestart::new();
  test.start_listener();
  // Drain the unsubscriber's `Register` for the new listener before triggering
  // the limit so `run_one()` steps the listener's own delivery.
  test.kit.system_mut().run_until_idle();
  // Reach the limit but leave the stop pending, so the replacement is
  // installed while the old listener's `Terminate` still waits: the stop
  // must not clear the new listener when it finishes.
  test.reach_limit_without_driving();
  test.start_listener();
  test.kit.system_mut().run_until_idle();
  test.reach_limit();
}

#[test]
fn pending_setup_stop_preserves_replacement() {
  let mut test = ListenerRestart::new();
  // The setup listener reaches the limit with its stop still pending, and
  // the explicit listener replaces it before that stop is carried out.
  test.reach_limit_without_driving();
  test.start_listener();
  test.kit.system_mut().run_until_idle();
  test.reach_limit();
}

#[test]
fn replacement_before_limit_terminates_first_listener() {
  let mut test = ListenerRestart::new();
  let first = test.start_listener();
  test.kit.watch(&first);
  let second = test.start_listener();
  test.kit.watch(&second);
  test.kit.system_mut().run_until_idle();
  assert_eq!(test.kit.expect_msg_type::<Terminated>().target(), &first);
  test.kit.expect_no_message(Duration::ZERO);
  test.reach_limit();
}

#[test]
fn delivered_stop_preserves_replacement() {
  let mut test = ListenerRestart::new();
  let first = test.start_listener();
  test.kit.watch(&first);
  test.reach_limit();
  test.kit.system_mut().run_until_idle();
  assert_eq!(test.kit.expect_msg_type::<Terminated>().target(), &first);
  test.start_listener();
  test.kit.system_mut().run_until_idle();
  test.reach_limit();
}
