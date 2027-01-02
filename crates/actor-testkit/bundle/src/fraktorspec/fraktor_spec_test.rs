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

//! Unit tests for [`FraktorSpec`](super::FraktorSpec).

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventStream;
use fraktor_actor_kernel::kernel::message::Message;

use super::FraktorSpec;
use crate::event_filter::EventFilter;
use crate::fraktorspec::FraktorSpecHooks;
use crate::test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID};
use crate::test_kit::ReceiveWhile;
use crate::test_kit::TestKit;
use crate::test_kit_extension::TestTimeFactor;

mod dead_letter_warning_subscription_mbt_test;
mod event_filter_intercept_mbt_test;
mod given_function_drop_mbt_test;
mod given_function_drop_test;
mod registry_and_wait_mbt_test;
mod registry_and_wait_test;

use core::fmt;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct RecordingHooks {
  events: Arc<Mutex<Vec<&'static str>>>,
}

impl FraktorSpecHooks for RecordingHooks {
  fn at_startup(&mut self, _test_kit: &mut TestKit) {
    self.events.lock().unwrap().push("at_startup");
  }

  fn before_termination(&mut self, test_kit: &mut TestKit) {
    assert!(!test_kit.system().is_terminated(), "before_termination runs while the system is running");
    self.events.lock().unwrap().push("before_termination");
  }

  fn after_termination(&mut self, test_kit: &mut TestKit) {
    assert!(test_kit.system().is_terminated(), "after_termination runs after the system stopped");
    self.events.lock().unwrap().push("after_termination");
  }
}

#[test]
fn with_hooks_runs_at_startup_once() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let hooks = RecordingHooks { events: Arc::clone(&events) };

  let _spec = FraktorSpec::with_hooks("PekkoSpecSpec", Box::new(hooks));

  assert_eq!(*events.lock().unwrap(), vec!["at_startup"]);
}

#[test]
fn terminate_runs_the_hooks_in_order() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let hooks = RecordingHooks { events: Arc::clone(&events) };
  let mut spec = FraktorSpec::with_hooks("PekkoSpecSpec", Box::new(hooks));

  spec.terminate();

  assert_eq!(*events.lock().unwrap(), vec!["at_startup", "before_termination", "after_termination"]);
}

#[test]
fn a_second_terminate_does_nothing() {
  let events = Arc::new(Mutex::new(Vec::new()));
  let hooks = RecordingHooks { events: Arc::clone(&events) };
  let mut spec = FraktorSpec::with_hooks("PekkoSpecSpec", Box::new(hooks));

  spec.terminate();
  spec.terminate();

  assert_eq!(events.lock().unwrap().len(), 3);
}

#[test]
fn new_creates_a_running_system() {
  let spec = FraktorSpec::new("PekkoSpecSpec");

  assert!(!spec.system().is_terminated());
  assert_eq!(spec.system().name(), "PekkoSpecSpec");
}

#[test]
fn stopping_the_spec_releases_the_registry_even_if_its_listener_ref_survives() {
  let mut spec = FraktorSpec::new("DeadLetterWarningRegistryLifetime");
  let path = spec.system().dead_letters().path().parent().with_child("system").with_child("TestkitDeadLetterListener");
  let listener = spec.system().resolve_actor_ref(&path);
  assert!(!spec.system().is_actor_terminated(&listener));
  let registry = spec.event_registry();
  let weak = Arc::downgrade(&registry);

  spec.terminate();
  assert!(spec.system().is_actor_terminated(&listener));
  drop(registry);
  drop(spec);

  assert!(weak.upgrade().is_none(), "a stopped listener must release the test registry");
  drop(listener);
}

struct PublishOnDrop {
  stream: EventStream,
  dead_letters: ActorRef,
}

impl fmt::Display for PublishOnDrop {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("outer")
  }
}

impl Drop for PublishOnDrop {
  fn drop(&mut self) {
    self.stream.publish(DeadLetter::new("inner", self.dead_letters.clone(), self.dead_letters.clone()));
  }
}

#[test]
fn dropping_a_dead_letter_payload_can_publish_another_letter() {
  let mut spec = FraktorSpec::new("DeadLetterWarningDrop");
  let stream = spec.system().event_stream();
  let dead_letters = spec.system().dead_letters();
  let payload = Message::with_display(PublishOnDrop { stream: stream.clone(), dead_letters: dead_letters.clone() });
  let filters = [
    EventFilter::warning().with_message("received dead letter: outer").with_occurrences(1),
    EventFilter::warning().with_message("received dead letter: inner").with_occurrences(1),
  ];
  spec.filter_events(&filters, |_| {
    stream.publish(DeadLetter::from_message(payload, dead_letters.clone(), dead_letters));
  });
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

// The capability that Pekko's "terminate all actors" (PekkoSpecSpec) uses:
// after the spec shuts its system down, `awaitCond` sees the test actor and
// the actors of the system as terminated.
#[test]
fn await_cond_sees_every_actor_terminated_after_terminate() {
  let mut spec = FraktorSpec::new("PekkoSpecSpec");
  let actor = spec.system_mut().actor_of(Props::new(|| Idle));
  let refs = [spec.test_actor(), actor];
  let system = spec.system().downgrade();
  assert!(refs.iter().all(|reference| !system.is_actor_terminated(reference)));

  spec.terminate();

  spec.await_cond(|| refs.iter().all(|reference| system.is_actor_terminated(reference)), Duration::from_secs(2));
}

#[test]
fn receive_while_reads_the_test_actor_of_the_spec() {
  let mut spec = FraktorSpec::new("PekkoSpecSpec");
  let test_actor = spec.test_actor();
  test_actor.tell(7usize, test_actor.clone());

  let received = spec.receive_while(ReceiveWhile::new().max(Duration::from_millis(200)).messages(1), |message| {
    message.downcast_ref::<usize>().copied()
  });

  assert_eq!(received, vec![7]);
}

#[test]
fn with_setup_merges_calling_thread_dispatcher_into_caller_dispatchers() {
  let dispatchers =
    Dispatchers::new(vec![DispatcherConfig { id: "custom-dispatcher".to_string(), kind: DispatcherKind::ForkJoin }]);
  let setup = ActorSystemSetup::empty().with_setup(dispatchers);
  let mut spec = FraktorSpec::with_setup("MergedDispatchersSpec", setup);

  assert!(spec.system().lookup_dispatcher("custom-dispatcher").is_ok());
  assert!(spec.system().lookup_dispatcher(CALLING_THREAD_DISPATCHER_ID).is_ok());

  let actor_ref = TestActorRef::new(spec.system_mut(), || Idle);
  assert!(!spec.system().is_actor_terminated(&actor_ref.actor_ref()));
  spec.terminate();
}

#[test]
fn filter_events_handles_overflowing_time_factor_without_instant_panic() {
  let mut spec = FraktorSpec::with_time_factor("OverflowTimeFactorSpec", TestTimeFactor::new(f64::MAX));
  let filter = EventFilter::warning().with_message("never-arrives").with_occurrences(1);

  let outcome = catch_unwind(AssertUnwindSafe(|| {
    spec.filter_events(&[filter], |_| {});
  }));
  let panic = outcome.expect_err("unmatched filter must still fail with count mismatch");
  let message = panic.downcast_ref::<String>().map_or("", String::as_str);
  assert!(
    message.contains("expected 1 event(s)") && message.contains("but found 0"),
    "expected filter count mismatch, got: {message:?}"
  );
  spec.terminate();
}
