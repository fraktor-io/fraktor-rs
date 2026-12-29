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
//   testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpecSpec.scala
//
// Cases (original line numbers):
//   - "warn about unhandled messages" (L35-44): ported.
//   - "terminate all actors" (L46-60): ported.
//   - "stop correctly when sending PoisonPill to rootGuardian" (L62-71): ported.
//   - "enqueue unread messages from testActor to deadLetters" (L73-112): ported.
//
// Original test names are kept as comments next to each ported case.

use core::time::Duration;
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::{ReceiveWhile, TestLatch, TestProbe};

/// Ensures a `FraktorSpec` shuts down even when an assertion panics,
/// mirroring the `try { ... } finally { TestKit.shutdownActorSystem(system) }`
/// blocks of the upstream spec.
struct OwnedSpec {
  spec: FraktorSpec,
}

impl OwnedSpec {
  fn new(spec: FraktorSpec) -> Self {
    Self { spec }
  }
}

impl Drop for OwnedSpec {
  fn drop(&mut self) {
    self.spec.terminate();
  }
}

struct DavyJones {
  locker: Arc<Mutex<Vec<DeadLetter>>>,
}

impl Actor for DavyJones {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(dead_letter) = message.downcast_ref::<DeadLetter>() {
      self.locker.lock().unwrap().push(dead_letter.clone());
    } else if message.downcast_ref::<&str>().is_some_and(|text| *text == "Die!") {
      context.sender().tell("finally gone", context.self_ref());
      context.stop(&context.self_ref());
    }
    Ok(())
  }
}

// "warn about unhandled messages"
#[test]
fn warn_about_unhandled_messages() {
  let mut owned = OwnedSpec::new(FraktorSpec::new("PekkoSpec0"));
  let actor = owned.spec.system_mut().actor_of(Props::empty());
  let filter = EventFilter::warning().start("unhandled message").with_occurrences(1);

  owned.spec.intercept(&filter, |spec| {
    actor.tell(42_i32, spec.system().dead_letters());
  });
}

// "terminate all actors"
#[test]
fn terminate_all_actors() {
  let setup = ActorSystemSetup::empty()
    .and(DebugSettings::defaults().with_lifecycle(true).with_event_stream(true))
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Debug).with_stdout_log_level(LogLevel::Debug));
  let mut owned = OwnedSpec::new(FraktorSpec::with_setup("PekkoSpec1", setup));
  let named = owned.spec.system_mut().actor_of_named(Props::empty(), "name").expect("child name is valid");
  let refs = [owned.spec.test_actor(), named];
  let weak_system = owned.spec.system().downgrade();

  for reference in &refs {
    assert!(!weak_system.is_actor_terminated(reference));
  }

  owned.spec.terminate();
  owned
    .spec
    .await_cond(|| refs.iter().all(|reference| weak_system.is_actor_terminated(reference)), Duration::from_secs(2));
}

// "stop correctly when sending PoisonPill to rootGuardian"
#[test]
fn stop_correctly_when_sending_poison_pill_to_root_guardian() {
  let owned = OwnedSpec::new(FraktorSpec::new("PekkoSpec2"));
  let latch = TestLatch::new(1, owned.spec.test_kit_settings());
  let latch_callback = latch.clone();
  owned.spec.system().register_on_termination(move || latch_callback.count_down()).expect("system is running");

  owned.spec.system().actor_selection_from_string("/").tell(PoisonPill, owned.spec.system().dead_letters());

  latch.ready(owned.spec.system(), Duration::from_secs(2));
}

// "enqueue unread messages from testActor to deadLetters"
#[test]
fn enqueue_unread_messages_from_test_actor_to_dead_letters() {
  let mut owned = OwnedSpec::new(FraktorSpec::new("PekkoSpec3"));
  let mut other = OwnedSpec::new(FraktorSpec::new("PekkoSpec3"));

  let locker = Arc::new(Mutex::new(Vec::new()));
  let timeout_duration =
    owned.spec.test_kit_settings().dilated(owned.spec.test_kit_settings().default_timeout().duration());
  let timeout = Timeout::new(timeout_duration);

  let locker_for_actor = Arc::clone(&locker);
  let davy_jones = other
    .spec
    .system_mut()
    .actor_of_named(Props::new(move || DavyJones { locker: Arc::clone(&locker_for_actor) }), "davyJones")
    .expect("child name is valid");

  owned.spec.system().event_stream().subscribe(Some(davy_jones.clone()), EventClass::of::<DeadLetter>());

  let settings = owned.spec.test_kit_settings();
  let mut probe = TestProbe::with_settings(owned.spec.system_mut(), settings);
  let probe_ref = probe.ref_handle();
  probe_ref.tell(42_i32, davy_jones.clone());
  // Ensure the message is received into the test actor's private queue before
  // shutting the system down, as in the upstream spec.
  let mut observed_queued = false;
  let matched = probe.receive_while(ReceiveWhile::new().max(Duration::from_secs(1)), |msg| {
    if msg.downcast_ref::<i32>() == Some(&42_i32) {
      observed_queued = true;
    }
    Option::<()>::None
  });
  assert!(matched.is_empty());
  assert!(observed_queued, "expected 42 to reach the probe's private queue before shutdown");

  let latch = TestLatch::new(1, owned.spec.test_kit_settings());
  let latch_callback = latch.clone();
  owned.spec.system().register_on_termination(move || latch_callback.count_down()).expect("system is running");
  owned.spec.terminate();
  latch.ready(owned.spec.system(), Duration::from_secs(2));

  let reply = davy_jones.ask_with_timeout("Die!", timeout).await_result(timeout_duration);
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"finally gone"));

  let recorded = locker.lock().unwrap();
  assert!(
    recorded.iter().any(|letter| {
      letter.message().downcast_ref::<i32>() == Some(&42_i32)
        && letter.sender() == &davy_jones
        && letter.recipient() == &probe_ref
    }),
    "expected DeadLetter(42, davyJones, probe.ref) in locker, got {} entries",
    recorded.len()
  );
}
