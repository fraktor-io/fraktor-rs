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

// Ported from Pekko v2.0.0:
//   actor-tests/src/test/scala/org/apache/pekko/actor/LocalActorRefProviderSpec.scala
//
// Differences from the original, recorded as the design of issue #194
// (docs/design/issue-194-specs.md) decides:
// - Case 6 creates from the threads of the default dispatcher through the
//   system's `WeakActorSystem` with `/user` as the parent, because
//   `ActorSystem::actor_of_named` takes the system mutably. The original
//   asks for the set of the outcomes, which two created actors and two
//   refusals also give; the port counts them (#21).
// - Case 1 resolves from the test side, not from inside `receive`: the
//   system's executor sits behind a `RefCell`, so resolving while a
//   delivery borrows it would panic.
// - Case 5 is checked by shape: a stopped cell is removed from the
//   executor's table and dropped, so there is no cell whose `Props`
//   could be read afterwards. The test holds a `Weak` to what the
//   factory captured and checks that it can no longer be upgraded.
// - Case 7 reads the second creation's `Result` from the actor instead
//   of intercepting a thrown exception, because the port's `actor_of`
//   returns the refusal.
// - The name `null` sub-case of case 8 passes `None` as the name, as
//   docs/decisions/scala-java-to-rust-correspondence.md maps `null`
//   (the precedent of docs/goals/g0f-eventbus-and-eventstream.md:22).
//   It is its own test so the other names keep their `&str` calls.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::num::NonZeroUsize;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc;
use std::sync::Arc;
use std::sync::Weak;

use fraktor_actor::adaptor;
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, SupervisorStrategy};
use std::thread;
const SPEC_SYSTEM_NAME: &str = "LocalActorRefProviderSpec";

fn sender(spec: &FraktorSpec) -> ActorRef {
  spec.system().dead_letters()
}

struct ChildMaker {
  child_name: String,
  reply_to: ActorRef,
}

impl Actor for ChildMaker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"make") {
      let child = context.actor_of(Props::empty(), &self.child_name).expect("the child is created");
      let reply_to = self.reply_to.clone();
      reply_to.tell(child, context.self_ref());
    };
    Ok(())
  }
}

// Original: "find child actor with URL encoded name"
#[test]
fn finds_a_child_actor_with_a_url_encoded_name() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let probe_ref = probe.ref_handle();
  let name = "pekko%3A%2F%2FClusterSystem%40127.0.0.1%3A7355";
  let maker = spec
    .system_mut()
    .actor_of(Props::new(move || ChildMaker { child_name: name.to_string(), reply_to: probe_ref.clone() }));

  maker.tell("make", sender(&spec));
  let child: ActorRef = probe.expect_msg_type();

  let resolved = spec.system().resolve_actor_ref(&child.path());
  assert_eq!(resolved, child);
  assert!(!spec.system().is_actor_terminated(&resolved));
  assert_eq!(resolved.path().name(), name);
  spec.terminate();
}

fn guardian_reports_unhandled(spec: &mut FraktorSpec, elements: &[&str]) {
  let dead_letters = spec.system().dead_letters();
  let mut path = ActorPath::from_string(&format!("fraktor://{SPEC_SYSTEM_NAME}")).expect("the root path parses");
  for element in elements {
    path = path.with_child(element);
  }
  let message = "hello";
  let filter = EventFilter::warning()
    .with_message(&format!("unhandled message from Actor[{}]: {message}", dead_letters.path()))
    .with_occurrences(1);
  let selection = spec.system().actor_selection(&path);
  let from = dead_letters;
  EventFilter::intercept(&filter, spec.system_mut(), move || {
    selection.tell(message, from);
  });
}

// Original: "not handle messages other than those it will act upon" (root)
#[test]
fn root_guardian_reports_messages_it_does_not_handle_as_unhandled() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  guardian_reports_unhandled(&mut spec, &[]);
  spec.terminate();
}

// Original: "not handle messages other than those it will act upon" (user)
#[test]
fn user_guardian_reports_messages_it_does_not_handle_as_unhandled() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  guardian_reports_unhandled(&mut spec, &["user"]);
  spec.terminate();
}

// Original: "not handle messages other than those it will act upon" (system)
#[test]
fn system_guardian_reports_messages_it_does_not_handle_as_unhandled() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  guardian_reports_unhandled(&mut spec, &["system"]);
  spec.terminate();
}

// Original: "not retain its original Props when terminated"
#[test]
fn does_not_retain_the_original_props_when_terminated() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let captured = Arc::new(AtomicBool::new(true));
  let weak: Weak<AtomicBool> = Arc::downgrade(&captured);
  let in_factory = captured.clone();
  let child = spec.system_mut().actor_of(Props::new(move || {
    let _held = in_factory.clone();
    struct HoldingActor {
      _held: Arc<AtomicBool>,
    }
    impl Actor for HoldingActor {
      fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
        Ok(())
      }
    }
    HoldingActor { _held }
  }));
  // The factory has run and the actor holds the value.
  assert!(weak.upgrade().is_some());
  drop(captured);

  spec.system_mut().stop(&child);
  // The port of `awaitAssert`: drive the system until the value is
  // released, within the same three seconds the original allows.
  let mut released = false;
  for _ in 0..300 {
    spec.system_mut().run_until_idle();
    if weak.upgrade().is_none() {
      released = true;
      break;
    }
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  }
  assert!(released, "the stopped actor still holds its original Props' value");
  spec.terminate();
}

/// The default dispatcher of the original's configuration, a pool of 16
/// threads (`LocalActorRefProviderSpec.scala:33-38`).
fn sixteen_threads() -> ActorSystemSetup {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(16).expect("sixteen threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  ActorSystemSetup::empty().with_setup(adaptor::std_dispatcher_prerequisites()).with_setup(dispatchers)
}

// Original: "only create one instance of an actor with a specific address in
// a concurrent environment"
#[test]
fn creates_only_one_instance_with_a_specific_address_in_a_concurrent_environment() {
  let mut spec = FraktorSpec::with_setup(SPEC_SYSTEM_NAME, sixteen_threads());
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let (system, user) = (spec.system().downgrade(), spec.system().guardian());
  for i in 0..100 {
    let address = format!("new-actor{i}");
    let (outcome, outcomes) = mpsc::channel();
    for _ in 0..4 {
      let (system, user, address, outcome) = (system.clone(), user.clone(), address.clone(), outcome.clone());
      spec
        .system()
        .execution_context()
        .execute(Box::new(move || {
          let strategy = SupervisorStrategy::default_strategy();
          outcome.send(system.try_spawn_child(&user, Props::empty(), Some(&address), strategy)).unwrap();
        }))
        .expect("the executor takes the task");
    }

    let actors: Vec<_> = (0..4).map(|_| outcomes.recv_timeout(limit).expect("a creation ends in time")).collect();

    let created = actors.iter().filter(|actor| actor.is_ok()).count();
    let refused = actors.iter().filter(|actor| matches!(actor, Err(ActorCreationError::InvalidName(_)))).count();
    assert_eq!((created, refused), (1, 3), "{address}: {actors:?}");
  }
  spec.terminate();
}

struct DuplicateMaker {
  reply_to: ActorRef,
}

impl Actor for DuplicateMaker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"go") {
      let first = context.actor_of(Props::empty(), "duplicate");
      let second = context.actor_of(Props::empty(), "duplicate");
      let reply_to = self.reply_to.clone();
      let report = match (first, second) {
        | (Ok(child), Err(error)) => format!("one|{}|{}", child.path(), error),
        | (Ok(_), Ok(_)) => "two".to_string(),
        | (Err(error), _) => format!("first-failed:{error}"),
      };
      reply_to.tell(report, context.self_ref());
    };
    Ok(())
  }
}

// Original: "only create one instance of an actor from within the same
// message invocation"
#[test]
fn creates_only_one_instance_from_within_the_same_message_invocation() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let probe_ref = probe.ref_handle();
  let maker = spec.system_mut().actor_of(Props::new(move || DuplicateMaker { reply_to: probe_ref.clone() }));

  maker.tell("go", sender(&spec));
  let report: String = probe.expect_msg_type();
  assert!(report.starts_with("one|"), "unexpected report: {report}");
  assert!(report.contains("actor name [duplicate] is not unique!"), "unexpected report: {report}");

  // Only one child remains: resolving its path returns the first child.
  let child_path_text = report.split('|').nth(1).expect("the report carries the child path").to_string();
  let child_path = ActorPath::from_string(&child_path_text).expect("the child path parses");
  let resolved = spec.system().resolve_actor_ref(&child_path);
  assert_eq!(resolved.path(), child_path);
  assert!(!spec.system().is_actor_terminated(&resolved));
  spec.terminate();
}

// Original: "throw suitable exceptions for malformed actor names"
#[test]
fn rejects_malformed_actor_names_with_suitable_messages() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let system = spec.system_mut();

  let empty = system.actor_of_named(Props::empty(), "").expect_err("an empty name is refused");
  assert!(empty.to_string().contains("actor name must not be empty"), "unexpected message: {empty}");

  // Each entry: the name, and the fragments the single validation
  // message of `ActorPath::validate_path_element` must carry.
  let cases: Vec<(&str, Vec<&str>)> = vec![
    ("$hallo", vec!["illegal character [$] at position: 0", "not start with `$`"]),
    ("$hello", vec!["illegal character [$] at position: 0"]),
    ("a%", vec!["illegal character [%] at position: 1"]),
    ("%3", vec!["illegal character [%] at position: 0"]),
    ("%xx", vec!["illegal character [%] at position: 0"]),
    ("%0G", vec!["illegal character [%] at position: 0"]),
    ("%gg", vec!["illegal character [%] at position: 0"]),
    ("%", vec!["illegal character [%] at position: 0"]),
    ("%1t", vec!["illegal character [%] at position: 0"]),
    ("a?", vec!["illegal character [?] at position: 1"]),
    ("üß", vec!["illegal character [ü] at position: 0", "include only ASCII"]),
  ];
  for (name, fragments) in cases {
    let error = system.actor_of_named(Props::empty(), name).expect_err("a malformed name is refused");
    let text = error.to_string();
    for fragment in fragments {
      assert!(text.contains(fragment), "name {name:?}: message {text:?} does not contain {fragment:?}");
    }
  }

  // A well-formed name is accepted, and taking it twice is refused.
  let created = system.actor_of_named(Props::empty(), "valid-name").expect("a valid name is accepted");
  assert_eq!(created.path().name(), "valid-name");
  let taken = system.actor_of_named(Props::empty(), "valid-name").expect_err("a taken name is refused");
  assert!(taken.to_string().contains("actor name [valid-name] is not unique!"), "unexpected message: {taken}");
  spec.terminate();
}

// Original: "throw suitable exceptions for malformed actor names", the
// `null` name: `system.actorOf(Props.empty, null)` throws
// `InvalidActorNameException` whose message includes "null".
#[test]
fn rejects_a_null_actor_name_with_a_suitable_message() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let error = spec.system_mut().actor_of_named(Props::empty(), None).expect_err("a null name is refused");
  assert!(matches!(error, ActorCreationError::InvalidName(_)), "not an invalid-name refusal: {error:?}");
  assert!(error.to_string().contains("null"), "unexpected message: {error}");
  spec.terminate();
}
