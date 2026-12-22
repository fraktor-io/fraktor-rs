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

// Alternatives for Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
// actor-tests/src/test/java/org/apache/pekko/actor/ActorCreationTest.java
//
// The owner excluded the original's seven cases (2026-12-06): they check
// Java's `Creator`, anonymous classes, abstract classes, `Props.create(Class)`
// and `Props.actorClass()`, which Rust has no counterpart for. The tests here
// keep the promises those cases stand for and are not counted:
//
// - A recipe made from a factory makes an actor of the factory's type, and the
//   system knows the actor by that type (the original's `actorClass()`): the
//   `started` lifecycle debug event carries the actor's type. This covers the
//   lambda, the creator, the creator without a class, the top-level creator
//   and the reproducer of Akka issue 20537 (one creator, many recipes).
// - A factory that borrows the enclosing actor (the original's non-static
//   anonymous creator) and a factory of an actor that cannot be made (the
//   original's abstract class) do not compile: the `compile_fail` examples on
//   `Props::new`.

use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Debug, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const TIMEOUT: Duration = Duration::from_secs(3);

struct TestActor {
  magic_number: u32,
}

impl Actor for TestActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    assert_ne!(self.magic_number, 0);
    Ok(())
  }
}

struct OtherActor;

impl Actor for OtherActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn lifecycle_system() -> (ActorSystem, TestProbe) {
  let setup = ActorSystemSetup::empty().and(DebugSettings::defaults().with_lifecycle(true));
  let mut system = ActorSystem::with_setup("ActorCreationTest", Arc::new(ChannelBoundary::new()), setup);
  let probe = TestProbe::new(&mut system);
  assert!(system.event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  (system, probe)
}

/// Spawns `props` and returns the type the system reports for the actor in
/// its `started` lifecycle event.
fn started_class(system: &mut ActorSystem, probe: &mut TestProbe, props: Props) -> Option<ActorLogClass> {
  let actor = system.actor_of(props);
  let source = actor.path().to_string();
  probe.fish_for_specific_message(TIMEOUT, |message| {
    let event = message.downcast_ref::<Debug>()?;
    (event.log_source() == source && event.message().is_some_and(|text| text.starts_with("started")))
      .then(|| event.actor_log_class())
  })
}

fn make_test_actor() -> TestActor {
  TestActor { magic_number: 17 }
}

// testRightPropsUsingLambda, testRightPropsUsingCreator and
// testPropsUsingCreatorWithoutClass: the original's lambda and anonymous
// creators are one closure in Rust, with or without the actor's context.
#[test]
fn a_recipe_from_a_closure_makes_an_actor_of_the_closure_type() {
  let (mut system, mut probe) = lifecycle_system();
  let expected = Some(ActorLogClass::of::<TestActor>());

  let magic_number = 17;
  let from_closure = Props::new(move || TestActor { magic_number });
  assert_eq!(started_class(&mut system, &mut probe, from_closure), expected);

  let with_context = Props::with_context(move |_context| TestActor { magic_number });
  assert_eq!(started_class(&mut system, &mut probe, with_context), expected);

  let other = started_class(&mut system, &mut probe, Props::new(|| OtherActor));
  assert_eq!(other, Some(ActorLogClass::of::<OtherActor>()), "the reported type follows the factory");
}

// testRightTopLevelNonStaticCreator: a creator declared on its own, outside
// the actor, is a named factory function in Rust.
#[test]
fn a_recipe_from_a_named_factory_makes_an_actor_of_its_type() {
  let (mut system, mut probe) = lifecycle_system();
  let class = started_class(&mut system, &mut probe, Props::new(make_test_actor));
  assert_eq!(class, Some(ActorLogClass::of::<TestActor>()));
}

// testIssue20537Reproducer: one creator makes several recipes, and each makes
// an actor of the creator's type.
#[test]
fn one_factory_makes_several_recipes_of_its_type() {
  let (mut system, mut probe) = lifecycle_system();
  let factory = move || TestActor { magic_number: 1 };
  for _ in 0..5 {
    let class = started_class(&mut system, &mut probe, Props::new(factory));
    assert_eq!(class, Some(ActorLogClass::of::<TestActor>()));
  }
}
