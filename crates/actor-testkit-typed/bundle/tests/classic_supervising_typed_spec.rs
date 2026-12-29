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

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/coexistence/ClassicSupervisingTypedSpec.scala`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext as ClassicActorContext, Props as ClassicProps};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::adapter::{
  classic::{ClassicActorContextOps, ClassicActorSystemOps},
  typed::TypedActorRefOps,
  PropsAdapter,
};
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal, SupervisorStrategy};
use fraktor_actor_typed_kernel::props::Props;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit_typed::TestError;

/// `ProbedBehavior.behavior` (`ClassicSupervisingTypedSpec.scala:30-42`).
fn probed_behavior(probe: ClassicActorRef) -> Behavior<&'static str> {
  Behaviors::try_receive_with_signal(
    |_ctx, message: &'static str| match message {
      | "throw" => Err(ActorError::from(TestError::new("oh dear"))),
      | _ => Ok(Behaviors::unhandled()),
    },
    move |_ctx, signal| {
      probe.tell(signal.clone(), probe.no_sender());
      Ok(Behaviors::same())
    },
  )
}

/// `SpawnFromClassic` (`ClassicSupervisingTypedSpec.scala:46`).
struct SpawnFromClassic {
  behavior: Behavior<&'static str>,
  name: &'static str,
}

/// `SpawnAnonFromClassic` (`ClassicSupervisingTypedSpec.scala:47`).
struct SpawnAnonFromClassic {
  behavior: Behavior<&'static str>,
}

/// `TypedSpawnedFromClassicContext` (`ClassicSupervisingTypedSpec.scala:48`).
#[derive(Clone, Debug)]
struct TypedSpawnedFromClassicContext {
  actor_ref: ActorRef<&'static str>,
}

/// `ClassicToTyped` (`ClassicSupervisingTypedSpec.scala:50-58`).
struct ClassicToTyped;

impl Actor for ClassicToTyped {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(spawn) = message.downcast_ref::<SpawnFromClassic>() {
      let child =
        context.spawn(spawn.behavior.clone(), spawn.name, &Props::empty()).expect("classic spawns typed child");
      let sender = context.sender();
      context.tell(&sender, TypedSpawnedFromClassicContext { actor_ref: child });
    } else if let Some(spawn) = message.downcast_ref::<SpawnAnonFromClassic>() {
      let child = context.spawn_anonymous(spawn.behavior.clone(), &Props::empty());
      let sender = context.sender();
      context.tell(&sender, TypedSpawnedFromClassicContext { actor_ref: child });
    }
    Ok(())
  }
}

fn new_spec() -> FraktorSpec {
  FraktorSpec::new("ClassicSupervisingTypedSpec")
}

fn no_message_timeout(spec: &FraktorSpec) -> Duration {
  spec.test_kit_settings().dilated(Duration::from_millis(50))
}

fn single_expect_timeout(spec: &FraktorSpec) -> Duration {
  spec.test_kit_settings().single_expect_default_timeout()
}

// "A classic actor system that spawns typed actors" should "default to stop for supervision"
#[test]
fn default_to_stop_for_supervision() {
  let mut spec = new_spec();
  let mut probe = TestProbe::new(spec.system_mut());
  let under_test =
    spec.system_mut().spawn(probed_behavior(probe.ref_handle()), "a1", &Props::empty()).expect("spawn a1");
  let under_test_classic = under_test.to_classic().expect("adapted typed actor has classic ref");
  spec.test_kit_mut().watch(&under_test_classic);
  under_test.tell("throw");
  assert_eq!(probe.expect_msg_type::<Signal>(), Signal::PostStop);
  let no_msg = no_message_timeout(&spec);
  probe.expect_no_message(no_msg);
  let timeout = single_expect_timeout(&spec);
  let terminated = spec.test_kit_mut().expect_msg_terminated(timeout);
  assert_eq!(terminated.target(), &under_test_classic);
  spec.terminate();
}

// "default to stop for supervision for spawn anonymous"
#[test]
fn default_to_stop_for_supervision_for_spawn_anonymous() {
  let mut spec = new_spec();
  let mut probe = TestProbe::new(spec.system_mut());
  let under_test = spec.system_mut().spawn_anonymous(probed_behavior(probe.ref_handle()), &Props::empty());
  let under_test_classic = under_test.to_classic().expect("adapted typed actor has classic ref");
  spec.test_kit_mut().watch(&under_test_classic);
  under_test.tell("throw");
  assert_eq!(probe.expect_msg_type::<Signal>(), Signal::PostStop);
  let no_msg = no_message_timeout(&spec);
  probe.expect_no_message(no_msg);
  let timeout = single_expect_timeout(&spec);
  let terminated = spec.test_kit_mut().expect_msg_terminated(timeout);
  assert_eq!(terminated.target(), &under_test_classic);
  spec.terminate();
}

// "allows overriding the default"
#[test]
fn allows_overriding_the_default() {
  let mut spec = new_spec();
  let mut probe = TestProbe::new(spec.system_mut());
  let behavior =
    Behaviors::supervise(probed_behavior(probe.ref_handle())).on_failure_any(SupervisorStrategy::restart());
  let under_test = spec.system_mut().spawn(behavior, "a2", &Props::empty()).expect("spawn a2");
  let under_test_classic = under_test.to_classic().expect("adapted typed actor has classic ref");
  spec.test_kit_mut().watch(&under_test_classic);
  under_test.tell("throw");
  assert_eq!(probe.expect_msg_type::<Signal>(), Signal::PreRestart);
  let no_msg = no_message_timeout(&spec);
  probe.expect_no_message(no_msg);
  spec.test_kit_mut().expect_no_message(no_msg);
  spec.terminate();
}

// "default to stop supervision (from context)"
#[test]
fn default_to_stop_supervision_from_context() {
  let mut spec = new_spec();
  let classic = spec.system_mut().actor_of(ClassicProps::new(|| ClassicToTyped));
  let mut probe = TestProbe::new(spec.system_mut());
  let sender = spec.test_actor();
  classic.tell(SpawnFromClassic { behavior: probed_behavior(probe.ref_handle()), name: "a3" }, sender);
  let under_test = spec.expect_msg_type::<TypedSpawnedFromClassicContext>().actor_ref;
  let under_test_classic = under_test.to_classic().expect("adapted typed actor has classic ref");
  spec.test_kit_mut().watch(&under_test_classic);
  under_test.tell("throw");
  assert_eq!(probe.expect_msg_type::<Signal>(), Signal::PostStop);
  let no_msg = no_message_timeout(&spec);
  probe.expect_no_message(no_msg);
  let timeout = single_expect_timeout(&spec);
  let terminated = spec.test_kit_mut().expect_msg_terminated(timeout);
  assert_eq!(terminated.target(), &under_test_classic);
  spec.terminate();
}

// "allow overriding the default (from context)"
#[test]
fn allow_overriding_the_default_from_context() {
  let mut spec = new_spec();
  let classic = spec.system_mut().actor_of(ClassicProps::new(|| ClassicToTyped));
  let mut probe = TestProbe::new(spec.system_mut());
  let behavior =
    Behaviors::supervise(probed_behavior(probe.ref_handle())).on_failure_any(SupervisorStrategy::restart());
  let sender = spec.test_actor();
  classic.tell(SpawnFromClassic { behavior, name: "a4" }, sender);
  let under_test = spec.expect_msg_type::<TypedSpawnedFromClassicContext>().actor_ref;
  let under_test_classic = under_test.to_classic().expect("adapted typed actor has classic ref");
  spec.test_kit_mut().watch(&under_test_classic);
  under_test.tell("throw");
  assert_eq!(probe.expect_msg_type::<Signal>(), Signal::PreRestart);
  let no_msg = no_message_timeout(&spec);
  probe.expect_no_message(no_msg);
  spec.test_kit_mut().expect_no_message(no_msg);
  spec.terminate();
}

// "default to stop supervision for spawn anonymous (from context)"
#[test]
fn default_to_stop_supervision_for_spawn_anonymous_from_context() {
  let mut spec = new_spec();
  let classic = spec.system_mut().actor_of(ClassicProps::new(|| ClassicToTyped));
  let mut probe = TestProbe::new(spec.system_mut());
  let sender = spec.test_actor();
  classic.tell(SpawnAnonFromClassic { behavior: probed_behavior(probe.ref_handle()) }, sender);
  let under_test = spec.expect_msg_type::<TypedSpawnedFromClassicContext>().actor_ref;
  let under_test_classic = under_test.to_classic().expect("adapted typed actor has classic ref");
  spec.test_kit_mut().watch(&under_test_classic);
  under_test.tell("throw");
  assert_eq!(probe.expect_msg_type::<Signal>(), Signal::PostStop);
  let no_msg = no_message_timeout(&spec);
  probe.expect_no_message(no_msg);
  let timeout = single_expect_timeout(&spec);
  let terminated = spec.test_kit_mut().expect_msg_terminated(timeout);
  assert_eq!(terminated.target(), &under_test_classic);
  spec.terminate();
}

// "default to stop for supervision of systemActorOf"
#[test]
fn default_to_stop_for_supervision_of_system_actor_of() {
  let mut spec = new_spec();
  let mut probe = TestProbe::new(spec.system_mut());
  let under_test = spec
    .system()
    .to_typed()
    .expect("the system has a typed view")
    .system_actor_of(probed_behavior(probe.ref_handle()), "s1")
    .expect("system_actor_of s1");
  let under_test_classic = under_test.to_classic().expect("system actor has classic ref");
  spec.test_kit_mut().watch(&under_test_classic);
  under_test.tell("throw");
  assert_eq!(probe.expect_msg_type::<Signal>(), Signal::PostStop);
  let no_msg = no_message_timeout(&spec);
  probe.expect_no_message(no_msg);
  let timeout = single_expect_timeout(&spec);
  let terminated = spec.test_kit_mut().expect_msg_terminated(timeout);
  assert_eq!(terminated.target(), &under_test_classic);
  spec.terminate();
}

// "default to stop for PropsAdapter"
#[test]
fn default_to_stop_for_props_adapter() {
  let mut spec = new_spec();
  let mut probe = TestProbe::new(spec.system_mut());
  let under_test =
    spec.system_mut().actor_of(PropsAdapter::props(probed_behavior(probe.ref_handle()), &Props::empty()));
  spec.test_kit_mut().watch(&under_test);
  under_test.tell("throw", under_test.no_sender());
  assert_eq!(probe.expect_msg_type::<Signal>(), Signal::PostStop);
  let no_msg = no_message_timeout(&spec);
  probe.expect_no_message(no_msg);
  let timeout = single_expect_timeout(&spec);
  let terminated = spec.test_kit_mut().expect_msg_terminated(timeout);
  assert_eq!(terminated.target(), &under_test);
  spec.terminate();
}
