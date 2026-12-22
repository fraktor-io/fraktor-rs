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
//   actor-tests/src/test/java/org/apache/pekko/actor/JavaAPI.java
//   actor-tests/src/test/java/org/apache/pekko/actor/JavaAPITestActor.java
//
// The original suite has nine cases. Six are ported here. The other three are
// Java-specific and recorded as approved exclusions in `ledger/nodes.yaml`:
//   - `mustBeAbleToCreateActorRefFromErasedFactory` (L86-90)
//   - `mustBeAbleToCreateActorWIthBoxedAndUnBoxedConstructorParams` (L102-110)
//   - `mustCompileTupleCreation` (L139-145)
//
// `Props.create(Class, args...)` picks a constructor of
// `ActorWithConstructorParams` by Java overload resolution. Here each
// constructor the original resolves to is a named function, and a Java `null`
// argument is `None`.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

const ANSWER: &str = "got it!";

#[derive(Default)]
struct JavaApiTestActor;

impl JavaApiTestActor {
  fn new() -> Self {
    Self
  }
}

impl Actor for JavaApiTestActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.sender().tell(ANSWER, context.self_ref());
    let _children = context.children();
    Ok(())
  }
}

struct ActorWithConstructorParams {
  a: Option<&'static str>,
  b: Option<&'static str>,
  c: Option<i32>,
  d: i32,
}

impl ActorWithConstructorParams {
  /// `ActorWithConstructorParams(String a, String b, Integer c, int d)`.
  fn with_four(a: Option<&'static str>, b: Option<&'static str>, c: Option<i32>, d: i32) -> Self {
    Self { a, b, c, d }
  }

  /// `ActorWithConstructorParams(String a, Object b)`.
  fn with_two(a: Option<&'static str>, b: Option<&'static str>) -> Self {
    Self { a, b, c: Some(0), d: 0 }
  }

  /// `ActorWithConstructorParams(Object a)`.
  fn with_one(a: Option<&'static str>) -> Self {
    Self { a, b: Some("undefined"), c: Some(0), d: 0 }
  }

  fn reply(&self) -> String {
    let a = self.a.unwrap_or("null");
    let b = self.b.unwrap_or("null");
    let c = self.c.map_or_else(|| "null".to_string(), |v| v.to_string());
    format!("{a}-{b}-{c}-{}", self.d)
  }
}

impl Actor for ActorWithConstructorParams {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.sender().tell(self.reply(), context.self_ref());
    Ok(())
  }
}

fn expect_reply(spec: &mut FraktorSpec, props: Props, expected: &str) {
  let actor = spec.system_mut().actor_of(props);
  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(&actor, "get");
  spec.system_mut().run_until_idle();
  assert_eq!(probe.expect_msg_type::<String>(), expected);
}

// "mustBeAbleToCreateActorRefFromClass"
#[test]
fn must_be_able_to_create_actor_ref_from_class() {
  let mut spec = FraktorSpec::new("JavaAPI");
  // `assertNotNull(ref)` holds by type: `actor_of` returns an `ActorRef`.
  let _ref: ActorRef = spec.system_mut().actor_of(Props::new(JavaApiTestActor::default));
  spec.terminate();
}

// "mustBeAbleToCreateActorRefFromFactory"
#[test]
fn must_be_able_to_create_actor_ref_from_factory() {
  let mut spec = FraktorSpec::new("JavaAPI");
  // `assertNotNull(ref)` holds by type: `actor_of` returns an `ActorRef`.
  let _ref: ActorRef = spec.system_mut().actor_of(Props::new(JavaApiTestActor::new));
  spec.terminate();
}

// "mustBeAbleToCreateActorWIthConstructorParams"
#[test]
fn must_be_able_to_create_actor_with_constructor_params() {
  let mut spec = FraktorSpec::new("JavaAPI");
  let props = Props::new(|| ActorWithConstructorParams::with_four(Some("a"), Some("b"), Some(17), 18));
  expect_reply(&mut spec, props, "a-b-17-18");
  spec.terminate();
}

// "mustBeAbleToCreateActorWIthNullConstructorParams"
#[test]
fn must_be_able_to_create_actor_with_null_constructor_params() {
  let mut spec = FraktorSpec::new("JavaAPI");
  let props = Props::new(|| ActorWithConstructorParams::with_four(Some("a"), None, None, 18));
  expect_reply(&mut spec, props, "a-null-null-18");
  spec.terminate();
}

// "mustBeAbleToCreateActorWIthNullConstructorParams2"
#[test]
fn must_be_able_to_create_actor_with_null_constructor_params_2() {
  let mut spec = FraktorSpec::new("JavaAPI");
  let props = Props::new(|| ActorWithConstructorParams::with_one(None));
  expect_reply(&mut spec, props, "null-undefined-0-0");
  spec.terminate();
}

// "mustBeAbleToCreateActorWIthNullConstructorParams3"
#[test]
fn must_be_able_to_create_actor_with_null_constructor_params_3() {
  let mut spec = FraktorSpec::new("JavaAPI");
  let props = Props::new(|| ActorWithConstructorParams::with_two(Some("a"), None));
  expect_reply(&mut spec, props, "a-null-0-0");
  spec.terminate();
}
