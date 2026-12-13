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
//   actor-tests/src/test/java/org/apache/pekko/actor/ActorSelectionTest.java

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct JavaApiTestActor;

impl Actor for JavaApiTestActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    context.tell(&sender, "got it!");
    Ok(())
  }
}

// "testResolveOne" (lines 34-44)
#[test]
fn test_resolve_one() {
  let mut spec = FraktorSpec::new("ActorSelectionTest");
  let actor_ref = spec.system_mut().actor_of_named(Props::new(|| JavaApiTestActor), "ref1").expect("spawn ref1");
  let selection = spec.system().actor_selection_from_string("user/ref1");
  let timeout = Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));

  let resolved_ref = selection
    .resolve_one(timeout)
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(3)))
    .expect("resolveOne completes with the target actor");
  assert_eq!(actor_ref, resolved_ref);

  spec.terminate();
}
