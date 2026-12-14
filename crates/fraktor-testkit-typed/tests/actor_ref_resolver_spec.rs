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

// Ported from Pekko v2.0.0,
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ActorRefResolverSpec.scala.

use std::{
  panic::{self, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed::{
  actor_ref::ActorRefResolver, actor_system::ActorSystem, adapter::ClassicActorRefOps, behavior::Behaviors,
};

// ActorRefResolverSpec: "not allow serialization of ref originating from other system"
#[test]
fn actor_ref_resolver_should_not_allow_serialization_of_ref_originating_from_other_system() {
  let system1 = ActorSystem::new(Behaviors::empty::<String>(), "sys1", Arc::new(ChannelBoundary::new()));
  let system2 = ActorSystem::new(Behaviors::empty::<String>(), "sys2", Arc::new(ChannelBoundary::new()));

  let ref1 = system1.system_actor_of(Behaviors::empty::<String>(), "ref1").expect("ref1 starts");
  let serialized = ActorRefResolver::get(&system1).to_serialization_format(&ref1);
  assert!(
    serialized.starts_with("pekko://sys1/"),
    "expected serialized ref to start with pekko://sys1/, got {serialized}"
  );

  let resolved = ActorRefResolver::get(&system1).resolve_actor_ref::<String>(&serialized);
  assert_eq!(resolved, ref1);

  let wrong_system =
    panic::catch_unwind(AssertUnwindSafe(|| ActorRefResolver::get(&system2).to_serialization_format(&ref1)));
  assert!(wrong_system.is_err(), "serializing a ref from sys1 through sys2 resolver must fail");

  // MinimalActorRef has no cell, so origin-system detection does not apply.
  let min_ref1 = system1.classic().downgrade().function_ref("minRef1", |_, _| {}).to_typed::<String>();
  let min_ref1_serialized = ActorRefResolver::get(&system2).to_serialization_format(&min_ref1);
  assert!(
    min_ref1_serialized.starts_with("pekko://sys2/"),
    "expected MinimalActorRef serialized by sys2 to start with pekko://sys2/, got {min_ref1_serialized}"
  );

  drop(system1.terminate());
  drop(system2.terminate());
}
