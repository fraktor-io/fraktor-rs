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

//! Port of Pekko's `ActorRefResolverSpec`.

// Ported from Pekko v2.0.0,
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ActorRefResolverSpec.scala.

use std::{
  panic::{self, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRefResolver, actor_system::ActorSystem, adapter::classic::ClassicActorRefOps, behavior::Behaviors,
};

// ActorRefResolverSpec: "not allow serialization of ref originating from other system"
#[test]
fn actor_ref_resolver_should_not_allow_serialization_of_ref_originating_from_other_system() {
  let system1 = ActorSystem::new(Behaviors::empty::<String>(), "sys1", Arc::new(ChannelBoundary::new()));
  let system2 = ActorSystem::new(Behaviors::empty::<String>(), "sys2", Arc::new(ChannelBoundary::new()));

  let ref1 = system1.system_actor_of(Behaviors::empty::<String>(), "ref1").expect("ref1 starts");
  let serialized = ActorRefResolver::get(&system1).to_serialization_format(&ref1);
  assert!(
    serialized.starts_with("fraktor://sys1/"),
    "expected serialized ref to start with fraktor://sys1/, got {serialized}"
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
    min_ref1_serialized.starts_with("fraktor://sys2/"),
    "expected MinimalActorRef serialized by sys2 to start with fraktor://sys2/, got {min_ref1_serialized}"
  );

  drop(system1.terminate());
  drop(system2.terminate());
}

#[test]
fn actor_ref_resolver_resolves_a_uid_fragment_written_in_bmp_decimal_digits() {
  let system = ActorSystem::new(Behaviors::empty::<String>(), "sys1", Arc::new(ChannelBoundary::new()));
  let reference = system.system_actor_of(Behaviors::empty::<String>(), "ref1").expect("ref1 starts");
  let resolver = ActorRefResolver::get(&system);
  let serialized = resolver.to_serialization_format(&reference);
  let (path, uid) = serialized.split_once('#').expect("a live ref carries a uid fragment");
  let fullwidth_uid: String = uid
    .chars()
    .map(|ch| match ch.to_digit(10) {
      | Some(digit) => char::from_u32(0xFF10 + digit).expect("fullwidth digit"),
      | None => ch,
    })
    .collect();
  assert_ne!(fullwidth_uid, uid);

  let resolved = resolver.resolve_actor_ref::<String>(&format!("{path}#{fullwidth_uid}"));

  assert_eq!(resolved, reference);
  drop(system.terminate());
}

// ActorRefProvider.scala:650-663: a path whose actor is gone, or was never there, stands for itself.
#[test]
fn a_reference_with_the_uid_of_another_incarnation_keeps_its_path() {
  let system = ActorSystem::new(Behaviors::empty::<String>(), "sys1", Arc::new(ChannelBoundary::new()));
  let reference = system.system_actor_of(Behaviors::empty::<String>(), "ref1").expect("ref1 starts");
  let resolver = ActorRefResolver::get(&system);
  let stale = format!("fraktor://sys1/system/ref1#{}", reference.uid().wrapping_add(1).max(1));

  let resolved = resolver.resolve_actor_ref::<String>(&stale);
  assert_ne!(resolved, reference);
  assert_eq!(resolver.to_serialization_format(&resolved), stale);

  drop(system.terminate());
}
