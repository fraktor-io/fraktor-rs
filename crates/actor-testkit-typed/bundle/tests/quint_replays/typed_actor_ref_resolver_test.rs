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

//! The typed resolver on systems whose provider has a host.

use std::panic::{self, AssertUnwindSafe};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_typed_kernel::{actor_ref::ActorRefResolver, behavior::Behaviors};

use crate::hosted_provider::hosted_system;

// ActorRefIgnoreSerializationSpec.scala:61-75, through a provider that resolves as the remote one does.
#[test]
fn the_ignore_reference_keeps_its_path_and_comes_back_in_another_system() {
  let system1 = hosted_system("sys1", "127.0.0.1");
  let system2 = hosted_system("sys2", "127.0.0.2");
  let ignore_path = ClassicActorRef::ignore().path();

  let serialized = ActorRefResolver::get(&system1).to_serialization_format(&system1.ignore_ref::<String>());
  assert_eq!(serialized, ignore_path.to_string());

  let resolved = ActorRefResolver::get(&system2).resolve_actor_ref::<String>(&serialized);
  assert_eq!(resolved.path(), &ignore_path);
  assert_eq!(resolved, system2.ignore_ref::<String>());

  drop(system1.terminate());
  drop(system2.terminate());
}

// ActorRefResolver.scala:62-63: the address is the one of the provider (ActorSystemAdapter.scala:140).
#[test]
fn a_reference_is_written_with_the_address_of_the_provider_and_resolved_from_it() {
  let system = hosted_system("sys1", "127.0.0.1");
  let reference = system.system_actor_of(Behaviors::empty::<String>(), "ref1").expect("ref1 starts");
  let resolver = ActorRefResolver::get(&system);

  let serialized = resolver.to_serialization_format(&reference);
  assert!(serialized.starts_with("fraktor://sys1@127.0.0.1:2552/system/ref1#"), "{serialized}");
  assert_eq!(resolver.resolve_actor_ref::<String>(&serialized), reference);

  drop(system.terminate());
}

// ActorRefResolver.scala:86-92: the provider resolves the text, a path of another host included.
#[test]
fn a_path_of_another_host_is_resolved_by_the_provider() {
  let system = hosted_system("sys1", "127.0.0.1");
  let resolver = ActorRefResolver::get(&system);
  let remote = "fraktor://sys2@127.0.0.2:2552/user/a#7";

  let resolved = resolver.resolve_actor_ref::<String>(remote);
  assert_ne!(resolved.path(), system.dead_letters::<String>().path());
  assert_eq!(resolver.to_serialization_format(&resolved), remote);

  drop(system.terminate());
}

// ActorRefResolver.scala:72-76: the message names the default addresses of both providers.
#[test]
fn the_refusal_of_a_foreign_reference_names_the_addresses_of_the_providers() {
  let system1 = hosted_system("sys1", "127.0.0.1");
  let system2 = hosted_system("sys2", "127.0.0.2");
  let reference = system1.system_actor_of(Behaviors::empty::<String>(), "ref1").expect("ref1 starts");

  let refusal =
    panic::catch_unwind(AssertUnwindSafe(|| ActorRefResolver::get(&system2).to_serialization_format(&reference)))
      .expect_err("a reference of sys1 is refused by sys2");
  let text = refusal.downcast_ref::<String>().expect("a formatted message");
  assert!(text.contains("ActorSystem [fraktor://sys2@127.0.0.2:2552]"), "{text}");
  assert!(text.contains("another ActorSystem [fraktor://sys1@127.0.0.1:2552]"), "{text}");

  drop(system1.terminate());
  drop(system2.terminate());
}
