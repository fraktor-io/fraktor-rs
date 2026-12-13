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

//! Unit tests for [`TempActorRegistration`](super::TempActorRegistration) and
//! the `/temp` table of [`ActorTree`].

use alloc::format;
use alloc::string::String;

use super::TempActorRegistration;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef};
use crate::kernel::executor::{ActorTree, FunctionBoundary, ShardBoundary};
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};

/// A reply address named `name` under `/temp`, with a weak handle on its
/// boundary to see whether anything keeps it alive.
fn address(name: &str) -> (ActorRef, Weak<dyn ShardBoundary>) {
  let path = ActorPath::from_string(&format!("pekko://TempActorRegistration/temp/{name}")).expect("a valid path");
  let boundary: Arc<dyn ShardBoundary> = Arc::new(FunctionBoundary::new(Arc::new(|_: &ActorRef, _: Message| {})));
  let weak = Arc::downgrade(&boundary);
  (next_actor_ref(path, boundary), weak)
}

fn tree() -> Arc<ActorTree> {
  Arc::new(ActorTree::new(&SpinLockFactory))
}

#[test]
fn a_registered_address_is_found_by_its_name_until_it_is_released() {
  let tree = tree();
  let (actor, _) = address("ask$1");

  let registration = TempActorRegistration::register(&tree, String::from("ask$1"), &actor);

  assert_eq!(tree.temp_actor("ask$1"), Some(actor.clone()));
  assert_eq!(tree.temp_actor("ask$2"), None);
  registration.release();
  assert_eq!(tree.temp_actor("ask$1"), None);
}

#[test]
fn the_name_is_matched_as_it_is_without_splitting_a_uid_off() {
  let tree = tree();
  let (actor, _) = address("ask$1");
  let _registration = TempActorRegistration::register(&tree, String::from("ask$1"), &actor);

  assert_eq!(tree.temp_actor(&format!("ask$1#{}", actor.uid())), None);
}

#[test]
fn releasing_leaves_another_address_registered_under_the_same_name() {
  let tree = tree();
  let (first, _) = address("ask$1");
  let (second, _) = address("ask$1");
  let stale = TempActorRegistration::register(&tree, String::from("ask$1"), &first);
  let _current = TempActorRegistration::register(&tree, String::from("ask$1"), &second);

  stale.release();

  assert_eq!(tree.temp_actor("ask$1"), Some(second));
}

#[test]
fn the_table_does_not_keep_a_registered_address_alive() {
  let tree = tree();
  let (actor, boundary) = address("ask$1");
  let _registration = TempActorRegistration::register(&tree, String::from("ask$1"), &actor);

  drop(actor);

  assert!(boundary.upgrade().is_none(), "the table keeps the address's boundary alive");
  assert_eq!(tree.temp_actor("ask$1"), None);
}

#[test]
fn a_release_after_the_system_is_gone_does_nothing() {
  let tree = tree();
  let (actor, _) = address("ask$1");
  let registration = TempActorRegistration::register(&tree, String::from("ask$1"), &actor);

  drop(tree);

  registration.release();
}
