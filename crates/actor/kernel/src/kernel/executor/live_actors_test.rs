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

//! Unit tests for [`ActorTree`](super::ActorTree), the `/temp` virtual path
//! container (which only an ask under `blocking-api` registers into).

#[cfg(feature = "blocking-api")]
use alloc::{format, string::String, vec::Vec};

#[cfg(feature = "blocking-api")]
use super::ActorTree;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_path::ActorPath;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef};
#[cfg(feature = "blocking-api")]
use crate::kernel::executor::FunctionBoundary;
#[cfg(feature = "blocking-api")]
use crate::kernel::message::Message;
#[cfg(feature = "blocking-api")]
use crate::kernel::sync::{Arc, SpinLockFactory};

#[cfg(feature = "blocking-api")]
impl ActorTree {
  /// How many temporary actors the table under `/temp` holds, reachable or
  /// not.
  fn temp_actor_count(&self) -> usize {
    self.state.with(|state| state.temp_children.len())
  }
}

#[cfg(feature = "blocking-api")]
fn address(name: &str) -> ActorRef {
  let path = ActorPath::from_string(&format!("pekko://LiveActors/temp/{name}")).expect("a valid path");
  next_actor_ref(path, Arc::new(FunctionBoundary::new(Arc::new(|_: &ActorRef, _: Message| {}))))
}

#[cfg(feature = "blocking-api")]
#[test]
fn a_registration_sweeps_the_addresses_no_handle_reaches() {
  let tree = ActorTree::new(&SpinLockFactory);
  for n in 0..200 {
    tree.register_temp_actor(format!("gone${n}"), address(&format!("gone${n}")).downgrade());
  }
  assert!(tree.temp_actor_count() < 200, "the table keeps {} unreachable addresses", tree.temp_actor_count());

  let alive: Vec<ActorRef> = (0..100).map(|n| address(&format!("alive${n}"))).collect();
  for actor in &alive {
    tree.register_temp_actor(String::from(actor.path().name()), actor.downgrade());
  }

  for actor in &alive {
    assert_eq!(tree.temp_actor(actor.path().name()).as_ref(), Some(actor), "a reachable address is kept");
  }
}

#[cfg(feature = "blocking-api")]
#[test]
fn unregister_removes_only_the_matching_temporary_actor_and_clear_empties_all() {
  let tree = ActorTree::new(&SpinLockFactory);
  let first = address("slot");
  let second = address("slot");
  tree.register_temp_actor(String::from("slot"), first.downgrade());
  assert_eq!(tree.temp_actor("slot"), Some(first.clone()));

  tree.unregister_temp_actor("slot", &second.downgrade());
  assert_eq!(tree.temp_actor("slot"), Some(first.clone()), "another actor does not unregister the current one");

  tree.unregister_temp_actor("slot", &first.downgrade());
  assert_eq!(tree.temp_actor("slot"), None);

  tree.register_temp_actor(String::from("slot"), second.downgrade());
  tree.clear();
  assert_eq!(tree.temp_actor("slot"), None);
}
