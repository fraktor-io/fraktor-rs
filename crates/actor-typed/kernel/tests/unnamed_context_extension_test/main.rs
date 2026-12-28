// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The typed extension registry on a host that answers `Some(usize::MAX)`, the
//! number that names no context (#2456).
//!
//! A caller waits for an extension that another context creates, but only when
//! the host names both contexts. Otherwise the caller may be the creator, and
//! would wait for itself.

mod host;
mod typed_extension_sentinel_mbt_test;

use std::{
  convert::Infallible,
  sync::{Arc, Mutex},
  thread,
};

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::Behaviors,
  extension::{Extension, ExtensionId},
};
use host::{Boundary, CONTEXT, CREATOR, FOLLOWER};

#[derive(Clone, Copy)]
enum Access {
  Register,
  Lookup,
}

struct Created;

impl Extension for Created {}

/// Lets a thread of the context `follower` ask for the extension while it is created.
struct Contested {
  follower: usize,
  access: Access,
  seen: Arc<Mutex<Option<String>>>,
}

impl ExtensionId for Contested {
  type Ext = Created;

  fn create_extension(&self, system: &ActorSystem<Infallible>) -> Result<Created, ExtensionError> {
    let answer = thread::scope(|scope| {
      let follower = scope.spawn(|| {
        CONTEXT.set(self.follower);
        match self.access {
          | Access::Register => system.register_extension(self),
          | Access::Lookup => system.extension(self),
        }
      });
      follower.join().expect("the follower returns at once")
    });
    *self.seen.lock().unwrap() = answer.err().map(|error| error.to_string());
    Ok(Created)
  }
}

fn follower_is_told_of_the_creation(creator: usize, follower: usize, access: Access) {
  CONTEXT.set(creator);
  let system = ActorSystem::new(Behaviors::empty::<()>(), "unnamed-context", Arc::new(Boundary::default()));
  let seen = Arc::new(Mutex::new(None));
  let id = Contested { follower, access, seen: Arc::clone(&seen) };
  system.register_extension(&id).expect("the creator gets its extension");
  let seen = seen.lock().unwrap().take().expect("the follower gets no extension yet");
  assert!(seen.contains("extension is being created"), "{seen}");
}

#[test]
fn a_registration_by_a_context_named_usize_max_does_not_wait() {
  follower_is_told_of_the_creation(CREATOR, usize::MAX, Access::Register);
}

#[test]
fn a_registration_beside_a_creator_named_usize_max_does_not_wait() {
  follower_is_told_of_the_creation(usize::MAX, FOLLOWER, Access::Register);
}

#[test]
fn a_lookup_by_a_context_named_usize_max_does_not_wait() {
  follower_is_told_of_the_creation(CREATOR, usize::MAX, Access::Lookup);
}

#[test]
fn a_lookup_beside_a_creator_named_usize_max_does_not_wait() {
  follower_is_told_of_the_creation(usize::MAX, FOLLOWER, Access::Lookup);
}
