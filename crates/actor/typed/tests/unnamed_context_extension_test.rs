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

use std::{
  any::Any,
  cell::Cell,
  collections::VecDeque,
  convert::Infallible,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, LazyLock, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{actor::extension::ExtensionError, executor::ShardBoundary, message::Envelope};
use fraktor_actor_port::{define_execution_host, CompletionSignal, ExecutionHost, PanicPayload};
use fraktor_actor_typed::{
  actor_system::ActorSystem,
  behavior::Behaviors,
  extension::{Extension, ExtensionId},
};

const CREATOR: usize = 1;
const FOLLOWER: usize = 2;

thread_local! {
  static CONTEXT: Cell<usize> = const { Cell::new(CREATOR) };
}

/// A signal for a wait that must not begin.
struct Unwanted;

impl CompletionSignal for Unwanted {
  fn notify(&self) {}

  fn wait(&self) {
    panic!("the follower waits for a creation that may be its own");
  }
}

struct Host(AtomicU64);

impl ExecutionHost for Host {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: Box<dyn Any + Send>) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(CONTEXT.get())
  }

  fn new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>> {
    Some(Box::new(Unwanted))
  }

  fn random_u64(&self) -> u64 {
    self.0.fetch_add(1, Ordering::Relaxed)
  }
}

static HOST: Host = Host(AtomicU64::new(0));

define_execution_host!(HOST);

#[derive(Default)]
struct Boundary(Mutex<VecDeque<Envelope>>);

impl ShardBoundary for Boundary {
  fn post(&self, envelope: Envelope) {
    self.0.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.lock().unwrap().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.0.lock().unwrap().is_empty()
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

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
