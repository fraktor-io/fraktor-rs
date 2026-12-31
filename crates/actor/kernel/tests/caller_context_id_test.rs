// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `WeakActorSystem::caller_context_id` with every answer of the execution host and of the boundary.
//!
//! The values come from the contract of `ExecutionHost::context_id`: the host names the caller, or else the boundary of
//! the system does, and `usize::MAX` names nobody.

use std::{
  cell::Cell,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, LazyLock,
  },
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, executor::ShardBoundary};
use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};

thread_local! {
  static HOST_ANSWER: Cell<Option<usize>> = const { Cell::new(None) };
  static BOUNDARY_ANSWER: Cell<Option<usize>> = const { Cell::new(None) };
}

struct Host;

impl ExecutionHost for Host {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    HOST_ANSWER.get()
  }

  fn random_u64(&self) -> u64 {
    static DRAWN: AtomicU64 = AtomicU64::new(0);
    DRAWN.fetch_add(1, Ordering::Relaxed)
  }
}

define_execution_host!(Host);

struct Boundary;

impl ShardBoundary for Boundary {
  fn reentry_context_id(&self) -> Option<usize> {
    BOUNDARY_ANSWER.get()
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

#[test]
fn the_host_names_the_caller_or_else_the_boundary_does() {
  let system = ActorSystem::new("caller-context", Arc::new(Boundary));
  let weak = system.downgrade();
  let name = |host, boundary| {
    HOST_ANSWER.set(host);
    BOUNDARY_ANSWER.set(boundary);
    let name = weak.caller_context_id();
    HOST_ANSWER.set(None);
    BOUNDARY_ANSWER.set(None);
    name
  };
  let nobody = Some(usize::MAX);
  assert_eq!(name(Some(1), Some(2)), Some(1));
  assert_eq!(name(Some(0), Some(2)), Some(0));
  assert_eq!(name(None, Some(2)), Some(2));
  assert_eq!(name(nobody, Some(2)), Some(2));
  assert_eq!(name(None, None), None);
  assert_eq!(name(None, nobody), None);
}

#[test]
fn the_host_alone_names_the_caller_once_the_system_is_gone() {
  let system = ActorSystem::new("caller-context", Arc::new(Boundary));
  let weak = system.downgrade();
  drop(system);
  BOUNDARY_ANSWER.set(Some(2));
  assert_eq!(weak.caller_context_id(), None);
  HOST_ANSWER.set(Some(1));
  assert_eq!(weak.caller_context_id(), Some(1));
}
