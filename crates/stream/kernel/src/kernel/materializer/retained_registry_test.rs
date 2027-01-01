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

extern crate fraktor_actor;
extern crate std;

use alloc::boxed::Box;
use core::{
  any::Any,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::panic::{catch_unwind, AssertUnwindSafe};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

use super::{CleanupFn, Migration, RetainedRegistry};
use crate::kernel::{materializer::RetentionHandle, stage_actor::StreamSupervisor, sync::Arc, tests::QueueBoundary};

fn retain_counting(registry: &Arc<RetainedRegistry>, aborted: &Arc<AtomicUsize>, panics: bool) -> Arc<RetentionHandle> {
  let counter = aborted.clone();
  let on_shutdown: CleanupFn = Box::new(move || {
    counter.fetch_add(1, Ordering::AcqRel);
    assert!(!panics, "downstream on_error panicked during shutdown");
  });
  let resource: Arc<dyn Any + Send + Sync> = Arc::new(());
  RetainedRegistry::try_retain(registry, resource, Some(on_shutdown)).unwrap_or_else(|_| panic!("an open registry"))
}

#[test]
fn shutdown_all_aborts_every_boundary_and_returns_when_hooks_panic() {
  let registry = Arc::new(RetainedRegistry::new());
  let aborted = Arc::new(AtomicUsize::new(0));
  retain_counting(&registry, &aborted, true);
  retain_counting(&registry, &aborted, true);
  retain_counting(&registry, &aborted, false);

  let unwound = catch_unwind(AssertUnwindSafe(|| registry.shutdown_all()));

  assert!(unwound.is_ok(), "a hook panic is discarded as Pekko tryAbort discards it");
  assert_eq!(aborted.load(Ordering::Acquire), 3, "every boundary must be aborted");
  assert_eq!(registry.len(), 0);
  assert_eq!(Arc::strong_count(&aborted), 1, "no hook may stay behind");
}

/// A boundary of the user whose destructor panics.
struct Loud(Arc<AtomicUsize>);

impl Drop for Loud {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::AcqRel);
    panic!("the destructor of a boundary")
  }
}

/// Nobody shuts the registry down, so it still owns both boundaries when it goes (#3909).
#[test]
fn a_dropped_registry_releases_every_boundary_without_its_hook() {
  let registry = Arc::new(RetainedRegistry::new());
  let (released, aborted) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
  for _ in 0..2 {
    let counter = aborted.clone();
    let on_shutdown: CleanupFn = Box::new(move || {
      counter.fetch_add(1, Ordering::AcqRel);
    });
    assert!(RetainedRegistry::try_retain(&registry, Arc::new(Loud(released.clone())), Some(on_shutdown)).is_ok());
  }

  drop(registry);

  assert_eq!((released.load(Ordering::Acquire), aborted.load(Ordering::Acquire)), (2, 0));
}

/// The supervisor of a materializer takes over what the materializer retained before it had one (#2840).
#[test]
fn a_supervisor_takes_over_the_boundaries_of_a_registry() {
  let mut system = ActorSystem::new("RetainedRegistryMigration", Arc::new(QueueBoundary::new()));
  let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
  system.run_until_idle();
  let (source, aborted) = (Arc::new(RetainedRegistry::new()), Arc::new(AtomicUsize::new(0)));
  let ended = retain_counting(&source, &aborted, false);
  let _running = retain_counting(&source, &aborted, false);

  assert!(matches!(RetainedRegistry::migrate_into(&source, &supervisor), Migration::Adopted));

  let target = supervisor.retained_registry();
  assert_eq!((source.len(), target.len()), (0, 2));
  let _late = retain_counting(&source, &aborted, false);
  assert_eq!((source.len(), target.len()), (0, 3), "a later boundary belongs to the supervisor as well");
  ended.release();
  assert_eq!((target.len(), aborted.load(Ordering::Acquire)), (2, 0), "the end of a boundary follows it");

  target.shutdown_all();
  assert_eq!((target.len(), aborted.load(Ordering::Acquire)), (0, 2));

  let late = Arc::new(RetainedRegistry::new());
  let _aborted_at_once = retain_counting(&late, &aborted, false);
  assert!(matches!(RetainedRegistry::migrate_into(&late, &supervisor), Migration::Adopted));
  assert_eq!((late.len(), target.len(), aborted.load(Ordering::Acquire)), (0, 0, 3), "the supervisor has shut down");
}
