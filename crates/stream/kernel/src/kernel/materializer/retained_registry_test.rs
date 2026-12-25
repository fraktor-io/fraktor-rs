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

use super::{CleanupFn, RetainedRegistry};
use crate::kernel::sync::Arc;

fn retain_counting(registry: &Arc<RetainedRegistry>, aborted: &Arc<AtomicUsize>, panics: bool) {
  let counter = aborted.clone();
  let on_shutdown: CleanupFn = Box::new(move || {
    counter.fetch_add(1, Ordering::AcqRel);
    assert!(!panics, "downstream on_error panicked during shutdown");
  });
  let resource: Arc<dyn Any + Send + Sync> = Arc::new(());
  assert!(RetainedRegistry::try_retain_with_hooks(registry, resource, Some(on_shutdown), None).is_ok());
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
