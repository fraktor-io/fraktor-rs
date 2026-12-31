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

//! The place of one lease in a provider.

use core::{
  cell::RefCell,
  sync::atomic::{AtomicUsize, Ordering},
};

use fraktor_actor_kernel::kernel::sync::{Arc, LendCell};

use super::LeaseProviderError;
use crate::lease::Lease;

/// No execution context has this id.
const NOBODY: usize = usize::MAX;

enum Content {
  Vacant,
  Made(Arc<dyn Lease>),
  /// The lease could not be made, and a new slot takes the place of this one.
  Retired,
}

/// Makes a lease once. Callers wait while another one makes it.
pub(super) struct Slot {
  content: LendCell<RefCell<Content>>,
  /// The execution context that makes the lease now.
  maker: AtomicUsize,
}

/// Names the maker of a lease until the lease is made, or the maker panics.
struct Making<'a>(&'a AtomicUsize);

impl Drop for Making<'_> {
  fn drop(&mut self) {
    self.0.store(NOBODY, Ordering::Relaxed);
  }
}

impl Slot {
  pub(super) const fn new() -> Self {
    Self { content: LendCell::new(RefCell::new(Content::Vacant)), maker: AtomicUsize::new(NOBODY) }
  }

  /// Returns the lease, which the first caller makes with `create`. Returns `None` when an earlier
  /// caller failed to make it, so that this one needs a new slot. When `create` panics, the slot stays
  /// vacant, and the next caller makes the lease in it.
  ///
  /// `caller` names the execution context that asks. A caller without a name waits, also for itself.
  pub(super) fn get_or_create(
    &self,
    caller: Option<usize>,
    create: impl FnOnce() -> Result<Arc<dyn Lease>, LeaseProviderError>,
  ) -> Option<Result<Arc<dyn Lease>, LeaseProviderError>> {
    let caller = caller.unwrap_or(NOBODY);
    // Only the caller itself writes its own id, so it reads its own write here.
    if caller != NOBODY && self.maker.load(Ordering::Relaxed) == caller {
      return Some(Err(LeaseProviderError::RecursiveLookup));
    }
    let content = self.content.lend().expect("nobody takes the content out");
    match &*content.borrow() {
      | Content::Made(lease) => return Some(Ok(Arc::clone(lease))),
      | Content::Retired => return None,
      | Content::Vacant => {},
    }
    self.maker.store(caller, Ordering::Relaxed);
    let making = Making(&self.maker);
    let created = create();
    drop(making);
    content.replace(created.as_ref().map_or(Content::Retired, |lease| Content::Made(Arc::clone(lease))));
    Some(created)
  }
}
