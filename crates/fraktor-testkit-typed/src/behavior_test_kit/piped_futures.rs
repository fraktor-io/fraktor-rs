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

//! The futures piped in a stubbed context.

use std::{
  any::Any,
  mem,
  panic::{self, AssertUnwindSafe},
  thread,
};

use fraktor_actor_typed::context::PipeHandle;

/// Keeps the handles of the futures piped in a stubbed context, and
/// releases the futures when the context is dropped, as a system releases
/// the futures piped in it when it stops, so that a wake after the kit is
/// gone hands nothing over and releases nothing on the stack of the code
/// that wakes.
#[derive(Default)]
pub(crate) struct PipedFutures {
  handles: Vec<PipeHandle>,
}

impl PipedFutures {
  /// Keeps `handle`, dropping the handles whose futures nothing holds.
  pub(crate) fn keep(&mut self, handle: PipeHandle) {
    self.handles.retain(PipeHandle::is_held);
    self.handles.push(handle);
  }
}

impl PipedFutures {
  /// Drops a panic payload that is not raised, so that a drop of it that
  /// panics does not stop the releases; while the thread unwinds, forgets
  /// it, as a panic then would abort.
  fn discard(payload: Box<dyn Any + Send>, unwinding: bool) {
    if unwinding {
      mem::forget(payload);
    } else if let Err(dropped) = panic::catch_unwind(AssertUnwindSafe(move || drop(payload))) {
      mem::forget(dropped);
    }
  }
}

impl Drop for PipedFutures {
  fn drop(&mut self) {
    // A future whose drop panics does not keep the others: each release is
    // caught, and the first panic is raised once all are released, unless
    // the kit is already dropped by a panic.
    let unwinding = thread::panicking();
    let mut first_panic = None;
    for handle in self.handles.drain(..) {
      if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| handle.release())) {
        if first_panic.is_none() {
          first_panic = Some(payload);
        } else {
          Self::discard(payload, unwinding);
        }
      }
    }
    if let Some(payload) = first_panic {
      if unwinding {
        Self::discard(payload, unwinding);
      } else {
        panic::resume_unwind(payload);
      }
    }
  }
}
