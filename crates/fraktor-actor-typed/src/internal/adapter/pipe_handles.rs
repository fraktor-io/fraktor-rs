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

//! The handles of the futures piped in a system, which its poller actor
//! releases when it stops.

use alloc::vec::Vec;
use core::mem;

use fraktor_actor_port::{execution_host, PanicPayload};
use spin::Mutex;

use crate::context::{PipeHandle, PipedRun};

/// The least number of handles kept before the ones nothing holds are
/// dropped.
const LEAST_PRUNE: usize = 16;

/// Keeps the handles of the futures piped in a system until its poller
/// actor stops, and then hands them to the actor to release.
///
/// The handles whose pollers nothing holds any more are dropped once the
/// number kept doubles, so that the handles kept stay proportional to the
/// futures that may still need a release.
///
/// Runs whose delivery was refused while the poller is shutting down before
/// all registered futures have been released are parked here instead of
/// being dropped on the waker's stack, and dropped outside the lock once
/// every registered future has been released.
pub(crate) struct PipeHandles {
  handles: Vec<PipeHandle>,
  parked: Vec<PipedRun>,
  prune_at: usize,
  closed: bool,
  released: bool,
}

impl PipeHandles {
  /// No handles, open.
  pub(crate) const fn new() -> Self {
    Self { handles: Vec::new(), parked: Vec::new(), prune_at: LEAST_PRUNE, closed: false, released: false }
  }

  /// Keeps `handle`, and returns whether it did: not once the poller actor
  /// has stopped.
  pub(crate) fn keep(&mut self, handle: &PipeHandle) -> bool {
    if self.closed {
      return false;
    }
    if self.handles.len() >= self.prune_at {
      self.handles.retain(PipeHandle::is_held);
      self.prune_at = LEAST_PRUNE.max(self.handles.len() * 2);
    }
    self.handles.push(handle.clone());
    true
  }

  /// Closes the handles as the poller actor stops, and returns the ones
  /// kept for the actor to release.
  pub(crate) fn close(&mut self) -> Vec<PipeHandle> {
    self.closed = true;
    mem::take(&mut self.handles)
  }

  /// Parks `run` while registered futures have not finished releasing, or
  /// returns `Some(run)` once all registered futures are released so the
  /// caller drops it outside the lock without dropping any future on the
  /// waker's stack.
  pub(crate) fn park_or_reject(&mut self, run: PipedRun) -> Option<PipedRun> {
    if self.released {
      Some(run)
    } else {
      self.parked.push(run);
      None
    }
  }

  /// Marks all registered futures as released and returns any runs parked
  /// during shutdown for the caller to drop outside the lock.
  pub(crate) fn finish_release(&mut self) -> Vec<PipedRun> {
    self.released = true;
    mem::take(&mut self.parked)
  }

  /// Drops a panic payload that is not raised, so that a drop of it that
  /// panics does not stop the releases.
  pub(crate) fn discard(payload: PanicPayload) {
    let mut dropping = Some(payload);
    if let Err(dropped) = execution_host().catch(&mut || drop(dropping.take())) {
      mem::forget(dropped);
    }
  }

  /// Closes `handles`, releases every kept future (catching panics so every
  /// future is released), marks release finished, drops any parked runs
  /// outside the lock, and returns the first panic payload if any.
  pub(crate) fn release_all(handles: &Mutex<Self>) -> Option<PanicPayload> {
    let pending = handles.lock().close();
    let host = execution_host();
    let mut first_panic = None;
    for handle in pending {
      let mut releasing = Some(handle);
      let caught = host.catch(&mut || {
        if let Some(handle) = releasing.take() {
          handle.release();
        }
      });
      if let Err(payload) = caught {
        if first_panic.is_none() {
          first_panic = Some(payload);
        } else {
          Self::discard(payload);
        }
      }
    }
    let parked = handles.lock().finish_release();
    drop(parked);
    first_panic
  }
}
