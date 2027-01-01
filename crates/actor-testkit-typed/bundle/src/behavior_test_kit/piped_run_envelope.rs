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

//! Marker envelope for the runs a piped future's wake hands over.

use std::{
  any::Any,
  sync::{Arc, Mutex, PoisonError},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_typed_kernel::context::PipedAdaptation;

use crate::behavior_test_kit::stubbed::StubbedPipe;

#[cfg(test)]
#[path = "piped_run_envelope_test.rs"]
mod tests;

/// The adaptation a run of a piped future leaves when the future is ready.
pub(crate) type ReadySlot = Arc<Mutex<Option<PipedAdaptation<Box<dyn Any + Send>>>>>;

/// Envelope queued in a `StubbedActorContext`'s self inbox when a piped
/// future is woken, for `BehaviorTestKit::run_one` to poll the future once.
pub(crate) struct PipedRunEnvelope {
  /// Taken when the poll runs.
  run: Option<Box<dyn FnOnce() + Send>>,
  pipe: Arc<StubbedPipe>,
  ready: ReadySlot,
}

impl PipedRunEnvelope {
  /// Creates an envelope for `run`, a poll of `pipe` whose ready result lands in `ready`.
  pub(crate) fn new(run: Box<dyn FnOnce() + Send>, pipe: Arc<StubbedPipe>, ready: ReadySlot) -> Self {
    Self { run: Some(run), pipe, ready }
  }

  /// Polls the future at most once and returns its adaptation when it was
  /// ready. The adaptation belongs to the kit until it is run.
  pub(crate) fn poll(mut self) -> DropOneByOne<Option<PipedAdaptation<Box<dyn Any + Send>>>> {
    if let Some(run) = self.run.take() {
      run();
    }
    DropOneByOne(self.ready.lock().unwrap_or_else(PoisonError::into_inner).take())
  }
}

impl Drop for PipedRunEnvelope {
  fn drop(&mut self) {
    if self.run.is_some() {
      self.pipe.release();
    }
  }
}
