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

//! One-shot completion callback shared by a sink's handler and its `postStop` hook.

use alloc::boxed::Box;

use crate::kernel::{
  error::{AbruptTerminationError, StreamError},
  sync::{Arc, LockCell},
};

type CompletionFn = Box<dyn FnOnce(Result<(), StreamError>) + Send>;

/// Delivers the first terminal signal to a callback exactly once (`Sink.onComplete`).
#[derive(Clone)]
pub(crate) struct CompletionCallback {
  slot: Arc<LockCell<Option<CompletionFn>>>,
}

impl CompletionCallback {
  pub(crate) fn new(callback: impl FnOnce(Result<(), StreamError>) + Send + 'static) -> Self {
    let boxed: CompletionFn = Box::new(callback);
    Self { slot: Arc::new(LockCell::new(Some(boxed))) }
  }

  /// Invokes the callback with `outcome` unless an earlier terminal signal already did.
  pub(crate) fn complete(&self, outcome: Result<(), StreamError>) {
    if let Some(callback) = self.slot.with(Option::take) {
      if StreamError::catching(|| callback(outcome)).is_err() {
        // The callback runs after the stream finished; its failure has nowhere to go.
      }
    }
  }

  /// Reports abrupt termination when the stage stopped before any terminal signal.
  pub(crate) fn abort(&self) {
    self.complete(Err(StreamError::from_error(AbruptTerminationError::new(
      "Stream was terminated abruptly before completion",
    ))));
  }
}
