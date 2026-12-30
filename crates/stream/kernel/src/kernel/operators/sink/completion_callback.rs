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

use fraktor_actor_kernel::kernel::sync::LendCell;

use super::SinkCompletion;
use crate::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  sync::Arc,
};

type CompletionFn = Box<dyn FnOnce(Result<(), StreamError>) + Send>;

/// Who receives the terminal signal.
#[derive(Clone)]
enum CompletionCallbackKind {
  /// A materialized completion, which keeps the first outcome itself.
  Sink(SinkCompletion),
  /// A user callback, which the first terminal signal takes out.
  Once(Arc<LendCell<CompletionFn>>),
}

/// Delivers the first terminal signal to a callback exactly once (`Sink.onComplete`).
#[derive(Clone)]
pub(crate) struct CompletionCallback(CompletionCallbackKind);

impl CompletionCallback {
  pub(crate) fn new(callback: impl FnOnce(Result<(), StreamError>) + Send + 'static) -> Self {
    let boxed: CompletionFn = Box::new(callback);
    Self(CompletionCallbackKind::Once(Arc::new(LendCell::new(boxed))))
  }

  /// Delivers the terminal signal to `completion`.
  pub(crate) const fn from_sink(completion: SinkCompletion) -> Self {
    Self(CompletionCallbackKind::Sink(completion))
  }

  /// Invokes the callback with `outcome` unless an earlier terminal signal already did.
  pub(crate) fn complete(&self, outcome: Result<(), StreamError>) {
    match &self.0 {
      | CompletionCallbackKind::Sink(completion) => completion.complete(outcome),
      | CompletionCallbackKind::Once(slot) => {
        if let Some(callback) = slot.take() {
          if StreamError::catching(|| callback(outcome)).is_err() {
            // The callback runs after the stream finished; its failure has nowhere to go.
          }
        }
      },
    }
  }

  /// Reports abrupt stage termination when the stage stopped before any terminal signal
  /// (`GraphStages.scala:467`, `Sink.scala:583`).
  pub(crate) fn abort(&self, stage: &str) {
    self.complete(Err(StreamError::from_error(AbruptStageTerminationError::new(stage))));
  }
}
