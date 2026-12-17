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

//! Per-materialization typed value handle materialized by value-producing sinks (`Future[T]`).

use crate::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  sync::{Arc, LockCell},
};

/// Materialized outcome of a value-producing sink (`Future[T]`).
pub struct SinkValue<T> {
  outcome: Arc<LockCell<Option<Result<T, StreamError>>>>,
}

impl<T> Clone for SinkValue<T> {
  fn clone(&self) -> Self {
    Self { outcome: self.outcome.clone() }
  }
}

impl<T> SinkValue<T> {
  pub(crate) fn new() -> Self {
    Self { outcome: Arc::new(LockCell::new(None)) }
  }

  pub(crate) fn complete(&self, result: Result<T, StreamError>) {
    let mut pending = Some(result);
    self.outcome.with(|slot| {
      if slot.is_none() {
        *slot = pending.take();
      }
    });
    drop(pending);
  }

  pub(crate) fn abort(&self, stage: &str) {
    self.complete(Err(StreamError::from_error(AbruptStageTerminationError::new(stage))));
  }

  /// Returns `true` once a terminal outcome has been recorded.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.outcome.with(|slot| slot.is_some())
  }

  /// Returns a clone of the terminal outcome once the sink has completed or failed.
  #[must_use]
  pub fn value(&self) -> Option<Result<T, StreamError>>
  where
    T: Clone,
  {
    self.outcome.with(|slot| slot.clone())
  }

  /// Takes the terminal outcome once the sink has completed or failed.
  #[must_use]
  pub fn take_value(&self) -> Option<Result<T, StreamError>> {
    self.outcome.with(Option::take)
  }
}
