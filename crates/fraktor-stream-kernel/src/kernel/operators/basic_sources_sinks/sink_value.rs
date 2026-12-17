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

use core::mem;

use crate::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  sync::{Arc, LockCell},
};

enum ValueSlot<T> {
  Pending,
  Ready(Result<T, StreamError>),
  Taken,
}

/// Materialized outcome of a value-producing sink (`Future[T]`).
pub struct SinkValue<T> {
  outcome: Arc<LockCell<ValueSlot<T>>>,
}

impl<T> Clone for SinkValue<T> {
  fn clone(&self) -> Self {
    Self { outcome: self.outcome.clone() }
  }
}

impl<T> SinkValue<T> {
  pub(crate) fn new() -> Self {
    Self { outcome: Arc::new(LockCell::new(ValueSlot::Pending)) }
  }

  pub(crate) fn complete(&self, result: Result<T, StreamError>) {
    let mut pending = Some(result);
    self.outcome.with(|slot| {
      if matches!(slot, ValueSlot::Pending) {
        if let Some(value) = pending.take() {
          *slot = ValueSlot::Ready(value);
        }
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
    self.outcome.with(|slot| !matches!(slot, ValueSlot::Pending))
  }

  /// Returns a clone of the terminal outcome once the sink has completed or failed.
  #[must_use]
  pub fn value(&self) -> Option<Result<T, StreamError>>
  where
    T: Clone,
  {
    self.outcome.with(|slot| match slot {
      | ValueSlot::Ready(result) => Some(result.clone()),
      | ValueSlot::Pending | ValueSlot::Taken => None,
    })
  }

  /// Takes the terminal outcome once the sink has completed or failed.
  #[must_use]
  pub fn take_value(&self) -> Option<Result<T, StreamError>> {
    self.outcome.with(|slot| match slot {
      | ValueSlot::Ready(_) => match mem::replace(slot, ValueSlot::Taken) {
        | ValueSlot::Ready(result) => Some(result),
        | ValueSlot::Pending | ValueSlot::Taken => None,
      },
      | ValueSlot::Pending | ValueSlot::Taken => None,
    })
  }
}
