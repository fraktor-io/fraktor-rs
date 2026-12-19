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

use alloc::vec::Vec;
use core::{
  future::Future,
  mem,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use crate::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  sync::{Arc, LockCell},
};

const VALUE_TAKEN: &str = "the sink value was already taken";

enum ValueSlot<T> {
  Pending,
  Ready(Result<T, StreamError>),
  Taken,
}

struct ValueCell<T> {
  slot: ValueSlot<T>,
  wakers: Vec<Waker>,
}

/// Materialized outcome of a value-producing sink (`Future[T]`).
///
/// Every clone observes the same outcome, and awaiting any clone wakes once the sink terminates.
pub struct SinkValue<T> {
  outcome: Arc<LockCell<ValueCell<T>>>,
}

impl<T> Clone for SinkValue<T> {
  fn clone(&self) -> Self {
    Self { outcome: self.outcome.clone() }
  }
}

impl<T> SinkValue<T> {
  pub(crate) fn new() -> Self {
    Self { outcome: Arc::new(LockCell::new(ValueCell { slot: ValueSlot::Pending, wakers: Vec::new() })) }
  }

  pub(crate) fn complete(&self, result: Result<T, StreamError>) {
    let mut pending = Some(result);
    let wakers = self.outcome.with(|cell| {
      if !matches!(cell.slot, ValueSlot::Pending) {
        return Vec::new();
      }
      if let Some(value) = pending.take() {
        cell.slot = ValueSlot::Ready(value);
      }
      mem::take(&mut cell.wakers)
    });
    drop(pending);
    for waker in wakers {
      drop(StreamError::catching(|| waker.wake()));
    }
  }

  pub(crate) fn abort(&self, stage: &str) {
    self.complete(Err(StreamError::from_error(AbruptStageTerminationError::new(stage))));
  }

  /// Returns `true` once a terminal outcome has been recorded.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.outcome.with(|cell| !matches!(cell.slot, ValueSlot::Pending))
  }

  /// Returns a clone of the terminal outcome once the sink has completed or failed.
  #[must_use]
  pub fn value(&self) -> Option<Result<T, StreamError>>
  where
    T: Clone,
  {
    self.outcome.with(|cell| match &cell.slot {
      | ValueSlot::Ready(result) => Some(result.clone()),
      | ValueSlot::Pending | ValueSlot::Taken => None,
    })
  }

  /// Takes the terminal outcome once the sink has completed or failed.
  ///
  /// This is the only way to read a value whose type is not `Clone`. After it, awaiting any clone
  /// resolves to a [`StreamError`] instead of the value.
  #[must_use]
  pub fn take_value(&self) -> Option<Result<T, StreamError>> {
    self.outcome.with(|cell| match cell.slot {
      | ValueSlot::Ready(_) => match mem::replace(&mut cell.slot, ValueSlot::Taken) {
        | ValueSlot::Ready(result) => Some(result),
        | ValueSlot::Pending | ValueSlot::Taken => None,
      },
      | ValueSlot::Pending | ValueSlot::Taken => None,
    })
  }
}

/// Resolves to a clone of the outcome; once [`SinkValue::take_value`] has moved it out, resolves
/// to a failure instead of staying pending.
impl<T: Clone> Future for SinkValue<T> {
  type Output = Result<T, StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut fresh = Some(cx.waker().clone());
    let ready = self.outcome.with(|cell| match &cell.slot {
      | ValueSlot::Ready(result) => Poll::Ready(result.clone()),
      | ValueSlot::Taken => Poll::Ready(Err(StreamError::from_message(VALUE_TAKEN))),
      | ValueSlot::Pending => {
        if let Some(waker) = fresh.take_if(|waker| !cell.wakers.iter().any(|known| known.will_wake(waker))) {
          cell.wakers.push(waker);
        }
        Poll::Pending
      },
    });
    drop(fresh);
    ready
  }
}
