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

//! Materialized promise handle for [`MaybeSource`](super::MaybeSource) (`MaybeSource.scala:30-95`).

use crate::kernel::{
  buffer::release,
  error::StreamError,
  stage::callback::AsyncCallback,
  sync::{Arc, LockCell},
};

enum PromiseStatus {
  Pending,
  ResolvedSome,
  ResolvedNone,
  Failed(StreamError),
}

struct PromiseInner<T> {
  status: PromiseStatus,
  callback: Option<AsyncCallback<Result<Option<T>, StreamError>>>,
}

/// One-shot promise materialized by [`MaybeSource`](super::MaybeSource) (`Promise[Option[T]]`).
pub struct MaybePromise<T> {
  inner: Arc<LockCell<PromiseInner<T>>>,
}

impl<T> Clone for MaybePromise<T> {
  fn clone(&self) -> Self {
    Self { inner: self.inner.clone() }
  }
}

impl<T: Send + 'static> MaybePromise<T> {
  pub(crate) fn new(callback: AsyncCallback<Result<Option<T>, StreamError>>) -> Self {
    Self { inner: Arc::new(LockCell::new(PromiseInner { status: PromiseStatus::Pending, callback: Some(callback) })) }
  }

  /// Resolves the promise with `Some(element)` or `None` if still pending.
  ///
  /// Returns `true` when this call resolved the promise and `false` if it was already completed.
  #[must_use]
  pub fn try_success(&self, value: Option<T>) -> bool {
    let next_status = if value.is_some() { PromiseStatus::ResolvedSome } else { PromiseStatus::ResolvedNone };
    let callback = self.inner.with(|slot| {
      if !matches!(slot.status, PromiseStatus::Pending) {
        return None;
      }
      slot.status = next_status;
      slot.callback.take()
    });
    match callback {
      | Some(cb) => {
        cb.invoke(Ok(value));
        true
      },
      | None => {
        release(value);
        false
      },
    }
  }

  /// Fails the promise with `error` if still pending.
  ///
  /// Returns `true` when this call failed the promise and `false` if it was already completed.
  #[must_use]
  pub fn try_failure(&self, error: StreamError) -> bool {
    let mut stored = Some(error.clone());
    let callback = self.inner.with(|slot| {
      if !matches!(slot.status, PromiseStatus::Pending) {
        return None;
      }
      if let Some(err) = stored.take() {
        slot.status = PromiseStatus::Failed(err);
      }
      slot.callback.take()
    });
    drop(stored);
    match callback {
      | Some(cb) => {
        cb.invoke(Err(error));
        true
      },
      | None => {
        release(error);
        false
      },
    }
  }

  /// Returns `true` once the promise has been resolved or failed.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.inner.with(|slot| !matches!(slot.status, PromiseStatus::Pending))
  }

  /// Returns `true` if the promise was resolved with `Some(_)`.
  #[must_use]
  pub fn is_some(&self) -> bool {
    self.inner.with(|slot| matches!(slot.status, PromiseStatus::ResolvedSome))
  }

  /// Returns `true` if the promise was resolved with `None`.
  #[must_use]
  pub fn is_none(&self) -> bool {
    self.inner.with(|slot| matches!(slot.status, PromiseStatus::ResolvedNone))
  }

  /// Returns the failure error if the promise failed.
  #[must_use]
  pub fn failure(&self) -> Option<StreamError> {
    self.inner.with(|slot| match &slot.status {
      | PromiseStatus::Failed(err) => Some(err.clone()),
      | PromiseStatus::Pending | PromiseStatus::ResolvedSome | PromiseStatus::ResolvedNone => None,
    })
  }

  pub(crate) fn complete_empty_from_stage(&self) {
    let dropped_cb = self.inner.with(|slot| {
      if matches!(slot.status, PromiseStatus::Pending) {
        slot.status = PromiseStatus::ResolvedNone;
        slot.callback.take()
      } else {
        None
      }
    });
    drop(dropped_cb);
  }

  pub(crate) fn abort_from_post_stop(&self, error: StreamError) {
    let mut stored = Some(error);
    let dropped_cb = self.inner.with(|slot| {
      if matches!(slot.status, PromiseStatus::Pending) {
        if let Some(err) = stored.take() {
          slot.status = PromiseStatus::Failed(err);
        }
        slot.callback.take()
      } else {
        None
      }
    });
    drop(stored);
    drop(dropped_cb);
  }
}
