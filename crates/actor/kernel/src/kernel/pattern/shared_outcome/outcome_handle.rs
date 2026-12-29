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

//! The side that waits for a shared result.

use alloc::boxed::Box;
use core::task::{Poll, Waker};

use super::{OutcomeCallback, Phase, SharedOutcome};
use crate::kernel::sync::Arc;

/// One of those that wait for a result. Each clone waits on its own.
pub(crate) struct OutcomeHandle<R> {
  /// Taken when the handle gives itself up for a callback.
  shared: Option<Arc<SharedOutcome<R>>>,
  number: u64,
}

impl<R> OutcomeHandle<R> {
  pub(super) fn first(shared: Arc<SharedOutcome<R>>) -> Self {
    Self { shared: Some(shared), number: 0 }
  }

  fn shared(&self) -> &Arc<SharedOutcome<R>> {
    self.shared.as_ref().expect("only `on_complete` takes the place out, and it takes the handle")
  }

  /// Whether there is a result.
  pub(crate) fn is_completed(&self) -> bool {
    self.shared().state.with(|state| matches!(state.phase, Phase::Completed(_)))
  }

  /// Returns the result, or keeps `waker` until there is one. A result that never comes
  /// leaves the one that waits alone.
  pub(crate) fn poll(&self, waker: &Waker) -> Poll<Arc<R>> {
    let waker = waker.clone();
    let (poll, released) = self.shared().state.with(|state| match &mut state.phase {
      | Phase::Pending { wakers, .. } => {
        let replaced = wakers.iter().position(|(waiter, _)| *waiter == self.number);
        let replaced = replaced.map(|index| wakers.swap_remove(index).1);
        wakers.push((self.number, waker));
        (Poll::Pending, (replaced, None))
      },
      | Phase::Completed(result) => {
        let result = result.clone().expect("a result stays as long as there is a handle");
        (Poll::Ready(result), (None, Some(waker)))
      },
      | Phase::Abandoned => (Poll::Pending, (None, Some(waker))),
    });
    drop(released);
    poll
  }

  /// Has `callback` called with the result, now or when there is one, and gives this
  /// handle up for it. So the last one that waits gets the result as its only holder.
  ///
  /// The callback goes unheard when the result never comes.
  pub(crate) fn on_complete(mut self, callback: impl FnOnce(Arc<R>) + Send + 'static) {
    let shared = self.shared.take().expect("a handle has its place until it is given up");
    let callback: OutcomeCallback<R> = Box::new(callback);
    let (callback, result, released) = shared.state.with(|state| {
      let result = match &state.phase {
        | Phase::Completed(result) => result.clone(),
        | Phase::Pending { .. } | Phase::Abandoned => None,
      };
      let released = state.let_go(self.number);
      if let Phase::Pending { callbacks, .. } = &mut state.phase {
        callbacks.push(callback);
        return (None, result, released);
      }
      (Some(callback), result, released)
    });
    drop(released);
    if let (Some(callback), Some(result)) = (callback, result) {
      callback(result);
    }
  }
}

impl<R> Clone for OutcomeHandle<R> {
  fn clone(&self) -> Self {
    let shared = Arc::clone(self.shared());
    let number = shared.state.with(|state| {
      let number = state.next_handle;
      state.next_handle += 1;
      state.handles += 1;
      number
    });
    Self { shared: Some(shared), number }
  }
}

impl<R> Drop for OutcomeHandle<R> {
  fn drop(&mut self) {
    if let Some(shared) = self.shared.take() {
      drop(shared.state.with(|state| state.let_go(self.number)));
    }
  }
}
