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

//! The side that gives a shared result.

use alloc::vec::Vec;
use core::mem;

use super::{Phase, SharedOutcome};
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::sync::Arc;

/// Gives the result once. Its drop without a result lets go of everyone that waits, as
/// nobody can complete a Scala promise that is gone. What a waker holds may be what holds
/// this result.
pub(crate) struct OutcomeCompleter<R> {
  shared: Arc<SharedOutcome<R>>,
}

impl<R> OutcomeCompleter<R> {
  pub(super) fn new(shared: Arc<SharedOutcome<R>>) -> Self {
    Self { shared }
  }

  /// Whether a result still reaches someone. Once it does not, it never will again: a new
  /// handle or callback only comes from a handle.
  pub(crate) fn is_awaited(&self) -> bool {
    self.shared.state.with(|state| match &state.phase {
      | Phase::Pending { callbacks, .. } => state.handles > 0 || !callbacks.is_empty(),
      | Phase::Completed(_) | Phase::Abandoned => false,
    })
  }

  /// Gives `result`, and runs the callbacks here. A panic of a callback or a waker stops
  /// neither the others nor the caller, and nor does the drop of a `result` that nobody awaits.
  ///
  /// # Errors
  ///
  /// Returns `result` when there is one already, as `tryComplete` of a Scala promise
  /// returns `false`.
  pub(crate) fn try_complete(&self, result: R) -> Result<(), R> {
    let result = Arc::new(result);
    let waiting = self.shared.state.with(|state| {
      let Phase::Pending { callbacks, wakers } = &mut state.phase else {
        return None;
      };
      let waiting = (mem::take(callbacks), mem::take(wakers));
      let kept = (state.handles > 0).then(|| Arc::clone(&result));
      state.phase = Phase::Completed(kept);
      Some(waiting)
    });
    let Some((mut callbacks, wakers)) = waiting else {
      return Err(Arc::try_unwrap(result).ok().expect("a refused result is not shared"));
    };
    for (_, waker) in wakers {
      ignore_unwind(|| waker.wake());
    }
    let last = callbacks.pop();
    for callback in callbacks {
      let result = Arc::clone(&result);
      ignore_unwind(|| callback(result));
    }
    ignore_unwind(|| match last {
      | Some(last) => last(result),
      | None => drop(result),
    });
    Ok(())
  }
}

impl<R> Drop for OutcomeCompleter<R> {
  fn drop(&mut self) {
    let waiting = self.shared.state.with(|state| {
      if !matches!(state.phase, Phase::Pending { .. }) {
        return None;
      }
      Some(mem::replace(&mut state.phase, Phase::Abandoned))
    });
    if let Some(Phase::Pending { callbacks, wakers }) = waiting {
      drop_each(callbacks);
      drop_each(wakers);
    }
  }
}

/// Drops the values one by one, so that a panic of one keeps none of the others.
fn drop_each<T>(values: Vec<T>) {
  for value in values {
    ignore_unwind(|| drop(value));
  }
}
