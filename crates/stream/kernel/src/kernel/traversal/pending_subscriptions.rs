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

//! Direct subscriptions opened before all islands have started.

use alloc::{boxed::Box, vec::Vec};
use core::mem;

use crate::kernel::{
  error::StreamError,
  sync::{Arc, LockCell},
};

type Abort = Box<dyn FnOnce(StreamError) + Send>;
pub(crate) type TrackSubscription = Box<dyn Fn(Abort) -> Result<(), StreamError> + Send + Sync>;

enum State {
  Pending(Vec<Abort>),
  Committed,
  Failed(StreamError),
}

/// Owns the rollback hooks of one traversal, including direct connections that have no stage.
pub(crate) struct PendingSubscriptions(Arc<LockCell<State>>);

impl PendingSubscriptions {
  pub(crate) fn new() -> Self {
    Self(Arc::new(LockCell::new(State::Pending(Vec::new()))))
  }

  /// A virtual publisher can receive its subscriber during or after materialization.
  pub(crate) fn tracker(&self) -> TrackSubscription {
    let state = self.0.clone();
    Box::new(move |hook| {
      let mut pending = Some(hook);
      state.with(|state| match state {
        | State::Pending(hooks) => {
          hooks.extend(pending.take());
          Ok(())
        },
        | State::Committed => Ok(()),
        | State::Failed(reason) => Err(reason.clone()),
      })
    })
  }

  pub(crate) fn commit(self) {
    drop(self.0.with(|state| mem::replace(state, State::Committed)));
  }

  pub(crate) fn abort(&self, reason: &StreamError) {
    let hooks = self.0.with(|state| {
      if let State::Pending(hooks) = state {
        let hooks = mem::take(hooks);
        *state = State::Failed(reason.clone());
        hooks
      } else {
        Vec::new()
      }
    });
    for hook in hooks {
      StreamError::run_cleanup(|| hook(reason.clone()));
    }
  }
}

impl Drop for PendingSubscriptions {
  fn drop(&mut self) {
    if self.0.with(|state| matches!(state, State::Pending(_))) {
      self.abort(&StreamError::from_message("materialization aborted during unwind"));
    }
  }
}
