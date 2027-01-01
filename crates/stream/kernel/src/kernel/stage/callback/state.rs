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

//! The state of one async callback behind its lock (`ConcurrentAsyncCallback`'s atomic state).

use alloc::collections::{BTreeMap, VecDeque};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_domain::async_slots::AsyncCallbackPhase;

use super::FeedbackPromise;
use crate::kernel::stage::{AsyncBinding, AsyncInput, InputAction};

/// A feedback of one invocation, with the key it is tracked under.
pub(crate) type TrackedFeedback = Option<(u64, FeedbackPromise)>;

/// Makes the input that carries an event to its stage: a callback's, or another island's signal.
pub(crate) type MakeInput = fn(usize, InputAction) -> AsyncInput;

/// The phase, where the started stage takes its events, the events waiting for `onStart`, and
/// the feedbacks not yet completed (`asyncCallbacksInProgress`).
pub(crate) struct CallbackState<T> {
  pub(crate) phase: AsyncCallbackPhase,
  pub(crate) binding: Option<AsyncBinding>,
  pub(crate) before_start: DropOneByOne<VecDeque<(T, TrackedFeedback, MakeInput)>>,
  pub(crate) in_progress: BTreeMap<u64, FeedbackPromise>,
  next_feedback: u64,
}

impl<T> CallbackState<T> {
  pub(crate) const fn new() -> Self {
    Self {
      phase: AsyncCallbackPhase::PreStart,
      binding: None,
      before_start: DropOneByOne(VecDeque::new()),
      in_progress: BTreeMap::new(),
      next_feedback: 0,
    }
  }

  /// Tracks `promise` until it completes, and returns it with its key.
  pub(crate) fn track(&mut self, promise: Option<FeedbackPromise>) -> TrackedFeedback {
    promise.map(|promise| {
      self.next_feedback = self.next_feedback.wrapping_add(1);
      self.in_progress.insert(self.next_feedback, promise.clone());
      (self.next_feedback, promise)
    })
  }

  pub(crate) fn forget(&mut self, key: u64) -> Option<FeedbackPromise> {
    self.in_progress.remove(&key)
  }
}
