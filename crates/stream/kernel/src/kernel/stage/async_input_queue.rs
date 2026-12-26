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

//! The way of the async inputs into one interpreter (`GraphInterpreter.onAsyncInput`).

use alloc::{collections::VecDeque, vec::Vec};
use core::mem;

use super::{AsyncInput, AsyncInputHost, AsyncInputRoute};
use crate::kernel::sync::LockCell;

/// The async inputs that other threads send to the stages of one interpreter.
///
/// A hosted interpreter has none here: each input is a message of its own in the mailbox of the
/// hosting actor, behind the messages that came first. The owner of an interpreter without an
/// actor takes the inputs from here, in arrival order.
pub struct AsyncInputQueue {
  route: LockCell<AsyncInputRoute>,
}

impl AsyncInputQueue {
  pub(crate) fn new() -> Self {
    Self { route: LockCell::new(AsyncInputRoute::Standalone(VecDeque::new())) }
  }

  /// Sends the inputs that wait here to `host`, in order, and then every later one directly. An
  /// input that arrives in the meantime waits as well, so that it does not overtake them.
  pub(crate) fn bind_host(&self, host: &AsyncInputHost) {
    loop {
      let (waiting, previous) = self.route.with(|route| match route {
        | AsyncInputRoute::Standalone(inputs) if !inputs.is_empty() => (mem::take(inputs), None),
        | _ => (VecDeque::new(), Some(mem::replace(route, AsyncInputRoute::Hosted(host.clone())))),
      });
      if previous.is_some() {
        return;
      }
      for input in waiting {
        host(input);
      }
    }
  }

  pub(crate) fn clear_host(&self) {
    let previous = self.route.with(|route| match route {
      | AsyncInputRoute::Standalone(_) => None,
      | AsyncInputRoute::Hosted(_) => Some(mem::replace(route, AsyncInputRoute::Standalone(VecDeque::new()))),
    });
    drop(previous);
  }

  /// Queues `input` for the owner of an interpreter without an actor. Otherwise returns it: the
  /// producer passes it to [`send`](Self::send) once it released its own lock, because an inline
  /// executor runs the interpreter in the send, and the interpreter takes that lock again.
  #[must_use]
  pub(crate) fn queue_or_return(&self, input: AsyncInput) -> Option<AsyncInput> {
    self.route.with(|route| match route {
      | AsyncInputRoute::Standalone(inputs) => {
        inputs.push_back(input);
        None
      },
      | AsyncInputRoute::Hosted(_) => Some(input),
    })
  }

  /// Sends `input` to the hosting actor, or queues it when there is none.
  pub(crate) fn send(&self, input: AsyncInput) {
    let mut input = Some(input);
    let host = self.route.with(|route| match route {
      | AsyncInputRoute::Standalone(inputs) => {
        inputs.extend(input.take());
        None
      },
      | AsyncInputRoute::Hosted(host) => Some(host.clone()),
    });
    if let (Some(host), Some(input)) = (host, input) {
      host(input);
    }
  }

  pub(crate) fn pop(&self) -> Option<AsyncInput> {
    self.route.with(|route| match route {
      | AsyncInputRoute::Standalone(inputs) => inputs.pop_front(),
      | AsyncInputRoute::Hosted(_) => None,
    })
  }

  /// Removes the inputs queued for `stage`, which stopped, and returns them so that the caller
  /// drops them outside the lock (`afterPostStop`: work queued for a stopped stage never runs).
  /// One that waits in a mailbox is dropped in its turn (`GraphInterpreter.scala:584`).
  pub(crate) fn discard_stage(&self, stage: usize) -> Vec<AsyncInput> {
    self.route.with(|route| {
      let AsyncInputRoute::Standalone(inputs) = route else {
        return Vec::new();
      };
      let (discarded, kept): (Vec<AsyncInput>, Vec<AsyncInput>) =
        inputs.drain(..).partition(|input| input.stage() == Some(stage));
      inputs.extend(kept);
      discarded
    })
  }

  /// Removes every queued input, for an interpreter whose stages all stopped.
  pub(crate) fn take_all(&self) -> VecDeque<AsyncInput> {
    self.route.with(|route| match route {
      | AsyncInputRoute::Standalone(inputs) => mem::take(inputs),
      | AsyncInputRoute::Hosted(_) => VecDeque::new(),
    })
  }

  /// Returns the number of queued inputs, which is zero while an actor hosts the interpreter.
  #[must_use]
  pub fn len(&self) -> usize {
    self.route.with(|route| match route {
      | AsyncInputRoute::Standalone(inputs) => inputs.len(),
      | AsyncInputRoute::Hosted(_) => 0,
    })
  }

  /// Returns `true` when no input is queued.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }
}
