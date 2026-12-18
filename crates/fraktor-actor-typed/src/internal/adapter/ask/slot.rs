// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One-shot completion state shared between an `ask` reply handler and its
//! timeout task.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::{actor::scheduler::Cancellable, actor::FunctionRef};

use crate::internal::adapter::ask::AskCompletion;

/// Tracks whether an `ask` has completed and holds its timeout cancellable
/// until either the reply or the timeout claims completion.
pub(crate) struct AskSlot {
  done: bool,
  cancellable: Option<Arc<dyn Cancellable>>,
  reply: Option<FunctionRef>,
}

impl AskSlot {
  /// Creates an open ask slot with no timeout handle installed yet.
  pub(crate) const fn new() -> Self {
    Self { done: false, cancellable: None, reply: None }
  }

  /// Claims one-shot completion, returning `(true, cancellable)` to the first
  /// caller and `(false, None)` to every subsequent caller.
  /// Completes the ask once: the first call wins and takes the timeout's
  /// cancellable and the reply reference, which the asking actor removes.
  pub(crate) fn complete(&mut self) -> AskCompletion {
    if self.done {
      AskCompletion { won: false, cancellable: None, reply: None }
    } else {
      self.done = true;
      AskCompletion { won: true, cancellable: self.cancellable.take(), reply: self.reply.take() }
    }
  }

  /// Keeps the reply reference until the ask completes.
  pub(crate) fn set_reply(&mut self, reply: FunctionRef) {
    self.reply = Some(reply);
  }

  /// Installs the timeout handle if the ask is still open, or returns it
  /// immediately so the caller can cancel it outside the lock.
  pub(crate) fn set_cancellable(&mut self, cancellable: Arc<dyn Cancellable>) -> Option<Arc<dyn Cancellable>> {
    if self.done {
      Some(cancellable)
    } else {
      self.cancellable = Some(cancellable);
      None
    }
  }
}
