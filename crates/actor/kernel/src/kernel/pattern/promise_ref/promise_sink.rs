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

//! Completes a promise with what comes to its address.

use alloc::boxed::Box;
use core::error::Error;

use super::Completion;
use crate::kernel::actor::error::ActorKilledError;
use crate::kernel::actor::Status;
use crate::kernel::execution_host::ignore_unwind;
use crate::kernel::message::Message;
use crate::kernel::pattern::shared_outcome::OutcomeCompleter;
use crate::kernel::pattern::temporary_reply::{ReplyOutcome, ReplySink, ReplyWatchers};
use crate::kernel::sync::Arc;

/// Completes the promise of an address, as `PromiseActorRef` does (`AskSupport.scala:514`).
///
/// The promise alone decides which outcome is the first one. Its completion then ends the
/// address, so nothing here tells the watchers.
pub(super) struct PromiseSink {
  promise: Arc<OutcomeCompleter<Completion<Message>>>,
}

impl PromiseSink {
  pub(super) fn new(promise: Arc<OutcomeCompleter<Completion<Message>>>) -> Self {
    Self { promise }
  }

  /// Completes the promise with `message`, or hands it back when there is a result already
  /// (`AskSupport.scala:621-628`).
  fn reply(&self, message: Message) -> Result<(), Message> {
    let Some(status) = message.downcast_ref::<Status>() else {
      return self
        .promise
        .try_complete(Ok(message))
        .map_err(|refused| refused.expect("a refused result comes back as it was"));
    };
    let completion = status.result();
    self.promise.try_complete(completion).map_err(|_| message)
  }
}

impl ReplySink for PromiseSink {
  fn deliver(&self, outcome: ReplyOutcome, _watchers: ReplyWatchers) {
    drop(self.try_deliver(outcome, &mut || None));
  }

  fn try_deliver(
    &self,
    outcome: ReplyOutcome,
    _take_watchers: &mut dyn FnMut() -> Option<ReplyWatchers>,
  ) -> Result<(), ReplyOutcome> {
    match outcome {
      | ReplyOutcome::Reply(message) => self.reply(message).map_err(ReplyOutcome::Reply),
      | ReplyOutcome::TimedOut(cause) => {
        self.promise.try_complete(failed(cause.clone())).map_err(|_| ReplyOutcome::TimedOut(cause))
      },
      | ReplyOutcome::Stopped => {
        self.promise.try_complete(failed(ActorKilledError::new("Stopped"))).map_err(|_| ReplyOutcome::Stopped)
      },
    }
  }

  fn guard(&self, notice: &mut dyn FnMut()) {
    ignore_unwind(notice);
  }
}

fn failed(cause: impl Error + Send + Sync + 'static) -> Completion<Message> {
  Err(Arc::from(Box::new(cause) as Box<dyn Error + Send + Sync>))
}
