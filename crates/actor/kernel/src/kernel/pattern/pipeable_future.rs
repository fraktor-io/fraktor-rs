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

//! A future whose result can be sent to several recipients.

use alloc::boxed::Box;
use core::any::Any;
use core::error::Error;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::Pin;
use core::task::{Context, Poll};

use super::detached::DetachedFuture;
use super::shared_outcome::{shared_outcome, unshare, OutcomeHandle};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::Status;
use crate::kernel::execution_context::{report_panic_of, submit};
use crate::kernel::execution_host::{catch_unwind, ignore_unwind};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "pipeable_future_test.rs"]
mod tests;

/// What a future ended with, as its recipients get it.
type Piped = Result<Message, Status>;

/// A running future and the dispatcher that sends its result.
///
/// Mirrors `PipeToSupport.PipeableFuture` (`PipeToSupport.scala:30-53`), the future with
/// its implicit `ExecutionContext`. [`pipe`](super::pipe) makes one.
///
/// [`pipe_to`](Self::pipe_to) and [`pipe_to_selection`](Self::pipe_to_selection) send the
/// result and return the future that `Future.andThen` returns: it has the same result, and
/// it gets it after the send. So the recipients of a chain get the result one after the
/// other. [`to`](Self::to) and [`to_selection`](Self::to_selection) return this future, so
/// their sends do not wait for each other.
///
/// The recipients share one value, as they share one object in Pekko. The last one that
/// gets it gets its only [`Message`], unless something still waits for this future.
///
/// The work and the sends go on when this value is dropped. A clone is one more reference
/// to the same future.
///
/// Awaiting it gives a clone of the value, or the cause of the failure. A value that is a
/// [`Message`] is the one that the recipients get, as `T` of Pekko's `Future[T]` is any
/// type. It never ends when nothing can wake the work any more, as a Scala future whose
/// promise nobody completes.
pub struct PipeableFuture<T> {
  outcome: OutcomeHandle<Piped>,
  dispatcher: Arc<dyn TaskExecutor>,
  value: PhantomData<fn() -> T>,
}

impl<T: Any + Send + Sync> PipeableFuture<T> {
  /// Runs `future` to its end on `dispatcher`.
  pub(super) fn start<E: Error + Send + Sync + 'static>(
    future: impl Future<Output = Result<T, E>> + Send + 'static,
    dispatcher: Arc<dyn TaskExecutor>,
  ) -> Self {
    let (completer, outcome) = shared_outcome();
    let complete = move |ended| {
      let piped = match ended {
        | Ok(Ok(value)) => Ok(Message::new(value)),
        | Ok(Err(cause)) => Err(Status::failure(cause)),
        | Err(failure) => Err(Status::failed_with(failure)),
      };
      drop(completer.try_complete(piped));
    };
    let here: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
    DetachedFuture::start(future, Arc::clone(&dispatcher)).on_complete(complete, here);
    Self { outcome, dispatcher, value: PhantomData }
  }

  /// Sends the value, or a [`Status::failure`] of the cause, to `recipient` from `sender`.
  ///
  /// Mirrors `pipeTo` (`PipeToSupport.scala:31-36`). Pass `recipient.no_sender()` when
  /// there is no reply address.
  ///
  /// The dispatcher sends. A dispatcher that refuses to do so fails the returned future
  /// with its refusal, as it fails the future of `andThen`, and it reports the refusal
  /// itself when nothing waits for that future.
  pub fn pipe_to(self, recipient: &ActorRef, sender: ActorRef) -> Self {
    let recipient = recipient.clone();
    self.and_then_send(move |message| recipient.send_message(message, sender))
  }

  /// Does what [`pipe_to`](Self::pipe_to) does, for a selection, which resolves when the
  /// result is ready.
  ///
  /// Mirrors `pipeToSelection` (`PipeToSupport.scala:37-42`).
  pub fn pipe_to_selection(self, recipient: &ActorSelection, sender: ActorRef) -> Self {
    let recipient = recipient.clone();
    self.and_then_send(move |message| recipient.send_message(message, sender))
  }

  /// Does what [`pipe_to`](Self::pipe_to) does, and returns this future instead of the one
  /// that waits for the send.
  ///
  /// Mirrors `to(recipient, sender)` (`PipeToSupport.scala:44-47`).
  pub fn to(self, recipient: &ActorRef, sender: ActorRef) -> Self {
    drop(self.clone().pipe_to(recipient, sender));
    self
  }

  /// Does what [`to`](Self::to) does, for a selection.
  ///
  /// Mirrors `to(recipient, sender)` for an `ActorSelection` (`PipeToSupport.scala:49-52`).
  pub fn to_selection(self, recipient: &ActorSelection, sender: ActorRef) -> Self {
    drop(self.clone().pipe_to_selection(recipient, sender));
    self
  }

  /// Has the dispatcher call `send` with the result, and returns the future that gets the
  /// result after that call, whether or not the call panics. When the report of that panic
  /// panics in turn, the future fails with the second one, as the future of `andThen` does.
  ///
  /// A panic of the report of a refusal ends here. Pekko makes no such report, because the
  /// refusal always fails the future of `andThen` (`PipeToSupport.scala:31-36`).
  fn and_then_send(self, send: impl FnOnce(Message) + Send + 'static) -> Self {
    let Self { outcome, dispatcher, value } = self;
    let (completer, sent) = shared_outcome();
    let completer = Arc::new(completer);
    let executor = Arc::clone(&dispatcher);
    outcome.on_complete(move |piped| {
      let (after, reporter) = (Arc::clone(&completer), Arc::clone(&executor));
      let sends = move || {
        let kept = after.is_awaited().then(|| Piped::clone(&piped));
        let message = unshare(piped).unwrap_or_else(Message::new);
        let reported = catch_unwind(|| report_panic_of(|| send(message), &reporter));
        let after_send = match reported {
          | Ok(()) => kept,
          | Err(payload) => Some(Err(Status::failed_with(ActorError::from_panic_payload(payload)))),
        };
        if let Some(result) = after_send {
          drop(after.try_complete(result));
        }
      };
      let Err(refusal) = submit(&executor, Box::new(sends)) else {
        return;
      };
      if completer.is_awaited() {
        drop(completer.try_complete(Err(Status::failed_with(refusal.into_error()))));
      } else {
        ignore_unwind(|| refusal.report_to(&executor));
      }
    });
    Self { outcome: sent, dispatcher, value }
  }
}

impl<T: Any + Clone> Future for PipeableFuture<T> {
  type Output = Result<T, Arc<dyn Error + Send + Sync>>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    self.outcome.poll(context.waker()).map(|piped| match &*piped {
      | Ok(message) => Ok(value_in::<T>(message).clone()),
      | Err(status) => Err(status.failure_cause().expect("the status is a failure")),
    })
  }
}

/// Returns the value that [`Message::new`] made `message` of. A value that is a message
/// already is `message` itself.
fn value_in<T: Any>(message: &Message) -> &T {
  let itself = (message as &dyn Any).downcast_ref::<T>();
  itself.or_else(|| message.downcast_ref::<T>()).expect("the message is or holds the value of the future")
}

impl<T> Clone for PipeableFuture<T> {
  fn clone(&self) -> Self {
    Self { outcome: self.outcome.clone(), dispatcher: Arc::clone(&self.dispatcher), value: PhantomData }
  }
}
