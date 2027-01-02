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

//! The future that an `ask` completes and the `ask` that creates it, on top
//! of the kernel's ask protocol (`ask_protocol`). The protocol reserves
//! each ask's deadline on the scheduler of the asked system, as Pekko's
//! `PromiseActorRef.apply` does (`AskSupport.scala:725-728`), so the kernel
//! builds the asks without the standard library (#950).

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use core::any::Any;
use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
#[cfg(feature = "blocking-api")]
use core::time::Duration;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_selection::ActorSelection;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::blocking::WaitDeadline;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::message::Message;
use crate::kernel::pattern::{
  AskDeadline, AskError, AskFailure, AskHandle, AskStart, NonPositiveAskTimeoutError, UNBUILT_QUESTION_TYPE,
};
use crate::kernel::routing::AskTimeoutError;
use crate::kernel::sync::Arc;
use crate::kernel::timing::timeout::Timeout;

#[cfg(all(test, feature = "blocking-api"))]
#[path = "ask_future_test.rs"]
mod tests;

/// The outcome of an `ask`, readable from the thread that waits for it or
/// from the task that `.await`s it.
///
/// Mirrors `org.apache.pekko.pattern.ask`, which pairs each question with a
/// temporary actor and completes a `Future` when the reply arrives. The port
/// uses a temporary function reference as the sender and stores the reply in a
/// slot that the waiting thread observes. The kernel's ask protocol keeps the
/// slot; this type is the user's handle on it.
///
/// Awaiting it resolves to the ask's own result: the reply,
/// [`AskError::Failed`], or [`AskError::AskTimedOut`] once its deadline has
/// passed, with no thread blocked for it. The task is woken when the ask
/// settles. An ask without a deadline, made
/// with [`ActorRef::ask`], stays pending until a reply; bound the await with
/// the runtime's timer when that is not wanted. Awaiting drives no actor
/// system: a system that runs only inside the blocking waits of its callers
/// must be run by something else while a task awaits its ask. Dropping the
/// future does not cancel the ask.
///
/// The deadline of an ask with a timeout is reserved when the ask starts, on
/// the timer the final binary links, as Pekko's `PromiseActorRef.apply` calls
/// `scheduleOnce` (`AskSupport.scala` L728). The ask times out there whether
/// or not anyone looks at this future, and a reply that comes later goes to
/// dead letters. A look at the future, by any of its methods or an await, also
/// times the ask out when the execution host's wait clock says that the
/// deadline has passed, without waiting for a late timer. On a host without a
/// wait clock (`ExecutionHost::wait_time` is `None`) only the timer ends the
/// ask. The reply, the timeout, and the end of the asked actor's system
/// release the reservation; until then it keeps the ask, even one whose future
/// was dropped.
pub struct AskFuture {
  handle: AskHandle,
}

impl AskFuture {
  const fn new(handle: AskHandle) -> Self {
    Self { handle }
  }

  /// Returns whether the ask has completed with a reply, a failure, or a timeout.
  pub fn is_completed(&self) -> bool {
    self.handle.is_completed()
  }

  /// Waits for the reply using `max` as the waiting limit.
  ///
  /// # Panics
  ///
  /// Panics if the wait or the ask expires before a reply is returned.
  #[cfg(feature = "blocking-api")]
  pub fn await_result(&self, max: Duration) -> Message {
    match self.try_await_result(max) {
      | Ok(message) => message,
      | Err(AskError::WaitTimedOut) => panic!("timeout ({max:?}) during ask while waiting for a reply"),
      | Err(error @ AskError::AskTimedOut(_)) => panic!("{error}"),
      | Err(AskError::Failed(cause)) => panic!("ask failed: {cause}"),
    }
  }

  /// Waits for a reply and distinguishes the ask deadline from the wait limit.
  ///
  /// A wait timeout does not cancel the ask. When an ask has its own deadline,
  /// a reply that arrives after this wait's limit can still be read by a later wait.
  /// If this wait drives the actor, it can only return after the current step finishes.
  ///
  /// # Errors
  ///
  /// Returns [`AskError::WaitTimedOut`] when this wait's limit passes first,
  /// [`AskError::AskTimedOut`] when the ask's own deadline passed, and
  /// [`AskError::Failed`] when the ask completed with a failure.
  #[cfg(feature = "blocking-api")]
  pub fn try_await_result(&self, max: Duration) -> Result<Message, AskError> {
    self.handle.try_await_result(max).map_err(ask_error)
  }

  /// Waits for a reply until an absolute [`WaitDeadline`] on the host's wait clock.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn try_await_until(&self, limit: WaitDeadline) -> Result<Message, AskError> {
    self.handle.try_await_until(limit).map_err(ask_error)
  }

  /// Sends the result to `recipient` once the ask has one.
  ///
  /// Mirrors `org.apache.pekko.pattern.PipeToSupport.pipeTo`: the reply is
  /// forwarded from `recipient`'s perspective as a message, and a failure,
  /// the ask's expiry included, as a [`Status::failure`](crate::kernel::actor::Status::failure)
  /// of its cause. Every settled result (reply, failure, or expiry) is
  /// dispatched asynchronously on `recipient`'s system default dispatcher
  /// (falling back to the asked system's default dispatcher), rather than sent
  /// synchronously on the replying or calling thread (#2609). The expiry of an
  /// ask with a deadline is sent at the deadline, whether or not anyone waits
  /// on the ask. Pekko defaults the sender to `ActorRef.noSender`, so the
  /// recipient reads its system's dead letters as the sender and a reply
  /// reaches dead letters.
  pub fn pipe_to(&self, recipient: ActorRef) {
    self.handle.pipe_to(recipient);
  }

  /// Runs `callback` with the ask's result on the context that completes the
  /// ask, or at once on this one when the ask already has its result.
  ///
  /// Mirrors `Future.onComplete` with `ExecutionContext.parasitic` on the
  /// future of `PromiseActorRef`, which is how `ActorContextImpl.ask` gets the
  /// result to its actor (`ActorContextImpl.scala:230-234, 281-283`). The
  /// context is the one that replies, stops the reply address or delivers the
  /// deadline. The reply address has ended by then, so a later reply goes to
  /// dead letters.
  ///
  /// Every callback registered here runs once, and one that panics keeps
  /// neither the others nor the completing context from going on. Dropping
  /// this future drops no callback.
  pub fn on_complete(&self, callback: impl FnOnce(Result<Message, AskError>) + Send + 'static) {
    self.handle.on_settle(Box::new(move |result| callback(result.map_err(ask_error))));
  }

  /// Consumes this future and runs `callback` with the ask's result without
  /// retaining a second internal handle to the reply payload.
  ///
  /// Because no caller can await or pipe the future afterward, a single
  /// callback receives the reply [`Message`] by move rather than clone,
  /// allowing non-`Clone` raw replies to be moved out via
  /// [`Message::try_into_inner`].
  pub fn into_on_complete(self, callback: impl FnOnce(Result<Message, AskError>) + Send + 'static) {
    self.handle.on_settle_once(Box::new(move |result| callback(result.map_err(ask_error))), None);
  }

  /// Does what [`into_on_complete`](Self::into_on_complete) does, and has `executor` run the
  /// callback, as `onComplete` does on a context that is not parasitic.
  ///
  /// The executor reports a callback that it refuses. A panic of its log handler leaves the
  /// call that completes the ask, such as the `tell` of the actor that replies, or this call
  /// when the ask has its result already.
  pub(crate) fn into_on_complete_on(
    self,
    executor: Arc<dyn TaskExecutor>,
    callback: impl FnOnce(Result<Message, AskError>) + Send + 'static,
  ) {
    self.handle.on_settle_once(Box::new(move |result| callback(result.map_err(ask_error))), Some(executor));
  }
}

impl Future for AskFuture {
  type Output = Result<Message, AskError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.handle.poll_result(cx.waker()).map(|result| result.map_err(ask_error))
  }
}

impl Drop for AskFuture {
  fn drop(&mut self) {
    self.handle.release_awaiter();
  }
}

/// The public error of a wait or an await that returned no reply.
fn ask_error(failure: AskFailure) -> AskError {
  match failure {
    | AskFailure::AskTimedOut(cause) => AskError::AskTimedOut(cause),
    #[cfg(feature = "blocking-api")]
    | AskFailure::WaitTimedOut => AskError::WaitTimedOut,
    | AskFailure::Failed(cause) => AskError::Failed(cause),
  }
}

impl fmt::Debug for AskFuture {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("AskFuture").field("completed", &self.is_completed()).finish()
  }
}

impl ActorRef {
  /// Sends `message` and waits for the first reply addressed to the sender.
  ///
  /// Mirrors `org.apache.pekko.pattern.AskableActorRef.?`: a temporary reply
  /// handle is the sender, the question is sent with it, and the returned
  /// future completes when the actor replies to that sender. The temporary
  /// handle is a function reference, so the reply fills the slot before the
  /// replying actor returns, which is why the caller can observe completion
  /// straight after the send.
  ///
  /// A recipient that has already been terminated (dead letters, a path that
  /// resolved to no actor, or a stopped actor) still gets the message, with
  /// no sender to reply to, and the ask fails at once with
  /// [`AskError::AskTimedOut`].
  pub fn ask<M: Any + Send + Sync>(&self, message: M) -> AskFuture {
    let message = Message::new(message);
    if self.is_terminated() {
      let question_type = message.payload_type_name();
      return self.ask_terminated(message, question_type, None);
    }
    self.start_ask(message, AskDeadline::Unspecified)
  }

  /// Sends a question whose result expires after `timeout`, independently
  /// of how long any caller waits for it.
  ///
  /// A deadline beyond the range of the wait clock does not expire within the
  /// clock's range. Each caller's waiting limit still applies.
  ///
  /// Mirrors `AskableActorRef.internalAsk`: a zero `timeout` fails the ask with
  /// [`NonPositiveAskTimeoutError`] without sending the question, unless the
  /// recipient has already been terminated, which fails it as
  /// [`ask`](Self::ask) does.
  pub fn ask_with_timeout<M: Any + Send + Sync>(&self, message: M, timeout: Timeout) -> AskFuture {
    let message = Message::new(message);
    let message_type = message.payload_type_name();
    self.ask_question(timeout, message_type, None, |_| message)
  }

  /// Asks as [`ask_with_timeout`](Self::ask_with_timeout) does, on behalf of
  /// `sender`, whom each failure of the ask names.
  ///
  /// Mirrors `ask(actorRef, message, sender)` and `?` with an implicit
  /// sender (`AskSupport.scala` L96-97, L365-366): the question still goes
  /// from the temporary reply address, and `sender` appears only in the
  /// failure, as ` was sent by [<sender>]` after the question's type (L290-294,
  /// L730-735). [`ask_with_timeout`](Self::ask_with_timeout) is the ask from
  /// `ActorRef.noSender`, whose failure names no sender.
  pub fn ask_with_sender<M: Any + Send + Sync>(&self, message: M, timeout: Timeout, sender: &ActorRef) -> AskFuture {
    let message = Message::new(message);
    let message_type = message.payload_type_name();
    self.ask_question(timeout, message_type, sender.as_sender(), |_| message)
  }

  /// Asks with the question `build` makes from the address the reply goes
  /// to; [`AskStart`] decides how it starts.
  ///
  /// Mirrors `AskableActorRef.internalAsk` and
  /// `ExplicitlyAskableActorRef.internalAsk` (`AskSupport.scala` L369-381,
  /// L401-417): a recipient that has already been terminated gets the
  /// question built for dead letters, from no sender, and the ask fails at
  /// once; a zero `timeout` builds the question for dead letters, sends
  /// nothing and fails with [`NonPositiveAskTimeoutError`]; otherwise the
  /// question is built for the temporary reply address and sent from it. The
  /// deadline's failure names `deadline_type` until the question is built,
  /// then the question's type, as Pekko sets `messageClassName` after
  /// `messageFactory`. Each failure names `sender`, the sender the ask was
  /// made from, `None` for no sender.
  pub(crate) fn ask_question(
    &self,
    timeout: Timeout,
    deadline_type: &str,
    sender: Option<&ActorRef>,
    build: impl FnOnce(ActorRef) -> Message,
  ) -> AskFuture {
    self.ask_named_question(timeout, deadline_type, sender, |reply_to| {
      let message = build(reply_to);
      let question_type = message.payload_type_name();
      (message, question_type)
    })
  }

  /// Asks as [`ask_question`](Self::ask_question) does, with a message and the name that each failure gives its
  /// type. The two differ when the message is an envelope around the question.
  pub(crate) fn ask_named_question(
    &self,
    timeout: Timeout,
    deadline_type: &str,
    sender: Option<&ActorRef>,
    build: impl FnOnce(ActorRef) -> (Message, &'static str),
  ) -> AskFuture {
    match self.ask_start(timeout) {
      | AskStart::RecipientTerminated => {
        let (message, question_type) = build(self.asked_dead_letters());
        return self.ask_terminated(message, question_type, sender);
      },
      | AskStart::NonPositiveTimeout => {
        let (_message, question_type) = build(self.asked_dead_letters());
        let cause = NonPositiveAskTimeoutError::new(self, question_type, sender);
        return AskFuture::new(AskHandle::not_sent(Arc::new(cause)));
      },
      | AskStart::Send => {},
    }
    let prefix = self.path().name().replace('/', "_");
    let deadline = AskDeadline::from_timeout(timeout, self, deadline_type, sender);
    let (handle, built) = self.start_ask_returning(&prefix, deadline, |replier| (build(replier.clone()), replier));
    if let Some(((message, question_type), replier)) = built {
      if question_type != deadline_type {
        handle.name_question(self, timeout, question_type, sender);
      }
      self.tell(message, replier);
    }
    AskFuture::new(handle)
  }

  /// Asks with the question `build` makes from the address the reply goes to,
  /// which `send` delivers. Every typed ask starts here.
  ///
  /// Mirrors typed `AskPattern.askClassic` (`AskPattern.scala:144-183`) step
  /// by step: the promise with its deadline, the question, its type in the
  /// promise, the delivery. When `build` panics, the reply address stays open
  /// until the deadline, as Pekko's promise does.
  ///
  /// The question is always delivered: for a recipient that has already been
  /// terminated and with a zero `timeout` it is built for dead letters, while
  /// the ask fails at once (L148-158, L171-175), unlike the classic
  /// [`ask_question`](Self::ask_question), which sends nothing for a zero
  /// `timeout`. The immediate failures carry the typed texts, which name no
  /// message type.
  pub(crate) fn ask_question_via<Q>(
    &self,
    timeout: Timeout,
    question_type: &str,
    build: impl FnOnce(ActorRef) -> Q,
    send: impl FnOnce(Q),
  ) -> AskFuture {
    let (handle, reply_to) = match self.ask_start(timeout) {
      | AskStart::RecipientTerminated => {
        let cause = AskTimeoutError::new(format!("Recipient[{self}] had already been terminated."));
        (AskHandle::recipient_terminated(cause), Some(self.asked_dead_letters()))
      },
      | AskStart::NonPositiveTimeout => {
        (AskHandle::not_sent(Arc::new(NonPositiveAskTimeoutError::typed(self))), Some(self.asked_dead_letters()))
      },
      | AskStart::Send => {
        let prefix = self.path().name().replace('/', "_");
        let deadline = AskDeadline::from_timeout(timeout, self, UNBUILT_QUESTION_TYPE, None);
        self.start_ask_returning(&prefix, deadline, |reply_to| reply_to)
      },
    };
    // A refused deadline has no reply address and builds nothing, as
    // `PromiseActorRef.apply` throws before the request is made.
    if let Some(reply_to) = reply_to {
      let question = build(reply_to);
      handle.name_question(self, timeout, question_type, None);
      send(question);
    }
    AskFuture::new(handle)
  }

  /// The reply address of a question whose ask has already failed: the dead
  /// letters of the recipient's system, or nobody when it leads to none.
  fn asked_dead_letters(&self) -> ActorRef {
    self.provider_dead_letters().unwrap_or_else(|| self.no_sender())
  }

  /// How an ask to this recipient with `timeout` starts.
  fn ask_start(&self, timeout: Timeout) -> AskStart {
    AskStart::decide(self.is_terminated(), timeout.duration().is_zero())
  }

  /// Sends the question to this recipient, which has already been terminated,
  /// from no sender, and fails the ask at once with [`AskTimeoutError`]
  /// naming `question_type` and `sender`, as Pekko's `internalAsk` does.
  fn ask_terminated(&self, message: Message, question_type: &str, sender: Option<&ActorRef>) -> AskFuture {
    let cause = AskTimeoutError::recipient_terminated(self, question_type, sender);
    self.tell(message, self.no_sender());
    AskFuture::new(AskHandle::recipient_terminated(cause))
  }

  fn start_ask(&self, message: Message, deadline: AskDeadline) -> AskFuture {
    let prefix = self.path().name().replace('/', "_");
    AskFuture::new(self.start_ask_with(&prefix, deadline, |replier| self.tell(message, replier)))
  }
}

impl ActorSelection {
  /// Sends `message` to this selection and waits for the first reply addressed
  /// to the temporary sender.
  ///
  /// Mirrors `org.apache.pekko.pattern.AskableActorSelection.?`: a temporary
  /// reply handle is passed as the sender to [`ActorSelection::tell`], and the
  /// returned future completes when the first matching actor replies.
  pub fn ask<M: Any + Send + Sync>(&self, message: M) -> AskFuture {
    AskFuture::new(
      self
        .anchor()
        .start_ask_with(&self.temp_name_prefix(), AskDeadline::Unspecified, |replier| self.tell(message, replier)),
    )
  }

  /// Sends a question to this selection whose result expires after `timeout`,
  /// independently of how long any caller waits for it.
  ///
  /// A zero timeout fails the ask with [`NonPositiveAskTimeoutError`] and
  /// sends nothing, as Pekko's `AskableActorSelection.internalAsk` does.
  /// Asked through a system that has terminated, the ask fails at once with
  /// [`ScheduleError::SchedulerShutDown`](crate::kernel::actor::scheduler::ScheduleError::SchedulerShutDown)
  /// and sends nothing, where Pekko's `scheduleOnce` throws
  /// `IllegalStateException` on the stopped scheduler. This holds while the
  /// terminated system is still held: once every handle on it has been
  /// dropped, the ask no longer finds it, sends the question as to a live
  /// system and expires at its deadline.
  /// A deadline beyond the range of the wait clock does not expire within the
  /// clock's range. Each caller's waiting limit still applies.
  pub fn ask_with_timeout<M: Any + Send + Sync>(&self, message: M, timeout: Timeout) -> AskFuture {
    let message = Message::new(message);
    let message_type = message.payload_type_name();
    self.ask_question(timeout, message_type, None, |_| message)
  }

  /// Asks as [`ask_with_timeout`](Self::ask_with_timeout) does, on behalf of
  /// `sender`, whom each failure of the ask names.
  ///
  /// Mirrors `ask(actorSelection, message, sender)` and `?` with an implicit
  /// sender (`AskSupport.scala` L162-163, L449-450): the question still goes
  /// from the temporary reply address, and `sender` appears only in the
  /// failure, as ` was sent by [<sender>]` after the question's type (L290-294,
  /// L730-735).
  pub fn ask_with_sender<M: Any + Send + Sync>(&self, message: M, timeout: Timeout, sender: &ActorRef) -> AskFuture {
    let message = Message::new(message);
    let message_type = message.payload_type_name();
    self.ask_question(timeout, message_type, sender.as_sender(), |_| message)
  }

  /// Asks this selection with the question `build` makes from the address
  /// the reply goes to, and is the one place that decides how a selection's
  /// ask with a deadline starts.
  ///
  /// Mirrors `AskableActorSelection.internalAsk` and
  /// `ExplicitlyAskableActorSelection.internalAsk` (`AskSupport.scala`
  /// L452-463, L483-497): a zero `timeout` builds the question for the
  /// anchor's dead letters, sends nothing and fails with
  /// [`NonPositiveAskTimeoutError`]; otherwise the question is built for the
  /// temporary reply address and sent from it. A refused deadline builds
  /// nothing, as `PromiseActorRef.apply` throws before `messageFactory` runs.
  /// Each failure names `sender`, the sender the ask was made from, `None`
  /// for no sender.
  pub(crate) fn ask_question(
    &self,
    timeout: Timeout,
    deadline_type: &str,
    sender: Option<&ActorRef>,
    build: impl FnOnce(ActorRef) -> Message,
  ) -> AskFuture {
    if timeout.duration().is_zero() {
      let message = build(self.anchor().asked_dead_letters());
      let cause = NonPositiveAskTimeoutError::new(self, message.payload_type_name(), sender);
      return AskFuture::new(AskHandle::not_sent(Arc::new(cause)));
    }
    let deadline = AskDeadline::from_timeout(timeout, self, deadline_type, sender);
    let (handle, built) = self
      .anchor()
      .start_ask_returning(&self.temp_name_prefix(), deadline, |replier| (build(replier.clone()), replier));
    if let Some((message, replier)) = built {
      if message.payload_type_name() != deadline_type {
        handle.name_question(self, timeout, message.payload_type_name(), sender);
      }
      self.tell(message, replier);
    }
    AskFuture::new(handle)
  }

  /// The name prefix of an ask's temporary handle: the selection's path with
  /// `/` replaced by `_`, URL-encoded as Pekko's `AskableActorSelection` does
  /// with `URLEncoder.encode(pathString.replace("/", "_"), UTF_8)`.
  fn temp_name_prefix(&self) -> String {
    let mut prefix = String::new();
    for byte in self.path().to_string_without_address().replace('/', "_").bytes() {
      match byte {
        | b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => prefix.push(char::from(byte)),
        | b' ' => prefix.push('+'),
        | _ => {
          const HEX: &[u8; 16] = b"0123456789ABCDEF";
          prefix.push('%');
          prefix.push(char::from(HEX[usize::from(byte >> 4)]));
          prefix.push(char::from(HEX[usize::from(byte & 0x0F)]));
        },
      }
    }
    prefix
  }
}
