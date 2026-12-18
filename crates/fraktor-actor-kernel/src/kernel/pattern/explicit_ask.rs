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

//! The ask whose question names its reply address.
//!
//! Mirrors `org.apache.pekko.pattern.ExplicitAskSupport`
//! (`ExplicitlyAskableActorRef` and `ExplicitlyAskableActorSelection`) and
//! `Patterns.askWithReplyTo`: the caller's factory receives the temporary
//! reply address and builds the question from it, so the recipient replies to
//! the address the question carries instead of to the sender.

use core::any::Any;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::message::Message;
use crate::kernel::pattern::AskFuture;
use crate::kernel::timing::timeout::Timeout;

#[cfg(test)]
#[path = "explicit_ask_test.rs"]
mod tests;

/// The question's type in the deadline's failure until the factory has built
/// the question, as Pekko's `PromiseActorRef` starts with `"unknown"`
/// (`AskSupport.scala` L411, L490).
const UNBUILT_QUESTION_TYPE: &str = "unknown";

impl ActorRef {
  /// Asks with the question `message_factory` builds from the reply address,
  /// and expires after `timeout`.
  ///
  /// Mirrors `ExplicitlyAskableActorRef.ask` and `Patterns.askWithReplyTo`:
  /// the returned future completes with the first message sent to the
  /// address the factory received. A recipient that has already been
  /// terminated gets the question built for dead letters, and the ask fails
  /// at once with [`AskError::AskTimedOut`](crate::kernel::pattern::AskError::AskTimedOut).
  /// A zero `timeout` builds the question for dead letters, sends nothing and
  /// fails with [`NonPositiveAskTimeoutError`](crate::kernel::pattern::NonPositiveAskTimeoutError).
  pub fn ask_with_reply_to<M: Any + Send + Sync>(
    &self,
    message_factory: impl FnOnce(ActorRef) -> M,
    timeout: Timeout,
  ) -> AskFuture {
    self.ask_question(timeout, UNBUILT_QUESTION_TYPE, None, |reply_to| Message::new(message_factory(reply_to)))
  }

  /// Asks as [`ask_with_reply_to`](Self::ask_with_reply_to) does, on behalf
  /// of `sender`, whom each failure of the ask names.
  ///
  /// Mirrors `ask(actorRef, messageFactory, sender)` and
  /// `ExplicitlyAskableActorRef.ask` with an implicit sender
  /// (`AskSupport.scala` L225-227, L392-393): the factory still receives the
  /// temporary reply address, and `sender` appears only in the failure, as
  /// ` was sent by [<sender>]` after the question's type (L290-294, L730-735).
  pub fn ask_with_reply_to_and_sender<M: Any + Send + Sync>(
    &self,
    message_factory: impl FnOnce(ActorRef) -> M,
    timeout: Timeout,
    sender: &ActorRef,
  ) -> AskFuture {
    self.ask_question(timeout, UNBUILT_QUESTION_TYPE, Some(sender), |reply_to| Message::new(message_factory(reply_to)))
  }

  /// Creates a temporary reply address for `self` and delegates question
  /// delivery to `send`, preserving terminated-recipient, deadline,
  /// watch/termination, and late-reply dead-letter semantics.
  ///
  /// Mirrors typed `AskPattern.askClassic` (`AskPattern.scala:144-183`): when
  /// `self` has already terminated or `timeout` is zero, `send` still receives
  /// the dead-letters reply address and the ask fails at once.
  pub fn ask_with_reply_to_via(&self, timeout: Timeout, question_type: &str, send: impl FnOnce(ActorRef)) -> AskFuture {
    self.ask_question_via(timeout, question_type, send)
  }

  /// Creates a temporary reply address and its [`AskFuture`] with the deadline
  /// already armed, without sending the question yet.
  ///
  /// Mirrors `PromiseActorRef.apply` (`AskPattern.scala:161`).
  pub fn promise_ask(&self, timeout: Timeout, question_type: &str) -> (ActorRef, AskFuture) {
    self.promise_ask_pair(timeout, question_type)
  }
}

impl ActorSelection {
  /// Asks this selection with the question `message_factory` builds from the
  /// reply address, and expires after `timeout`.
  ///
  /// Mirrors `ExplicitlyAskableActorSelection.ask` and
  /// `Patterns.askWithReplyTo` for a selection: a zero `timeout` builds the
  /// question for dead letters, sends nothing and fails with
  /// [`NonPositiveAskTimeoutError`](crate::kernel::pattern::NonPositiveAskTimeoutError).
  /// Asked through a system that has terminated, the factory is not called
  /// and the ask fails at once, as [`ActorSelection::ask_with_timeout`] does.
  pub fn ask_with_reply_to<M: Any + Send + Sync>(
    &self,
    message_factory: impl FnOnce(ActorRef) -> M,
    timeout: Timeout,
  ) -> AskFuture {
    self.ask_question(timeout, UNBUILT_QUESTION_TYPE, None, |reply_to| Message::new(message_factory(reply_to)))
  }

  /// Asks as [`ask_with_reply_to`](Self::ask_with_reply_to) does, on behalf
  /// of `sender`, whom each failure of the ask names.
  ///
  /// Mirrors `ask(actorSelection, messageFactory, sender)` and
  /// `ExplicitlyAskableActorSelection.ask` with an implicit sender
  /// (`AskSupport.scala` L283-285, L474-475): the factory still receives the
  /// temporary reply address, and `sender` appears only in the failure, as
  /// ` was sent by [<sender>]` after the question's type (L290-294, L730-735).
  pub fn ask_with_reply_to_and_sender<M: Any + Send + Sync>(
    &self,
    message_factory: impl FnOnce(ActorRef) -> M,
    timeout: Timeout,
    sender: &ActorRef,
  ) -> AskFuture {
    self.ask_question(timeout, UNBUILT_QUESTION_TYPE, Some(sender), |reply_to| Message::new(message_factory(reply_to)))
  }
}
