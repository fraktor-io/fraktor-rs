// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The inbox of the reply to a message the test sent.

use std::fmt::Debug;

use fraktor_actor_kernel::kernel::UserValue;

use crate::behavior_test_kit::test_inbox::TestInbox;

/// The reply a behavior sends to the reference that
/// [`BehaviorTestKit::run_ask`](crate::behavior_test_kit::BehaviorTestKit::run_ask)
/// put in the message.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.ReplyInbox`: the
/// test takes the reply at most once.
pub struct ReplyInbox<R> {
  inbox: Option<TestInbox<R>>,
}

impl<R: Send + 'static> ReplyInbox<R> {
  pub(crate) fn new(inbox: TestInbox<R>) -> Self {
    Self { inbox: Some(inbox) }
  }

  /// Takes the reply.
  ///
  /// # Panics
  ///
  /// Panics when the reply was already taken, or no reply was sent.
  pub fn receive_reply(&mut self) -> R {
    self.take_reply().into_inner()
  }

  /// Takes the reply, which belongs to the inbox until the call returns.
  fn take_reply(&mut self) -> UserValue<R> {
    match self.inbox.take() {
      | Some(inbox) => UserValue::new(inbox.receive_message()),
      | None => panic!("Reply was already received"),
    }
  }

  /// Takes the reply and asserts that it is `expected`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::receive_reply`] does, and when the reply is another
  /// one.
  pub fn expect_reply(&mut self, expected: R)
  where
    R: PartialEq + Debug,
  {
    // Both replies belong to the inbox until the call returns.
    let expected = UserValue::new(expected);
    let reply = self.take_reply();
    assert!(*reply == *expected, "Expected {:?} but received {:?}", *expected, *reply);
  }

  /// Asserts that no reply was sent.
  ///
  /// # Panics
  ///
  /// Panics when a reply was sent or already taken.
  pub fn expect_no_reply(&mut self) -> &mut Self
  where
    R: Debug,
  {
    match &self.inbox {
      | Some(inbox) if inbox.has_messages() => {
        panic!("Expected no reply, but {:?} was received", *self.take_reply())
      },
      | Some(_) => self,
      | None => panic!("Improper expectation of no reply: reply was already received"),
    }
  }

  /// Returns whether a reply was sent and not taken yet.
  pub fn has_reply(&self) -> bool {
    self.inbox.as_ref().is_some_and(TestInbox::has_messages)
  }
}
