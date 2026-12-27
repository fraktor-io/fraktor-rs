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

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  message::Message,
  pattern::{AskError, AskFuture},
};

use super::TestConductorError;

type Reading<T> = Box<dyn FnOnce(Result<Message, AskError>) -> Result<T, TestConductorError> + Send>;

/// An answer of the test conductor that may still be on its way.
pub struct Pending<T> {
  answer: AskFuture,
  read: Reading<T>,
}

impl<T: 'static> Pending<T> {
  pub(super) fn new(
    answer: AskFuture,
    read: impl FnOnce(Result<Message, AskError>) -> Result<T, TestConductorError> + Send + 'static,
  ) -> Self {
    Self { answer, read: Box::new(read) }
  }

  /// Expects an answer of type `T`, as `mapTo` does.
  pub(super) fn of_type(answer: AskFuture) -> Self
  where
    T: Clone + Send + Sync,
  {
    Self::new(answer, |answer| answer?.downcast_ref::<T>().cloned().ok_or(TestConductorError::UnexpectedAnswer))
  }

  /// Changes the answer when it is there.
  pub(super) fn map<U: 'static>(self, change: impl FnOnce(T) -> U + Send + 'static) -> Pending<U> {
    let read = self.read;
    Pending::new(self.answer, move |answer| read(answer).map(change))
  }

  /// Returns whether the answer is there.
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.answer.is_completed()
  }

  /// Waits at most `limit` for the answer.
  ///
  /// # Errors
  ///
  /// Returns why there is no answer.
  pub fn wait(self, limit: Duration) -> Result<T, TestConductorError> {
    (self.read)(self.answer.try_await_result(limit))
  }
}
