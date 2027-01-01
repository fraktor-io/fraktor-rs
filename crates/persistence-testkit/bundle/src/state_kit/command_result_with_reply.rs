// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a command did and replied (`DurableStateBehaviorTestKit.scala:139-160`).

use std::{
  fmt::{Debug, Formatter, Result as FmtResult},
  ops::Deref,
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};

use super::{command_result::read, CommandResult};

/// The result of
/// [`run_command_with_reply`](super::DurableStateBehaviorTestKit::run_command_with_reply). It has
/// everything that a [`CommandResult`] has.
#[derive(Clone, PartialEq, Eq)]
pub struct CommandResultWithReply<M, S, R> {
  result: CommandResult<M, S>,
  reply: DropOneByOne<Option<R>>,
}

impl<M, S, R> CommandResultWithReply<M, S, R> {
  pub(super) fn new(result: CommandResult<M, S>, reply: UserValue<R>) -> Self {
    Self { result, reply: DropOneByOne(Some(reply.into_inner())) }
  }

  /// Returns the reply.
  #[must_use]
  pub const fn reply(&self) -> &R {
    read(&self.reply)
  }

  /// Returns what `matcher` takes out of the reply. It stands for `replyOfType`.
  ///
  /// # Panics
  ///
  /// Panics when `matcher` returns `None`.
  #[track_caller]
  pub fn reply_matching<T>(&self, matcher: impl FnOnce(&R) -> Option<T>) -> T
  where
    R: Debug,
  {
    matcher(self.reply()).unwrap_or_else(|| panic!("Expected reply of another kind, but was [{:?}]", self.reply()))
  }

  /// Returns `false`, because a command without a reply makes the test kit panic
  /// (`DurableStateBehaviorTestKitImpl.scala:126-139`).
  #[must_use]
  pub const fn has_no_reply(&self) -> bool {
    false
  }
}

impl<M, S, R> Deref for CommandResultWithReply<M, S, R> {
  type Target = CommandResult<M, S>;

  fn deref(&self) -> &Self::Target {
    &self.result
  }
}

impl<M: Debug, S: Debug, R: Debug> Debug for CommandResultWithReply<M, S, R> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("CommandResultWithReply").field("result", &self.result).field("reply", self.reply()).finish()
  }
}
