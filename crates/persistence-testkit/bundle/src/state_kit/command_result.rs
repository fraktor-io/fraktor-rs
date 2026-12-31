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

//! What a command did (`DurableStateBehaviorTestKit.scala:118-137`).

use std::fmt::Debug;

use crate::user_value::UserValue;

/// The result of [`run_command`](super::DurableStateBehaviorTestKit::run_command).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandResult<M, S> {
  pub(super) command: UserValue<M>,
  pub(super) state: UserValue<S>,
}

impl<M, S> CommandResult<M, S> {
  /// Returns the command that ran.
  #[must_use]
  pub const fn command(&self) -> &M {
    self.command.get()
  }

  /// Returns the state after the command.
  #[must_use]
  pub const fn state(&self) -> &S {
    self.state.get()
  }

  /// Returns what `matcher` takes out of the state, such as the fields of one variant. It stands
  /// for `stateOfType`.
  ///
  /// # Panics
  ///
  /// Panics when `matcher` returns `None`.
  #[track_caller]
  pub fn state_matching<R>(&self, matcher: impl FnOnce(&S) -> Option<R>) -> R
  where
    S: Debug,
  {
    matcher(self.state()).unwrap_or_else(|| panic!("Expected state of another kind, but was [{:?}]", self.state))
  }
}
