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

use std::fmt::{Debug, Formatter, Result as FmtResult};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};

/// The result of [`run_command`](super::DurableStateBehaviorTestKit::run_command).
///
/// It holds its values side by side, and the drop of each may panic. Two such panics would abort the
/// process. Each value stays in a `DropOneByOne`, because a `UserValue` does not compare or clone.
#[derive(Clone, PartialEq, Eq)]
pub struct CommandResult<M, S> {
  command: DropOneByOne<Option<M>>,
  state: DropOneByOne<Option<S>>,
}

impl<M, S> CommandResult<M, S> {
  pub(super) fn new(command: UserValue<M>, state: UserValue<S>) -> Self {
    Self { command: DropOneByOne(Some(command.into_inner())), state: DropOneByOne(Some(state.into_inner())) }
  }

  /// Returns the command that ran.
  #[must_use]
  pub const fn command(&self) -> &M {
    read(&self.command)
  }

  /// Returns the state after the command.
  #[must_use]
  pub const fn state(&self) -> &S {
    read(&self.state)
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
    matcher(self.state()).unwrap_or_else(|| panic!("Expected state of another kind, but was [{:?}]", self.state()))
  }
}

impl<M: Debug, S: Debug> Debug for CommandResult<M, S> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("CommandResult").field("command", self.command()).field("state", self.state()).finish()
  }
}

/// Reads a value of a result, which nobody takes out.
pub(super) const fn read<V>(value: &DropOneByOne<Option<V>>) -> &V {
  value.0.as_ref().expect("the value stays until the result goes")
}
