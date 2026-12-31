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

//! The running stages that the stream supervisor's stop aborts (`ActorGraphInterpreter.postStop`,
//! `ActorGraphInterpreter.scala:1074-1079`).

use alloc::{boxed::Box, vec::Vec};
use core::mem;

use crate::kernel::{error::StreamError, sync::LockCell};

#[cfg(test)]
#[path = "supervisor_aborts_test.rs"]
mod tests;

/// Asks a running stage to fail with the supervisor's abrupt termination.
pub(crate) type AbortHook = Box<dyn Fn() + Send + Sync>;

/// The abort hooks of the stages that keep a reference on the supervisor's cell.
///
/// The supervisor's `postStop` takes every hook once and marks the table aborted; a stage that
/// registers afterwards, while the cell still accepts references until it stops them, gets its
/// hook back to run at once. A stage that stops first releases its hook. A restart stops the
/// supervisor's children in Pekko, so it aborts the held stages as well, and the restarted actor
/// accepts hooks again.
pub(crate) struct SupervisorAborts {
  aborted: bool,
  next: u64,
  hooks: Vec<(u64, AbortHook)>,
}

impl SupervisorAborts {
  pub(crate) const fn new() -> Self {
    Self { aborted: false, next: 0, hooks: Vec::new() }
  }

  /// Keeps `hook` until the supervisor stops, or returns it when the stop has already run.
  pub(crate) fn hold(&mut self, hook: AbortHook) -> Result<u64, AbortHook> {
    if self.aborted {
      return Err(hook);
    }
    let id = self.next;
    self.next += 1;
    self.hooks.push((id, hook));
    Ok(id)
  }

  /// Accepts hooks again once a restarted supervisor runs (`postRestart` runs `preStart`).
  pub(crate) const fn reopen(&mut self) {
    self.aborted = false;
  }

  /// Removes the hook of a stage that stopped, for the caller to drop outside the lock.
  pub(crate) fn release(&mut self, id: u64) -> Option<AbortHook> {
    let position = self.hooks.iter().position(|(held, _)| *held == id)?;
    Some(self.hooks.remove(position).1)
  }

  /// Marks the table aborted and takes every held hook, for the caller to run outside the lock.
  pub(crate) fn take_all(&mut self) -> Vec<AbortHook> {
    self.aborted = true;
    mem::take(&mut self.hooks).into_iter().map(|(_, hook)| hook).collect()
  }

  /// Runs every held hook outside the lock. One that panics keeps no later one from running.
  pub(crate) fn run_all(aborts: &LockCell<Self>) {
    aborts.with(Self::take_all).into_iter().for_each(StreamError::run_cleanup);
  }
}
