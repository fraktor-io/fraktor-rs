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

//! Which thread or execution context made a log event.

use alloc::format;
use alloc::string::String;

use crate::kernel::execution_host::{current_thread_name, effective_context_id};

/// The thread a log event records when it is made.
///
/// Pekko's events keep `Thread.currentThread`, which always has a name. Where
/// the execution host cannot name a thread, the event keeps the id of the
/// execution context, such as the task, the core or the interrupt level.
#[derive(Clone, Debug)]
pub enum EventThread {
  /// The name of the thread, Pekko's `Thread.currentThread.getName`.
  Named(String),
  /// The execution context, as `ExecutionHost::context_id` numbers it.
  Context(usize),
}

impl EventThread {
  /// Names the caller's thread, or its execution context where the host has
  /// no name for the thread. `None` when the host can tell neither.
  #[must_use]
  pub fn current() -> Option<Self> {
    current_thread_name().map(Self::Named).or_else(|| effective_context_id(None).map(Self::Context))
  }

  /// Returns the text that stands where Pekko writes the name of the thread:
  /// the name itself, or the tag `ctx-<id>` of an execution context.
  #[must_use]
  pub fn into_label(self) -> String {
    match self {
      | Self::Named(name) => name,
      | Self::Context(id) => context_tag(id),
    }
  }
}

/// Writes the execution context `id` as `ctx-<id>`, so that no reader takes it
/// for the name of a thread.
pub(crate) fn context_tag(id: usize) -> String {
  format!("ctx-{id}")
}
