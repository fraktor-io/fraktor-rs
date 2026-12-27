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

//! When the termination hook of the daemon is done.

/// How far the termination hook is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookProgress {
  /// No hook has arrived, or a child is left.
  Pending,
  /// A hook has arrived, and no child is left.
  Done,
}

impl HookProgress {
  /// Judges as `terminationHookDoneWhenNoChildren` does (`RemoteDaemon.scala:279-281`). `is_terminating`
  /// says that a hook has arrived.
  #[must_use]
  pub const fn of(is_terminating: bool, has_children: bool) -> Self {
    if is_terminating && !has_children {
      Self::Done
    } else {
      Self::Pending
    }
  }
}
