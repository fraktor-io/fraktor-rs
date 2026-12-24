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

//! What the parent of `/` does about a system message.

/// What the bubble walker does about a system message, once it has taken its
/// new state.
///
/// Mirrors `Action` in `crates/actor/bundle/specs/bubble_walker.qnt`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum BubbleWalkerAction {
  /// Do nothing.
  Ignore,
  /// Let the termination of the system complete.
  CompleteTermination,
  /// Log the failure of `/` and stop it.
  StopRoot,
  /// Log that the message was not expected.
  ReportUnexpected,
}
