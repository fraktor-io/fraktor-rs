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

//! What an effector does with an incoming command.

/// Outcome of an incoming command in the current effector phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandDecision {
  /// Runs the command handler now.
  Handle,
  /// Stashes the command until recovery or the in-flight write completes.
  Stash,
  /// Rejects the command because the stash is full (`StashManagement.scala:58-70`).
  Overflow,
  /// Discards the command because the effector is stopping (`Running.scala:759-762`).
  Discard,
}
