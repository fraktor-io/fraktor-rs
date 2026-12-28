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

//! What happens to a command that arrives.

/// The verdict of [`StateEffectorMachine::admit_command`](super::StateEffectorMachine::admit_command).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateCommandAdmit {
  /// The aggregate handles the command now.
  HandleNow,
  /// The command waits in the stash.
  Stash,
  /// The stash is full.
  Overflow,
  /// The actor is about to stop and takes no more commands.
  Unhandled,
  /// The actor has stopped.
  Stopped,
}
