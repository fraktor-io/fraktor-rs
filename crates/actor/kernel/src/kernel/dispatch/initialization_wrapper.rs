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

//! The text of the `ActorInitializationException` that wraps a failure to
//! start an actor.

use alloc::string::{String, ToString};

use crate::kernel::actor::actor_path::ActorPath;

/// Which `ActorInitializationException` wraps the cause of an
/// initialization failure, and so the text it carries.
use alloc::format;
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum InitializationWrapper {
  /// The actor's constructor or `pre_start` threw: Pekko's `ActorCell.create`
  /// wraps the cause with its root cause message (`ActorCell.scala:694-699`).
  #[default]
  Creation,
  /// The actor's mailbox queue threw while its cell was built: Pekko's
  /// `initWithFailure` wraps the cause without its message
  /// (`dungeon/Dispatch.scala:117-125`).
  CellCreation,
  /// The failure is the exception itself and its message names the actor
  /// already: the dispatcher gave the actor a queue that it cannot work with
  /// (`dungeon/Dispatch.scala:92-102`), `Create` carried the exception, or the
  /// actor raised one with a reference.
  Whole,
  /// `Create` carried the exception, and it names no actor: `getActor` is `null`
  /// and its message has no path (`Actor.scala:198-204`).
  Nameless,
  /// The actor raised the exception, without a reference, while it handled a message, as
  /// `Eventsourced` does when `RecoveryCompleted` fails
  /// (`Eventsourced.scala:795-803`), so the failure has its message and cause.
  Raised,
}

impl InitializationWrapper {
  /// Returns the wrapper's message for the actor at `origin`, whose cause's
  /// root message is `message`. The root cause message is `No message
  /// available` when `getMessage` is `null` (`ActorCell.scala:695`).
  pub(crate) fn cause_message(self, origin: &ActorPath, message: Option<&str>) -> String {
    match self {
      | Self::Creation => {
        let root = message.unwrap_or("No message available");
        format!("{origin}: exception during creation, root cause message: [{root}]")
      },
      | Self::CellCreation => format!("{origin}: failure while creating ActorCell"),
      | Self::Whole | Self::Nameless => message.unwrap_or_default().to_string(),
      | Self::Raised => format!("{origin}: {}", message.unwrap_or_default()),
    }
  }
}
