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

use alloc::format;
use alloc::string::{String, ToString};
use core::iter;

use fraktor_actor_kernel_domain::supervision::InitializationWrapperKind;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::error::ActorInitializationError;
use crate::kernel::actor::supervision::ActorError;

/// Which `ActorInitializationException` wraps the cause of an
/// initialization failure, and so the text it carries.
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
  /// The failure is the exception itself, without a wrapper: the dispatcher gave
  /// the actor a queue that it cannot work with (`dungeon/Dispatch.scala:92-102`),
  /// `Create` carried the exception, or the actor raised one with a reference.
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
  /// The name of the class that every wrapper is.
  pub(crate) const CAUSE_NAME: &'static str = "ActorInitializationException";

  /// Returns the exception that `actor` fails with when its start threw `thrown`.
  ///
  /// `create` wraps whatever was thrown, also an `ActorInitializationException`
  /// (`ActorCell.scala:694-699`). Only one that `Create` carries stays as it is
  /// (`:668`).
  pub(crate) fn wrap(self, actor: &ActorRef, thrown: ActorError) -> ActorInitializationError {
    let (message, cause) = match self {
      | Self::Creation => {
        // `rootCauseOf` (`ActorCell.scala:704-710`).
        let root = iter::successors(Some(&thrown), |link| link.cause()).last().and_then(ActorError::text);
        let root = root.as_deref().unwrap_or("No message available");
        (format!("exception during creation, root cause message: [{root}]"), Some(thrown))
      },
      | Self::CellCreation => (String::from("failure while creating ActorCell"), Some(thrown)),
      | Self::Whole | Self::Nameless | Self::Raised => (thrown.text().unwrap_or_default(), None),
    };
    ActorInitializationError::from_parts(Some(actor.clone()), message, cause)
  }

  /// Converts this wrapper into its pure domain representation.
  pub(crate) const fn to_domain(self) -> InitializationWrapperKind {
    match self {
      | Self::Creation => InitializationWrapperKind::Creation,
      | Self::CellCreation => InitializationWrapperKind::CellCreation,
      | Self::Whole => InitializationWrapperKind::Whole,
      | Self::Nameless => InitializationWrapperKind::Nameless,
      | Self::Raised => InitializationWrapperKind::Raised,
    }
  }

  /// Returns the text of a failure with `message` that names the actor at `origin`.
  pub(crate) fn cause_message(self, origin: &ActorPath, message: Option<&str>) -> String {
    let message = message.unwrap_or_default();
    match self {
      | Self::Raised => format!("{origin}: {message}"),
      | Self::Creation | Self::CellCreation | Self::Whole | Self::Nameless => message.to_string(),
    }
  }
}
