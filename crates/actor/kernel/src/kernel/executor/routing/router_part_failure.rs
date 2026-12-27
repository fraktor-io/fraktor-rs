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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Why a part of a router could not be created.

use alloc::boxed::Box;

use fraktor_actor_port::PanicPayload;

use crate::kernel::actor::actor_system::RejectedExecutionError;
use crate::kernel::actor::error::ActorCreationError;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::execution_host::catch_unwind;
use crate::kernel::executor::spawn::StartFailure;

/// Why the head or a routee of a router could not be created.
pub(super) enum RouterPartFailure {
  /// What `RoutedActorRef.initialize` throws, which becomes the cause of a
  /// `ConfigurationError` (`ActorRefProvider.scala:752-762`): the dispatcher
  /// refused the first run, or could not make its executor.
  Thrown(PanicPayload),
  /// The creation was refused before anything was started.
  Refused(ActorCreationError),
}

impl RouterPartFailure {
  /// Runs `create`, and sorts its failure whether it returned the error or raised
  /// it.
  ///
  /// # Errors
  ///
  /// Returns why the part could not be created.
  pub(super) fn of<R>(create: impl FnOnce() -> Result<R, ActorCreationError>) -> Result<R, Self> {
    match catch_unwind(create) {
      | Ok(Ok(created)) => Ok(created),
      | Ok(Err(ActorCreationError::RejectedExecution(rejected))) => Err(Self::Thrown(Box::new(rejected))),
      | Ok(Err(error)) => Err(Self::Refused(error)),
      | Err(payload) => Err(Self::Thrown(payload)),
    }
  }

  /// Returns the failure of a routee that the initial resize asked for.
  ///
  /// `makeChild` of a head that ends throws, through `resize`, to the start of the
  /// router (`dungeon/Children.scala:313-314`, `Resizer.scala:317`). There it is the cause of the
  /// `ConfigurationError` (`ActorRefProvider.scala:756-761`).
  pub(super) fn thrown_by_resize(self) -> Self {
    match self {
      | Self::Refused(ActorCreationError::Spawn(error)) => Self::Thrown(Box::new(ActorError::from(error))),
      | other => other,
    }
  }
}

/// `RoutedActorCell.start` throws the failure of a routee or of the resizer as it is, and
/// nothing wraps it on its way to the parent (`RepointableActorRef.scala:112-135`,
/// `ActorCell.scala:541-544`).
impl From<RouterPartFailure> for StartFailure {
  fn from(failure: RouterPartFailure) -> Self {
    match failure {
      | RouterPartFailure::Thrown(payload) => match payload.downcast::<RejectedExecutionError>() {
        | Ok(rejected) => Self::Rejected(*rejected),
        | Err(payload) => Self::Thrown(payload),
      },
      | RouterPartFailure::Refused(ActorCreationError::Configuration(error)) => Self::Configuration(error),
      | RouterPartFailure::Refused(other) => Self::Thrown(Box::new(other)),
    }
  }
}
