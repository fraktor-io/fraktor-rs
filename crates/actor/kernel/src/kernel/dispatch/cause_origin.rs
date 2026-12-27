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

//! The actor a wrapped failure names, with the wrapper that names it.

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::error::ActorInitializationError;
use crate::kernel::dispatch::InitializationWrapper;

/// The actor the wrapper of a failure names: the original actor of an
/// `ActorInitializationException`, or the actor whose restart failed for a
/// `PostRestartException`, and, for the first, which wrapper it is.
#[derive(Debug)]
pub(crate) struct CauseOrigin {
  path: ActorPath,
  wrapper: InitializationWrapper,
}

impl CauseOrigin {
  /// The actor at `path`, named by `wrapper`.
  pub(crate) fn new(path: ActorPath, wrapper: InitializationWrapper) -> Self {
    Self { path, wrapper }
  }

  /// The actor that `error` names (`getActor`, `Actor.scala:200`), or `raiser`
  /// with the wrapper `unnamed` when it names none.
  pub(crate) fn of(error: &ActorInitializationError, raiser: &ActorRef, unnamed: InitializationWrapper) -> Self {
    match error.actor() {
      | Some(actor) => Self::new(actor.path(), InitializationWrapper::Whole),
      | None => Self::new(raiser.path(), unnamed),
    }
  }

  /// Returns the path of the actor.
  pub(crate) fn path(&self) -> &ActorPath {
    &self.path
  }

  /// Returns the wrapper that names the actor.
  pub(crate) fn wrapper(&self) -> InitializationWrapper {
    self.wrapper
  }
}
