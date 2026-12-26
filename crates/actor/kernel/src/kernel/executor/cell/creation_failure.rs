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

//! What an actor's `Create` raises in place of starting the actor.

use alloc::string::String;

use fraktor_actor_port::PanicPayload;

use crate::kernel::{
  actor::{error::ActorInitializationError, supervision::ActorError},
  dispatch::InitializationWrapper,
  execution_host,
};

/// What went wrong with the cell of an actor before the actor existed.
///
/// Pekko hands it to `Create`, so that it fails the initialization of the
/// actor and its supervisor decides (`dungeon/Dispatch.scala:90-91`).
pub(crate) enum CreationFailure {
  /// The mailbox queue threw (`initWithFailure`, `dungeon/Dispatch.scala:117-125`).
  Queue(PanicPayload),
  /// The dispatcher gave the actor a queue that it cannot work with
  /// (`dungeon/Dispatch.scala:92-102`).
  WrongQueue(String),
  /// `Create` carried it (`SystemMessage.scala:226`).
  Carried(ActorInitializationError),
}

impl CreationFailure {
  pub(crate) fn wrapper(&self) -> InitializationWrapper {
    match self {
      | Self::Queue(_) => InitializationWrapper::CellCreation,
      | Self::WrongQueue(_) | Self::Carried(_) => InitializationWrapper::Whole,
    }
  }

  /// Fails as `ActorCell.create` does, which throws what `Create` carries
  /// (`ActorCell.scala:668`).
  pub(crate) fn raise(self) -> Result<(), ActorError> {
    match self {
      | Self::Queue(payload) => execution_host::resume_panic(payload),
      | Self::WrongQueue(message) => Err(ActorError::message(message)),
      | Self::Carried(failure) => Err(failure.into_raised()),
    }
  }
}
