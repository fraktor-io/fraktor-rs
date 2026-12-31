// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The failure that a supervisor holds while it decides, logs and restarts.

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError,
  drop_one_by_one::{DropOneByOne, FailureChain},
};

/// A caught failure, whose values go behind everything the supervisor does with it.
///
/// The value of a panic belongs to the user, and its drop may panic. The logger gets a clone. When
/// a log handler panics, its clone goes while that panic unwinds, but it is never the last one. The
/// last one goes here, where the panic of the drop stays inside. An error with a cause holds several
/// values, and each of them goes by itself. Pekko leaves the failure to the garbage collector, which
/// fails nobody.
#[derive(Clone, Debug)]
pub(crate) struct CaughtFailure {
  error: ActorError,
  /// Declared behind `error`, so that it is dropped as the last one.
  _last: DropOneByOne<FailureChain<ActorError>>,
}

impl CaughtFailure {
  pub(crate) fn new(error: ActorError) -> Self {
    Self { _last: DropOneByOne(FailureChain::new(Some(error.clone()))), error }
  }

  pub(crate) const fn error(&self) -> &ActorError {
    &self.error
  }

  /// Hands the failure on to an owner that decides about it next.
  pub(crate) fn into_error(self) -> ActorError {
    self.error
  }
}
