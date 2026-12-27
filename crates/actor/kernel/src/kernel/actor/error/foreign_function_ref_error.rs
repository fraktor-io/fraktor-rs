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

//! Why an actor cannot remove a function reference of another actor.

use core::error;
use core::fmt;

use crate::kernel::actor::actor_ref::ActorRef;

/// Why an actor cannot remove a function reference of another actor.
///
/// Stands for the failed `require` of `removeFunctionRef`
/// (`dungeon/Children.scala:97-98`). The function reference stays registered with
/// the actor that created it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForeignFunctionRefError {
  function_ref: ActorRef,
  actor: ActorRef,
}

impl ForeignFunctionRefError {
  /// Creates the error of `actor`, which asked to remove `function_ref`.
  pub(crate) const fn new(function_ref: ActorRef, actor: ActorRef) -> Self {
    Self { function_ref, actor }
  }
}

impl fmt::Display for ForeignFunctionRefError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "removeFunctionRef: {} is not a function ref of {}", self.function_ref.path(), self.actor.path())
  }
}

impl error::Error for ForeignFunctionRefError {}
