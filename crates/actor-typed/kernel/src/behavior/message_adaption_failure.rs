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

//! The signal that a message could not be adapted.

use core::fmt;

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError,
  drop_one_by_one::{DropOneByOne, FailureChain},
};

/// Reports that a message adapter failed to adapt an incoming message, or
/// that the actor was sent a message of another type.
///
/// Mirrors `org.apache.pekko.actor.typed.MessageAdaptionFailure`
/// (`MessageAndSignals.scala:123-127`). A behavior that leaves this signal
/// unhandled fails with its cause, so the failure is handled by the
/// behavior's supervision. Two of them are equal when they carry the same
/// failure instance, as Pekko compares the `Throwable` it holds.
///
/// It lets go of each value of the failure by itself, as
/// [`ChildFailed`](crate::behavior::ChildFailed) does.
#[derive(Clone, Eq, PartialEq)]
pub struct MessageAdaptionFailure {
  exception: DropOneByOne<FailureChain<ActorError>>,
}

impl MessageAdaptionFailure {
  /// Creates the signal of the failure `exception`.
  #[must_use]
  pub const fn new(exception: ActorError) -> Self {
    Self { exception: DropOneByOne(FailureChain::new(Some(exception))) }
  }

  /// Returns the failure of the adaptation.
  ///
  /// # Panics
  ///
  /// Never panics in practice: every signal is made with a failure and keeps it
  /// until it is dropped.
  #[must_use]
  pub const fn exception(&self) -> &ActorError {
    self.exception.0.outermost().expect("the signal keeps its failure until it is dropped")
  }
}

impl fmt::Debug for MessageAdaptionFailure {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("MessageAdaptionFailure").field("exception", self.exception()).finish()
  }
}
