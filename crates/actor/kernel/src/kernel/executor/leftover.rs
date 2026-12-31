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

//! What a message or a failure leaves behind, taken apart for its drop.

use alloc::boxed::Box;
use alloc::vec::Vec;

use super::children::WaitReason;
use super::FailedMessage;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::{ErrorCause, FailureCause};
use crate::kernel::dispatch::{Failure, RestartCause, SystemMessage};
use crate::kernel::execution_host::KeptValues;
use crate::kernel::message::Message;

/// One value that an actor is done with, and that may run code of the user as it is dropped.
///
/// A failure holds the error of the user, the ones that this error was raised around
/// (`ActorError::with_cause`), and the same for every restart that led to it. Two of them that
/// panic in one drop end the process, so each of them is held by itself here, behind the value
/// that they came in (#3907). The drop of that value then takes none of them along, whoever else
/// shares a part of it.
#[expect(dead_code, reason = "a leftover is only dropped")]
pub(crate) enum Leftover {
  /// A single error of the user, without the ones below it.
  Error(ErrorCause),
  /// The failed message.
  Message(FailedMessage),
  Failure(Box<Failure>),
  /// The cause of a restart or a resume.
  Cause(RestartCause),
  /// The cause that a supervisor recorded for a child.
  Recorded(FailureCause),
  /// The value of a failure, with everything below it.
  Raised(ErrorCause),
  System(SystemMessage),
  Actor(ActorRef),
}

impl Leftover {
  /// Takes `cause`, which nobody reads any more, apart.
  pub(crate) fn of_error(cause: ErrorCause) -> KeptValues<Self> {
    let errors = Self::errors_in([&cause], None);
    Self::before(Self::Raised(cause), errors)
  }

  /// Takes `failure` apart: its own error comes before the ones that led to it.
  pub(crate) fn of_failure(failure: Failure) -> KeptValues<Self> {
    let errors = Self::errors_in(failure.values(), None);
    Self::before(Self::Failure(Box::new(failure)), errors)
  }

  /// Takes the cause of a restart or a resume apart, as [`of_failure`](Self::of_failure) does.
  pub(crate) fn of_restart(cause: RestartCause) -> KeptValues<Self> {
    let errors = Self::errors_in(cause.values(), None);
    Self::before(Self::Cause(cause), errors)
  }

  /// Takes a failed message apart. The one of a supervisor may be the failure of a child.
  pub(crate) fn of_message(failed: FailedMessage) -> KeptValues<Self> {
    let failure = failed.message.as_ref().filter(|_| failed.is_child_failure);
    let failure = failure.and_then(Message::downcast_ref::<Failure>);
    let errors = Self::errors_in(failure.into_iter().flat_map(Failure::values), None);
    Self::before(Self::Message(failed), errors)
  }

  /// Takes the failure that a supervisor recorded for `child` apart.
  pub(crate) fn of_recorded(child: ActorRef, cause: FailureCause) -> KeptValues<Self> {
    Self::before(Self::Actor(child), Self::of_cause(cause).into_iter().collect())
  }

  /// Takes `cause` apart.
  pub(crate) fn of_cause(cause: FailureCause) -> KeptValues<Self> {
    let errors = Self::errors_in([], Some(&cause));
    Self::before(Self::Recorded(cause), errors)
  }

  /// Takes a system message that no actor handles apart.
  pub(crate) fn of_system(message: SystemMessage) -> KeptValues<Self> {
    match message {
      | SystemMessage::Failed { failure, .. } => Self::of_failure(*failure),
      | SystemMessage::Recreate { cause } | SystemMessage::Resume { cause: Some(cause) } => Self::of_restart(cause),
      | other => Self::before(Self::System(other), Vec::new()),
    }
  }

  /// Takes the reason of a wait that comes to nothing apart. Only a restart has a cause.
  pub(super) fn of_wait(reason: Option<WaitReason>) -> KeptValues<Self> {
    match reason {
      | Some(WaitReason::Recreation(cause)) => Self::of_restart(cause),
      | Some(WaitReason::Creation | WaitReason::Termination) | None => KeptValues::new(Vec::new()),
    }
  }

  /// Holds every error in `values` and `causes` by itself, an outer one before the ones below it:
  /// an error of the kernel holds its own cause too, which must outlive it.
  fn errors_in<'a>(
    values: impl IntoIterator<Item = &'a ErrorCause>,
    causes: impl IntoIterator<Item = &'a FailureCause>,
  ) -> Vec<Self> {
    let mut errors = Vec::new();
    let mut values: Vec<&ErrorCause> = values.into_iter().collect();
    let mut causes: Vec<&FailureCause> = causes.into_iter().collect();
    loop {
      for value in values.drain(..) {
        causes.extend(value.below());
        errors.push(Self::Error(value.thrown()));
      }
      let Some(cause) = causes.pop() else { return errors };
      for (value, wrapped) in cause.kept() {
        values.extend(value);
        causes.extend(wrapped);
      }
    }
  }

  fn before(first: Self, errors: Vec<Self>) -> KeptValues<Self> {
    KeptValues::new([first].into_iter().chain(errors).collect())
  }
}
