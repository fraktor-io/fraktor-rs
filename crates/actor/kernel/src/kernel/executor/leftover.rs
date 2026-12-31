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
use core::iter;

use super::children::WaitReason;
use super::FailedMessage;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::{CauseLink, ErrorCause, FailureCause};
use crate::kernel::dispatch::{Failure, RestartCause, SystemMessage};
use crate::kernel::execution_host::KeptValues;
use crate::kernel::message::Message;

/// One value that an actor is done with, and that may run code of the user as it is dropped.
///
/// The failure of a failed restart holds the error of the restart and the ones that led to it.
/// Two of them that panic in one drop end the process, so nobody drops such a value as a whole:
/// it is taken apart here first (#3907).
#[expect(dead_code, reason = "a leftover is only dropped")]
pub(crate) enum Leftover {
  /// An error of the user.
  Error(ErrorCause),
  /// One cause of a chain, with at most one error of the user.
  Link(CauseLink),
  /// The failed message. The failure of a child in it has no error any more.
  Message(FailedMessage),
  /// A failure without its errors.
  Failure(Box<Failure>),
  /// The cause of a restart or a resume without its errors.
  Cause(RestartCause),
  /// A system message without an error.
  System(SystemMessage),
  Actor(ActorRef),
}

impl Leftover {
  /// Takes `failure` apart: its own error first, and then the ones that led to it.
  pub(crate) fn of_failure(mut failure: Failure) -> KeptValues<Self> {
    let errors = iter::from_fn(|| failure.take_cause()).map(Self::Error).collect();
    Self::behind(errors, Self::Failure(Box::new(failure)))
  }

  /// Takes the cause of a restart or a resume apart, as [`of_failure`](Self::of_failure) does.
  pub(crate) fn of_restart(mut cause: RestartCause) -> KeptValues<Self> {
    let errors = iter::from_fn(|| cause.take_cause()).map(Self::Error).collect();
    Self::behind(errors, Self::Cause(cause))
  }

  /// Takes a failed message apart. The one of a supervisor may be the failure of a child.
  pub(crate) fn of_message(mut failed: FailedMessage) -> KeptValues<Self> {
    let mut leftovers = Vec::new();
    if failed.is_child_failure {
      match failed.message.take().map(Message::try_into_inner::<Failure>) {
        | Some(Ok(failure)) => leftovers.extend(Self::of_failure(failure)),
        | Some(Err(shared)) => failed.message = Some(shared),
        | None => {},
      }
    }
    Self::behind(leftovers, Self::Message(failed))
  }

  /// Takes the failure that a supervisor recorded for `child` apart.
  pub(crate) fn of_recorded(child: ActorRef, cause: FailureCause) -> KeptValues<Self> {
    Self::behind(Self::of_cause(cause).into_iter().collect(), Self::Actor(child))
  }

  /// Takes `cause` apart, unless somebody else still holds it.
  pub(crate) fn of_cause(cause: FailureCause) -> KeptValues<Self> {
    KeptValues::new(cause.into_links().into_iter().map(Self::Link).collect())
  }

  /// Takes a system message that no actor handles apart.
  pub(crate) fn of_system(message: SystemMessage) -> KeptValues<Self> {
    match message {
      | SystemMessage::Failed { failure, .. } => Self::of_failure(*failure),
      | SystemMessage::Recreate { cause } | SystemMessage::Resume { cause: Some(cause) } => Self::of_restart(cause),
      | other => KeptValues::new(Vec::from([Self::System(other)])),
    }
  }

  /// Takes the reason of a wait that comes to nothing apart. Only a restart has a cause.
  pub(super) fn of_wait(reason: Option<WaitReason>) -> KeptValues<Self> {
    match reason {
      | Some(WaitReason::Recreation(cause)) => Self::of_restart(cause),
      | Some(WaitReason::Creation | WaitReason::Termination) | None => KeptValues::new(Vec::new()),
    }
  }

  fn behind(mut leftovers: Vec<Self>, rest: Self) -> KeptValues<Self> {
    leftovers.push(rest);
    KeptValues::new(leftovers)
  }
}
