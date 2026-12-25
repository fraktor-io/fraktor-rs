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

//! The failure of a child, as its parent receives it.

use alloc::boxed::Box;
use alloc::string::String;
use core::any::Any;

use super::RestartCause;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::error::ActorInitializationException;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::CauseReadBusy;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::actor::supervision::FailureKind;
use crate::kernel::dispatch::CauseOrigin;
use crate::kernel::dispatch::InitializationWrapper;
use crate::kernel::sync::Arc;

/// A failure of one actor, which the `Failed` system message carries to
/// its parent.
///
/// Mirrors `org.apache.pekko.dispatch.sysmsg.Failed`: it keeps what the
/// parent's decision reads of the child. The number of restarts the child
/// has already used and the strategy it was started under live in the
/// parent's table, and the sender of the failed message lives in the
/// child's cell, so neither rides here.
#[derive(Clone, Debug)]
pub struct Failure {
  /// The child that failed.
  pub(crate) child: ActorRef,
  /// The actor where the failure began if supervision has changed the child.
  pub(crate) original_actor: Option<ActorPath>,
  /// The kind of the failure.
  pub(crate) kind: FailureKind,
  /// The name of the cause the failure is reported under.
  pub(crate) cause_name: &'static str,
  /// The message of the failure, or `None` when the failure carries no
  /// text (Pekko's `getMessage` is `null`).
  pub(crate) message: Option<String>,
  /// The name of the type of the value that caused the failure, as
  /// `core::any::type_name` names it: where Pekko keeps the class of the
  /// original cause.
  pub(crate) cause_type: &'static str,
  /// The value that caused the failure, when the work raised one: where Pekko
  /// keeps the `Throwable` itself.
  pub(crate) cause_payload: Option<ErrorCause>,
  /// The original actor's path when the cause is an initialization exception.
  pub(crate) initialization_path: Option<Arc<CauseOrigin>>,
  /// The actor path and cause of a failed restart ([`FailureKind::PostRestart`]).
  /// The path belongs to the actor whose restart failed, even when escalation
  /// changes the child that the next supervisor decides for.
  pub(crate) restart_cause: Option<Box<(ActorPath, RestartCause)>>,
  /// Whether this failure answers for one of the child's own children
  /// (its supervisor decider panicked on a child's `Failed`).
  pub(crate) escalation: bool,
}

impl Failure {
  /// Creates the failure of `child` that `cause` reports, as a parent receives
  /// it from another system (`SystemMessage.scala:274`).
  pub fn new(child: ActorRef, cause: ActorError) -> Self {
    let cause_type = cause.cause_type();
    let kind = if cause.is::<ActorInitializationException>() {
      FailureKind::Initialization
    } else {
      FailureKind::MessageHandling
    };
    Self {
      child,
      original_actor: None,
      kind,
      cause_name: cause_type,
      message: cause.text(),
      cause_type,
      cause_payload: Some(ErrorCause::from_actor_error(cause)),
      initialization_path: None,
      restart_cause: None,
      escalation: false,
    }
  }

  /// Returns the child that failed.
  pub const fn child(&self) -> &ActorRef {
    &self.child
  }

  /// Returns the message of the cause, or `None` where Pekko's `getMessage` is
  /// `null`.
  pub fn message(&self) -> Option<&str> {
    self.message.as_deref()
  }

  /// Returns the name of the cause (Pekko's `getClass.getName`).
  pub const fn cause_name(&self) -> &'static str {
    self.cause_name
  }

  /// Borrows the value that caused the failure as `&T` and calls `f` with it.
  ///
  /// Returns `Ok(None)` when the failure has no value or one of another type.
  ///
  /// # Errors
  ///
  /// Returns [`CauseReadBusy`] while another reader holds the value.
  pub fn with_cause_ref<T: Any, R>(&self, f: impl FnOnce(&T) -> R) -> Result<Option<R>, CauseReadBusy> {
    self.cause_payload.as_ref().map_or(Ok(None), |cause| cause.with_ref::<T, R>(f))
  }

  /// Returns the original actor of an initialization failure.
  pub(crate) fn initialization_origin(&self) -> Option<&ActorPath> {
    self.initialization_path.as_deref().map(CauseOrigin::path)
  }

  /// Returns the wrapper of an initialization failure.
  pub(crate) fn initialization_wrapper(&self) -> InitializationWrapper {
    self.initialization_path.as_deref().map_or(InitializationWrapper::Creation, CauseOrigin::wrapper)
  }
}
