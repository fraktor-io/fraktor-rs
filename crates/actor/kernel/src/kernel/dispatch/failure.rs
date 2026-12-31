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
use alloc::string::{String, ToString};
use core::any::{self, Any};

use fraktor_actor_domain::supervision::LoggedCause;

use super::RestartCause;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::error::ActorInitializationError;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::CauseReadBusy;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::actor::supervision::FailureCause;
use crate::kernel::actor::supervision::FailureKind;
use crate::kernel::dispatch::CauseOrigin;
use crate::kernel::dispatch::InitializationWrapper;
use crate::kernel::execution_host::DropBoth;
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
  /// keeps the `Throwable` itself. Behind it comes the actor path and cause of
  /// a failed restart ([`FailureKind::PostRestart`]). The path belongs to the
  /// actor whose restart failed, even when escalation changes the child that
  /// the next supervisor decides for.
  pub(crate) causes: DropBoth<ErrorCause, Box<(ActorPath, RestartCause)>>,
  /// The original actor's path when the cause is an initialization exception.
  pub(crate) initialization_path: Option<Arc<CauseOrigin>>,
  /// Whether this failure answers for one of the child's own children
  /// (its supervisor decider panicked on a child's `Failed`).
  pub(crate) escalation: bool,
}

impl Failure {
  /// Creates the failure of `child` that `cause` reports, as a parent receives
  /// it from another system (`SystemMessage.scala:274`).
  pub fn new(child: ActorRef, cause: ActorError) -> Self {
    if let Some(error) = cause.downcast_ref::<ActorInitializationError>() {
      let origin = CauseOrigin::of(error, &child, InitializationWrapper::Nameless);
      return Self::of_initialization(child, cause, origin);
    }
    let cause_type = cause.cause_type();
    Self {
      child,
      original_actor: None,
      kind: FailureKind::MessageHandling,
      cause_name: cause_type,
      message: cause.text(),
      cause_type,
      causes: DropBoth::new(Some(ErrorCause::from_actor_error(cause)), None),
      initialization_path: None,
      escalation: false,
    }
  }

  /// Creates the failure of `child` whose start threw `thrown`, as `wrapper`
  /// raises it (`ActorCell.scala:676-701`).
  pub(crate) fn of_start(child: ActorRef, wrapper: InitializationWrapper, thrown: ActorError) -> Self {
    let error = wrapper.wrap(&child, thrown);
    let origin = CauseOrigin::new(child.path(), wrapper);
    Self::of_initialization(child, ActorError::from(error), origin)
  }

  /// Creates the failure of `child` for `error`, an [`ActorInitializationError`]
  /// that names the actor of `origin`.
  pub(crate) fn of_initialization(child: ActorRef, error: ActorError, origin: CauseOrigin) -> Self {
    Self {
      child,
      original_actor: None,
      kind: FailureKind::Initialization,
      cause_name: InitializationWrapper::CAUSE_NAME,
      message: Some(error.to_string()),
      cause_type: any::type_name::<ActorInitializationError>(),
      causes: DropBoth::new(Some(ErrorCause::from_actor_error(error)), None),
      initialization_path: Some(Arc::new(origin)),
      escalation: false,
    }
  }

  /// Returns the value that caused the failure.
  pub(crate) const fn cause_payload(&self) -> Option<&ErrorCause> {
    self.causes.first()
  }

  /// Returns the actor path and the cause of a failed restart.
  pub(crate) fn failed_restart(&self) -> Option<&(ActorPath, RestartCause)> {
    self.causes.second().map(Box::as_ref)
  }

  /// Returns the values that the failure keeps alive: its cause, and then the ones of the restarts
  /// that led to it.
  pub(crate) fn values(&self) -> impl Iterator<Item = &ErrorCause> {
    let restart = self.failed_restart().map(|(_, cause)| cause.values());
    self.cause_payload().into_iter().chain(restart.into_iter().flatten())
  }

  /// Returns the message that a supervisor logs: the one of the cause of an
  /// initialization failure that has a cause (`FaultHandling.scala:406-413`).
  pub(crate) fn log_message(&self) -> Option<&str> {
    let below = self.below();
    match LoggedCause::of_message(self.kind.to_domain(), below.is_some()) {
      | LoggedCause::Underlying => below.and_then(FailureCause::message),
      | LoggedCause::Failure => self.message.as_deref(),
    }
  }

  /// Returns the value that an `Error` event of this failure keeps. The event of
  /// a failed start is named after the wrapper and keeps what the start threw.
  pub(crate) fn logged_value(&self) -> Option<ErrorCause> {
    let thrown = self.below().and_then(FailureCause::value);
    let wrapper = self.initialization_wrapper().to_domain();
    match LoggedCause::of_value(self.kind.to_domain(), wrapper, thrown.is_some()) {
      | LoggedCause::Underlying => thrown.cloned(),
      | LoggedCause::Failure => self.cause_payload().cloned(),
    }
  }

  /// Returns the cause of the value that caused the failure.
  fn below(&self) -> Option<&FailureCause> {
    self.cause_payload()?.below()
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
    self.cause_payload().map_or(Ok(None), |cause| cause.with_ref::<T, R>(f))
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
