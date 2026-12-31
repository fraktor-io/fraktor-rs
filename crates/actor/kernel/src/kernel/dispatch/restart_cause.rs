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

//! What a restart or a resume was for.

use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;

use super::system_message::fmt_cause;
use super::CauseMessage;
use super::Failure;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::error::ActorInitializationError;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::CauseReadBusy;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::dispatch::CauseOrigin;
use crate::kernel::dispatch::InitializationWrapper;
use crate::kernel::sync::Arc;

/// What a restart was for, which the `Recreate` system message carries to
/// the child it restarts.
///
/// Mirrors the cause `org.apache.pekko.dispatch.sysmsg.Recreate` carries.
#[derive(Clone, Debug)]
pub struct RestartCause {
  /// The name of the cause the failure was reported under.
  pub(crate) cause_name: &'static str,
  /// The message of the failure.
  pub(crate) message: CauseMessage,
  /// The name of the type of the value that caused the failure, as
  /// `core::any::type_name` names it.
  pub(crate) cause_type: &'static str,
  /// The value that caused the failure, carried across the restart the way
  /// Pekko's `Recreate` carries the `Throwable` it answered.
  pub(crate) cause_payload: Option<ErrorCause>,
  /// The actor the cause's wrapper names: the original actor of an
  /// initialization exception, or the actor whose restart failed for a
  /// failed restart ([`FailureKind::PostRestart`]).
  pub(crate) actor_path: Option<Arc<CauseOrigin>>,
}

impl RestartCause {
  /// Creates the cause that `cause` reports, as a child receives it from
  /// another system (`SystemMessage.scala:231, 241`).
  pub fn new(cause: ActorError) -> Self {
    let cause_type = cause.cause_type();
    let initialization = cause.downcast_ref::<ActorInitializationError>();
    let cause_name = if initialization.is_some() { InitializationWrapper::CAUSE_NAME } else { cause_type };
    let named = initialization.and_then(ActorInitializationError::actor);
    let origin = named.map(|actor| Arc::new(CauseOrigin::new(actor.path(), InitializationWrapper::Whole)));
    Self {
      cause_name,
      message: CauseMessage::new(cause.text()),
      cause_type,
      cause_payload: Some(ErrorCause::from_actor_error(cause)),
      actor_path: origin,
    }
  }

  /// Returns the message of the cause, or `None` where Pekko's `getMessage` is
  /// `null`.
  pub fn message(&self) -> Option<&str> {
    self.message.text()
  }

  /// Returns the name of the cause (Pekko's `getClass.getName`).
  pub const fn cause_name(&self) -> &'static str {
    self.cause_name
  }

  /// Borrows the value of the cause as `&T` and calls `f` with it.
  ///
  /// Returns `Ok(None)` when the cause has no value or one of another type.
  ///
  /// # Errors
  ///
  /// Returns [`CauseReadBusy`] while another reader holds the value.
  pub fn with_ref<T: Any, R>(&self, f: impl FnOnce(&T) -> R) -> Result<Option<R>, CauseReadBusy> {
    self.cause_payload.as_ref().map_or(Ok(None), |cause| cause.with_ref::<T, R>(f))
  }

  /// Returns the actor the cause's wrapper names, if it names one.
  pub(crate) fn origin_path(&self) -> Option<&ActorPath> {
    self.actor_path.as_deref().map(CauseOrigin::path)
  }

  /// Returns the wrapper of an initialization cause. One without an actor arrived
  /// without it.
  pub(crate) fn initialization_wrapper(&self) -> InitializationWrapper {
    self.actor_path.as_deref().map_or(InitializationWrapper::Nameless, CauseOrigin::wrapper)
  }

  /// Returns the values that the cause keeps alive, its own before the ones of its chain.
  pub(crate) fn values(&self) -> Vec<&ErrorCause> {
    let mut values = Vec::from_iter(&self.cause_payload);
    values.extend(self.message.caused_by().iter().flat_map(Self::values));
    values
  }

  /// Returns the cause of a restart that answers `failure`.
  ///
  /// A failure of a restart itself keeps the cause that restart
  /// answered at the head of the chain its message carries, with that
  /// cause's own chain after it, so the sequence of failures that led
  /// to this restart stays traceable from the latest cause.
  pub(crate) fn of(failure: &Failure) -> Self {
    let mut caused_by = Vec::new();
    if let Some((_, original)) = failure.failed_restart() {
      caused_by.push(Self {
        cause_name: original.cause_name,
        message: CauseMessage::new(original.message.text().map(String::from)),
        cause_type: original.cause_type,
        cause_payload: original.cause_payload.clone(),
        actor_path: original.actor_path.clone(),
      });
      caused_by.extend(original.message.caused_by().iter().cloned());
    }
    Self {
      cause_name: failure.cause_name,
      message: CauseMessage::with_chain(failure.message.clone(), caused_by),
      cause_type: failure.cause_type,
      cause_payload: failure.cause_payload.clone(),
      actor_path: match failure.failed_restart() {
        | Some((path, _)) => Some(Arc::new(CauseOrigin::new(path.clone(), InitializationWrapper::Creation))),
        | None => failure.initialization_path.clone(),
      },
    }
  }
}

impl fmt::Display for RestartCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt_cause(formatter, self.cause_name, self.message.text())
  }
}
