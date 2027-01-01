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
use super::Failure;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::error::ActorInitializationError;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::supervision::CauseReadBusy;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::dispatch::CauseOrigin;
use crate::kernel::dispatch::InitializationWrapper;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::execution_host::DropBoth;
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
  pub(crate) message: Option<String>,
  /// The name of the type of the value that caused the failure, as
  /// `core::any::type_name` names it.
  pub(crate) cause_type: &'static str,
  /// The value that caused the failure, carried across the restart the way
  /// Pekko's `Recreate` carries the `Throwable` it answered. Behind it come the
  /// causes that the reported failure wraps, nearest first, each with its own
  /// name, type and message, so a failure of a restart keeps the failures
  /// before it traceable in order.
  pub(crate) causes: DropBoth<ErrorCause, DropOneByOne<Vec<RestartCause>>>,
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
      message: cause.text(),
      cause_type,
      causes: DropBoth::new(Some(ErrorCause::from_actor_error(cause)), None),
      actor_path: origin,
    }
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

  /// Borrows the value of the cause as `&T` and calls `f` with it.
  ///
  /// Returns `Ok(None)` when the cause has no value or one of another type.
  ///
  /// # Errors
  ///
  /// Returns [`CauseReadBusy`] while another reader holds the value.
  pub fn with_ref<T: Any, R>(&self, f: impl FnOnce(&T) -> R) -> Result<Option<R>, CauseReadBusy> {
    self.cause_payload().map_or(Ok(None), |cause| cause.with_ref::<T, R>(f))
  }

  /// Returns the value of the cause.
  pub(crate) const fn cause_payload(&self) -> Option<&ErrorCause> {
    self.causes.first()
  }

  /// Returns the causes that the reported failure wraps, nearest first.
  pub(crate) fn caused_by(&self) -> &[Self] {
    self.causes.second().map_or(&[], |causes| causes.as_slice())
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
    let mut values = Vec::from_iter(self.cause_payload());
    values.extend(self.caused_by().iter().flat_map(Self::values));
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
        message: original.message.clone(),
        cause_type: original.cause_type,
        causes: DropBoth::new(original.cause_payload().cloned(), None),
        actor_path: original.actor_path.clone(),
      });
      caused_by.extend(original.caused_by().iter().cloned());
    }
    Self {
      cause_name: failure.cause_name,
      message: failure.message.clone(),
      cause_type: failure.cause_type,
      causes: DropBoth::new(failure.cause_payload().cloned(), Some(DropOneByOne(caused_by))),
      actor_path: match failure.failed_restart() {
        | Some((path, _)) => Some(Arc::new(CauseOrigin::new(path.clone(), InitializationWrapper::Creation))),
        | None => failure.initialization_path.clone(),
      },
    }
  }
}

impl fmt::Display for RestartCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt_cause(formatter, self.cause_name, self.message())
  }
}
