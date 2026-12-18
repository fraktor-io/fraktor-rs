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

//! Failure returned when [`ActorSelection::resolve_one`](crate::kernel::actor::actor_selection::ActorSelection::resolve_one)
//! does not yield an actor.

use core::error::Error;
use core::fmt;

use crate::kernel::actor::actor_selection::ActorNotFound;
use crate::kernel::actor::scheduler::ScheduleError;

/// Why [`ResolveOneFuture::try_await_result`](crate::kernel::actor::actor_selection::ResolveOneFuture::try_await_result)
/// yields no actor.
///
/// Pekko's `resolveOne` (`actor/ActorSelection.scala` L75-83) completes its
/// future with `ActorNotFound` when no actor answers the `Identify` in time,
/// and throws when the `Identify` cannot be asked at all: on a terminated
/// system, the ask's `scheduleOnce` throws `IllegalStateException("cannot
/// enqueue after timer shutdown")` (`pattern/AskSupport.scala` L728,
/// `LightArrayRevolverScheduler.scala` L180-186, L225-238). The port returns
/// that exception as the scheduler's [`ScheduleError::SchedulerShutDown`], as
/// the selection's ask does (#1646, #1799).
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum ResolveOneError {
  /// No actor matched the selection, or the identification did not complete
  /// in time (Pekko's `ActorNotFound`).
  NotFound(ActorNotFound),
  /// The identification could not be asked: the system's scheduler has
  /// shut down (Pekko's `IllegalStateException` from `scheduleOnce`).
  Refused(ScheduleError),
}

impl ResolveOneError {
  /// Returns the [`ActorNotFound`] when no actor matched the selection, and
  /// `None` when the identification could not be asked.
  #[must_use]
  pub const fn not_found(&self) -> Option<&ActorNotFound> {
    match self {
      | Self::NotFound(not_found) => Some(not_found),
      | Self::Refused(_) => None,
    }
  }
}

impl fmt::Display for ResolveOneError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NotFound(not_found) => fmt::Display::fmt(not_found, formatter),
      | Self::Refused(refused) => fmt::Display::fmt(refused, formatter),
    }
  }
}

impl Error for ResolveOneError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::NotFound(not_found) => Some(not_found),
      | Self::Refused(refused) => Some(refused),
    }
  }
}
