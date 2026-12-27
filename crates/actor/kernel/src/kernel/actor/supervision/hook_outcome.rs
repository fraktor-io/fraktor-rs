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

//! Unified outcome and runner for fallible actor hooks across `std` and `no_std`.

use alloc::{boxed::Box, string::String};

use fraktor_actor_kernel_domain::supervision::HookOutcomeResolution;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};

#[cfg(feature = "test-support")]
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::{actor::supervision::ActorError, execution_host::resume_panic};

#[cfg(test)]
#[path = "hook_outcome_test.rs"]
mod tests;

/// The outcome of running one fallible actor hook (`Result<(), ActorError>`)
/// under an optional [`FailureCatcher`].
///
/// Both an `Err(ActorError)` returned directly by the hook (in `std` and
/// `no_std`) and a panic caught by the `FailureCatcher` (in `std`) converge to
/// [`Self::Failed`], carrying the same fields that the executor feeds into
/// supervision (`Failure` -> [`FailureCause`] -> `Decider`).
pub(crate) enum HookOutcome {
  /// The hook returned `Ok(())` without unwinding.
  Completed,
  /// The hook failed via `Err(ActorError)` or a caught panic.
  Failed {
    /// Classification decided by [`HookOutcomeResolution::resolve`].
    #[cfg_attr(
      not(test),
      expect(dead_code, reason = "read by unit tests and MBT; executor branches on Failed fields")
    )]
    resolution: HookOutcomeResolution,
    /// Human-readable message (`Throwable.getMessage`), or `None` when a panic
    /// payload carried no text.
    message: Option<String>,
    /// Concrete type name (`core::any::type_name`), mirroring `Throwable.getClass`.
    cause_type: &'static str,
    /// The failure itself, which `FailureCause` and `Logging::Error` share.
    cause: Option<ActorError>,
  },
}

impl HookOutcome {
  /// Builds [`Self::Failed`] from an [`ActorError`], preserving exact `TypeId`,
  /// `type_name`, and `Display` text through [`ErrorCause::Shared`].
  pub(crate) fn from_actor_error(error: ActorError, has_death_pact: bool) -> Self {
    let resolution = HookOutcomeResolution::resolve(false, true, has_death_pact);
    let message = error.text();
    let cause_type = error.cause_type();
    Self::Failed { resolution, message, cause_type, cause: Some(error) }
  }

  /// Converts this outcome into the port's [`RunOutcome`] for
  /// `WeakActorSystem::receive_directly`.
  #[cfg(feature = "test-support")]
  pub(crate) fn into_run_outcome(self) -> RunOutcome {
    match self {
      | Self::Completed => RunOutcome::Completed,
      | Self::Failed { message, cause_type, cause, .. } => RunOutcome::Failed {
        message,
        cause_type,
        payload: cause.map(ErrorCause::from_actor_error).and_then(ErrorCause::into_payload),
      },
    }
  }
}

/// Runs a fallible actor hook `body` under `catcher` when one is present, and
/// converges both `Err(ActorError)` (in `std` and `no_std`) and caught panics
/// (in `std`) into [`HookOutcome`].
///
/// A typed actor returns a panic that it caught and did not handle as an
/// error, as after an unstash. It goes on under `catcher` as the panic it was,
/// which describes it as any other: Pekko throws the same exception again
/// (`ActorAdapter.scala:158-159`, `Supervision.scala:148-151`).
///
/// `has_death_pact` indicates whether the delivery left a `Terminated` message
/// unhandled (`DeathPactException`), which overrides either failure cause per
/// [`HookOutcomeResolution::resolve`].
pub(crate) fn run_actor_hook(
  catcher: Option<&dyn FailureCatcher>,
  has_death_pact: bool,
  body: impl FnOnce() -> Result<(), ActorError>,
) -> HookOutcome {
  let mut body = Some(body);
  let mut hook_result: Option<Result<(), ActorError>> = None;
  let caught = match catcher {
    | Some(catcher) => catcher.run(&mut || {
      if let Some(run) = body.take() {
        match run() {
          | Err(error) if error.is_undescribed_panic() => resume_panic(Box::new(error)),
          | result => hook_result = Some(result),
        }
      }
    }),
    | None => {
      if let Some(run) = body.take() {
        hook_result = Some(run());
      }
      RunOutcome::Completed
    },
  };

  let (caught_panic, panic_message, panic_type, panic_payload) = match caught {
    | RunOutcome::Completed => (false, None, "", None),
    | RunOutcome::Failed { message, cause_type, payload } => (true, message, cause_type, payload),
  };

  let returned_error = match hook_result {
    | Some(Err(error)) => Some(error),
    | Some(Ok(())) | None => None,
  };

  let resolution = HookOutcomeResolution::resolve(caught_panic, returned_error.is_some(), has_death_pact);
  match resolution {
    | HookOutcomeResolution::Completed => HookOutcome::Completed,
    | HookOutcomeResolution::Panic => HookOutcome::Failed {
      resolution,
      cause: panic_payload.map(|payload| ActorError::from_caught_panic(payload, panic_type, panic_message.as_deref())),
      message: panic_message,
      cause_type: panic_type,
    },
    | HookOutcomeResolution::ActorError => match returned_error {
      | Some(error) => HookOutcome::from_actor_error(error, false),
      | None => HookOutcome::Completed,
    },
    | HookOutcomeResolution::DeathPact => {
      if caught_panic {
        HookOutcome::Failed {
          resolution,
          cause: panic_payload
            .map(|payload| ActorError::from_caught_panic(payload, panic_type, panic_message.as_deref())),
          message: panic_message,
          cause_type: panic_type,
        }
      } else if let Some(error) = returned_error {
        HookOutcome::from_actor_error(error, true)
      } else {
        HookOutcome::Completed
      }
    },
  }
}
