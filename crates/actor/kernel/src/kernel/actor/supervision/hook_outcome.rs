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

use fraktor_actor_domain::supervision::HookOutcomeResolution;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};

#[cfg(feature = "test-support")]
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::{
  actor::supervision::{ActorError, DescribingCatcher, FailureDescriptions},
  execution_host::resume_panic,
};

#[cfg(test)]
#[path = "hook_outcome_test.rs"]
mod tests;

/// Failure details of a failed actor hook, boxed behind [`HookOutcome::Failed`]
/// so [`HookOutcome`] fits in a single pointer register on the hot path.
pub(crate) struct ActorHookFailure {
  /// Classification decided by [`HookOutcomeResolution::resolve`].
  #[cfg_attr(not(test), expect(dead_code, reason = "read by unit tests and MBT; executor branches on Failed fields"))]
  pub(crate) resolution: HookOutcomeResolution,
  /// Human-readable message (`Throwable.getMessage`), or `None` when a panic
  /// payload carried no text.
  pub(crate) message: Option<String>,
  /// Concrete type name (`core::any::type_name`), mirroring `Throwable.getClass`.
  pub(crate) cause_type: &'static str,
  /// The failure itself, which `FailureCause` and `Logging::Error` share.
  pub(crate) cause: Option<ActorError>,
}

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
  Failed(Box<ActorHookFailure>),
}

impl HookOutcome {
  /// Builds [`Self::Failed`] from an [`ActorError`], preserving exact `TypeId`,
  /// `type_name`, and `Display` text through [`ErrorCause::Shared`].
  pub(crate) fn from_actor_error(error: ActorError, has_death_pact: bool) -> Self {
    let resolution = HookOutcomeResolution::resolve(false, true, has_death_pact);
    let message = error.text();
    let cause_type = error.cause_type();
    Self::Failed(Box::new(ActorHookFailure { resolution, message, cause_type, cause: Some(error) }))
  }

  /// Converts this outcome into the port's [`RunOutcome`] for
  /// `WeakActorSystem::receive_directly`.
  #[cfg(feature = "test-support")]
  pub(crate) fn into_run_outcome(self) -> RunOutcome {
    match self {
      | Self::Completed => RunOutcome::Completed,
      | Self::Failed(failure) => {
        let ActorHookFailure { message, cause_type, cause, .. } = *failure;
        RunOutcome::Failed {
          message,
          cause_type,
          payload: cause.map(ErrorCause::from_actor_error).and_then(ErrorCause::into_payload),
        }
      },
    }
  }
}

/// Handles an `Err(ActorError)` returned by a hook running under a catcher.
///
/// A typed actor returns a panic that it caught and did not handle as an
/// error, as after an unstash. It goes on under `catcher` as the panic it was,
/// which describes it as any other: Pekko throws the same exception again
/// (`ActorAdapter.scala:158-159`, `Supervision.scala:148-151`).
#[cold]
#[inline(never)]
fn handle_hook_error(error: ActorError, slot: &mut Option<ActorError>) {
  if error.is_undescribed_panic() {
    resume_panic(Box::new(error));
  }
  *slot = Some(error);
}

#[cold]
#[inline(never)]
fn fail_from_actor_error(error: ActorError, has_death_pact: bool) -> HookOutcome {
  HookOutcome::from_actor_error(error, has_death_pact)
}

#[cold]
#[inline(never)]
fn fail_from_caught_panic(
  catcher: &dyn FailureCatcher,
  descriptions: Option<&FailureDescriptions>,
  caught: RunOutcome,
  returned_error: Option<ActorError>,
  has_death_pact: bool,
) -> HookOutcome {
  let RunOutcome::Failed { mut message, mut cause_type, payload } = caught else {
    return match returned_error {
      | Some(error) => HookOutcome::from_actor_error(error, has_death_pact),
      | None => HookOutcome::Completed,
    };
  };
  if let (Some(descriptions), None, Some(payload_ref)) = (descriptions, message.as_ref(), payload.as_deref()) {
    if let Some((described_type, described_message)) =
      DescribingCatcher::describe_caught_failure(catcher, descriptions, payload_ref)
    {
      cause_type = described_type;
      message = Some(described_message);
    }
  }
  let resolution = HookOutcomeResolution::resolve(true, returned_error.is_some(), has_death_pact);
  HookOutcome::Failed(Box::new(ActorHookFailure {
    resolution,
    cause: payload.map(|payload| ActorError::from_caught_panic(payload, cause_type, message.as_deref())),
    message,
    cause_type,
  }))
}

/// Runs a fallible actor hook `body` under `catcher` when one is present, and
/// converges both `Err(ActorError)` (in `std` and `no_std`) and caught panics
/// (in `std`) into [`HookOutcome`].
///
/// When `descriptions` is `Some`, an undescribed caught panic payload is
/// described lazily on the cold failure path under `catcher`, avoiding a
/// [`DescribingCatcher`] dynamic-dispatch hop on the happy path.
///
/// `has_death_pact` indicates whether the delivery left a `Terminated` message
/// unhandled (`DeathPactException`), which overrides either failure cause per
/// [`HookOutcomeResolution::resolve`].
#[inline]
pub(crate) fn run_actor_hook(
  catcher: Option<&dyn FailureCatcher>,
  descriptions: Option<&FailureDescriptions>,
  has_death_pact: bool,
  body: impl FnOnce() -> Result<(), ActorError>,
) -> HookOutcome {
  match catcher {
    | Some(catcher) => {
      let mut body = Some(body);
      let mut returned_error: Option<ActorError> = None;
      match catcher.run(&mut || {
        if let Some(run) = body.take() {
          if let Err(error) = run() {
            handle_hook_error(error, &mut returned_error);
          }
        }
      }) {
        | RunOutcome::Completed => match returned_error {
          // `HookOutcomeResolution::resolve(false, false, has_death_pact)` is
          // unconditionally `Completed` for both values of `has_death_pact`.
          | None => HookOutcome::Completed,
          | Some(error) => fail_from_actor_error(error, has_death_pact),
        },
        | failed @ RunOutcome::Failed { .. } => {
          fail_from_caught_panic(catcher, descriptions, failed, returned_error, has_death_pact)
        },
      }
    },
    | None => match body() {
      | Ok(()) => HookOutcome::Completed,
      | Err(error) => fail_from_actor_error(error, has_death_pact),
    },
  }
}
