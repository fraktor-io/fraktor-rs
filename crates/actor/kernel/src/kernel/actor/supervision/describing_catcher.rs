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

//! A failure catcher that names the values its inner catcher cannot.

use alloc::boxed::Box;
use alloc::string::String;
use core::any::Any;
use core::mem::ManuallyDrop;

use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};

use crate::kernel::actor::supervision::{ActorError, FailureDescriptions};
use crate::kernel::sync::Arc;

/// Runs work under the boundary's catcher and fills in the text and the type
/// name of a payload that catcher could not read.
///
/// The catcher lives in the adaptor and reads only string payloads. The
/// system wraps it once, when it is installed, so every failure it reports
/// carries what [`FailureDescriptions`] knows, as Pekko's `Error` carries
/// `getMessage` and the class of the cause.
pub(crate) struct DescribingCatcher {
  inner: Arc<dyn FailureCatcher>,
  descriptions: FailureDescriptions,
}

impl DescribingCatcher {
  /// Wraps `inner` so its failures are described by `descriptions`.
  pub(crate) fn wrap(inner: Arc<dyn FailureCatcher>, descriptions: FailureDescriptions) -> Arc<dyn FailureCatcher> {
    Arc::from(Box::new(Self { inner, descriptions }) as Box<dyn FailureCatcher>)
  }

  /// Describes `payload` under `inner`, so a `Display` that panics leaves the
  /// failure undescribed instead of unwinding through the caller's supervision.
  #[cold]
  #[inline(never)]
  pub(crate) fn describe_caught_failure(
    inner: &dyn FailureCatcher,
    descriptions: &FailureDescriptions,
    payload: &(dyn Any + Send),
  ) -> Option<(&'static str, String)> {
    let mut described = None;
    if let RunOutcome::Failed { payload: Some(thrown), .. } =
      inner.run(&mut || described = Self::describe_failure(descriptions, payload))
    {
      Self::drop_caught(inner, thrown);
    }
    described
  }

  /// Describes `payload`, or the failure it carries when it is a raised
  /// [`ActorError`], as when a hook returns it. A caught panic of a type that
  /// is not listed stays undescribed.
  fn describe_failure(
    descriptions: &FailureDescriptions,
    payload: &(dyn Any + Send),
  ) -> Option<(&'static str, String)> {
    let Some(error) = payload.downcast_ref::<ActorError>() else {
      return descriptions.describe(payload);
    };
    let error = error.described_by(descriptions).unwrap_or_else(|| error.clone());
    error.text().map(|text| (error.cause_type(), text))
  }

  /// Drops the value a panicking description threw under `inner`,
  /// a few times over for a value whose `Drop` panics again, and leaks what
  /// is left after that.
  fn drop_caught(inner: &dyn FailureCatcher, thrown: Box<dyn Any + Send>) {
    let mut later = thrown;
    for _ in 0..3 {
      let mut slot = Some(later);
      match inner.run(&mut || drop(slot.take())) {
        | RunOutcome::Failed { payload: Some(next), .. } => later = next,
        | RunOutcome::Completed | RunOutcome::Failed { payload: None, .. } => return,
      }
    }
    let _leaked = ManuallyDrop::new(later);
  }

  #[cold]
  #[inline(never)]
  fn describe_outcome(&self, outcome: RunOutcome) -> RunOutcome {
    match outcome {
      | RunOutcome::Failed { message: None, cause_type, payload: Some(payload) } => {
        match Self::describe_caught_failure(self.inner.as_ref(), &self.descriptions, payload.as_ref()) {
          | Some((cause_type, message)) => {
            RunOutcome::Failed { message: Some(message), cause_type, payload: Some(payload) }
          },
          | None => RunOutcome::Failed { message: None, cause_type, payload: Some(payload) },
        }
      },
      | outcome => outcome,
    }
  }
}

impl FailureCatcher for DescribingCatcher {
  #[inline]
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    match self.inner.run(body) {
      | RunOutcome::Completed => RunOutcome::Completed,
      | outcome => self.describe_outcome(outcome),
    }
  }
}
