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

//! Stream supervision decider function wrapper (`Supervision.Decider`).

use alloc::boxed::Box;

use fraktor_stream_kernel_domain::supervision::{SupervisionDirective, SupervisionOutcome};

use crate::kernel::{error::StreamError, sync::Arc};

type DeciderFn = dyn Fn(&StreamError) -> SupervisionDirective + Send + Sync;

/// The built-in deciders are values, as Pekko has one instance of each for all streams
/// (`Supervision.scala:70,83,96`); only a user decider is on the heap.
#[derive(Clone)]
enum DeciderKind {
  Stop,
  Resume,
  Restart,
  Custom(Arc<DeciderFn>),
}

/// Decider mapping a [`StreamError`] to a [`SupervisionDirective`] (`Supervision.scala:65-99`).
#[derive(Clone)]
pub struct SupervisionDecider {
  kind: DeciderKind,
}

impl SupervisionDecider {
  /// Wraps a user decider closure.
  #[must_use]
  pub fn new(decider: impl Fn(&StreamError) -> SupervisionDirective + Send + Sync + 'static) -> Self {
    Self { kind: DeciderKind::Custom(Arc::from(Box::new(decider) as Box<DeciderFn>)) }
  }

  /// Returns the Pekko `Supervision.stoppingDecider` (`Supervision.scala:70`).
  #[must_use]
  pub const fn stopping() -> Self {
    Self { kind: DeciderKind::Stop }
  }

  /// Returns the Pekko `Supervision.resumingDecider` (`Supervision.scala:83`).
  #[must_use]
  pub const fn resuming() -> Self {
    Self { kind: DeciderKind::Resume }
  }

  /// Returns the Pekko `Supervision.restartingDecider` (`Supervision.scala:96`).
  #[must_use]
  pub const fn restarting() -> Self {
    Self { kind: DeciderKind::Restart }
  }

  /// Returns the decider installed by `onErrorContinue` (`Flow.scala:1021-1059`): matching
  /// errors are passed to `consumer` and resumed, the others stop the stage.
  #[must_use]
  pub fn on_error_continue(
    predicate: impl Fn(&StreamError) -> bool + Send + Sync + 'static,
    consumer: impl Fn(&StreamError) + Send + Sync + 'static,
  ) -> Self {
    Self::new(move |error| {
      if predicate(error) {
        consumer(error);
        SupervisionDirective::Resume
      } else {
        SupervisionDirective::Stop
      }
    })
  }

  /// Evaluates the decider on `error`.
  #[must_use]
  pub fn decide(&self, error: &StreamError) -> SupervisionDirective {
    match &self.kind {
      | DeciderKind::Stop => SupervisionDirective::Stop,
      | DeciderKind::Resume => SupervisionDirective::Resume,
      | DeciderKind::Restart => SupervisionDirective::Restart,
      | DeciderKind::Custom(decider) => decider(error),
    }
  }

  /// Returns whether this is the built-in [`stopping`](Self::stopping) decider, which holds nothing.
  pub(crate) const fn is_stopping(&self) -> bool {
    matches!(self.kind, DeciderKind::Stop)
  }

  /// Evaluates the decider and resolves it to a deterministic [`SupervisionOutcome`].
  #[must_use]
  pub fn resolve_outcome(&self, error: &StreamError) -> SupervisionOutcome {
    SupervisionOutcome::resolve(self.decide(error))
  }

  /// Returns `true` when the decider keeps the stage alive (`Resume` or `Restart`).
  #[must_use]
  pub fn keeps_stage_open(&self, error: &StreamError) -> bool {
    matches!(self.resolve_outcome(error), SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull)
  }
}

impl Default for SupervisionDecider {
  fn default() -> Self {
    Self::stopping()
  }
}
