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

//! What the `collect` operators do when their partial function fails (`Ops.scala:255-266`).

use fraktor_stream_domain::supervision::SupervisionOutcome;

use super::PartialFunction;
use crate::kernel::{error::StreamError, shape::InletId, stage::StageContext, supervision::SupervisionDecider};

/// A partial function in a running operator, and the decider about its failures.
pub(crate) struct SupervisedPartial<In, Out> {
  partial: PartialFunction<In, Out>,
  decider: SupervisionDecider,
  /// False when the decider always stops: then a panic goes to the interpreter, which fails the stage.
  catches_panics: bool,
}

impl<In: Send + 'static, Out: Send + 'static> SupervisedPartial<In, Out> {
  pub(super) const fn new(
    partial: PartialFunction<In, Out>,
    decider: SupervisionDecider,
    catches_panics: bool,
  ) -> Self {
    Self { partial, decider, catches_panics }
  }

  /// Applies the function to the element of `inlet`, and passes its answer to `behind`.
  ///
  /// A failure does not reach `behind`. It fails the stage under `Stop`, and otherwise the element is dropped
  /// and `inlet` is pulled again.
  pub(crate) fn on_push(
    &self,
    inlet: InletId,
    cx: &mut StageContext<'_>,
    behind: impl FnOnce(&mut StageContext<'_>, Option<Out>) -> Result<(), StreamError>,
  ) -> Result<(), StreamError> {
    let element = cx.grab::<In>(inlet)?;
    let answer = if self.catches_panics {
      StreamError::catching(|| self.partial.apply(element)).unwrap_or_else(Err)
    } else {
      self.partial.apply(element)
    };
    match answer {
      | Ok(answer) => behind(cx, answer),
      | Err(error) => match self.decider.resolve_outcome(&error) {
        | SupervisionOutcome::FailStage => {
          cx.fail_stage(error);
          Ok(())
        },
        | SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull => {
          cx.pull(inlet).map_err(StreamError::from_protocol)
        },
      },
    }
  }
}
