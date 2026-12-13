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

//! `recover` operator (`Ops.scala:279-326`).

use alloc::{boxed::Box, vec};

use super::{FlowStage, PullUpstreamOutHandler};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, StageContext, StageLogic},
};

type RecoverFn<T> = Box<dyn FnMut(&StreamError) -> Option<T> + Send>;

/// Emits one replacement element for a matching upstream failure, then completes.
///
/// `pf` returns `None` when it does not match; the original failure then propagates. A panic
/// inside `pf` fails the stream with that panic (`FlowRecoverSpec`).
pub struct RecoverStage<T> {
  pf: RecoverFn<T>,
  attributes: Attributes,
}

impl<T: Send + 'static> RecoverStage<T> {
  /// Creates a `recover` operator (`Flow.recover`).
  #[must_use]
  pub fn new(pf: impl FnMut(&StreamError) -> Option<T> + Send + 'static) -> Self {
    Self { pf: Box::new(pf), attributes: Attributes::none() }
  }

  /// Adds `attributes` to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct RecoverInHandler<T> {
  pf: RecoverFn<T>,
}

impl<T: Send + 'static> InHandler for RecoverInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    cx.push(OutletId::new(0), elem).map_err(StreamError::from_protocol)
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let pf = &mut self.pf;
    match StreamError::catching(|| pf(&error)) {
      | Ok(Some(replacement)) => {
        cx.emit(OutletId::new(0), replacement).map_err(StreamError::from_protocol)?;
        cx.complete_stage();
      },
      | Ok(None) => cx.fail_stage(error),
      | Err(panic) => cx.fail_stage(panic),
    }
    Ok(())
  }
}

impl<T: Send + 'static> FlowStage for RecoverStage<T> {
  fn create_logic(self: Box<Self>, in_conn: usize, out_conn: usize, inherited: &Attributes) -> StageLogic {
    let effective = inherited.and(&self.attributes);
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("recover");
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(RecoverInHandler { pf: self.pf }));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    logic
  }
}
