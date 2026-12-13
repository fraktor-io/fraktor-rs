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

//! `wireTap(f)` operator (`Flow.scala:1139-1155`).

use alloc::{boxed::Box, vec};

use fraktor_stream_kernel_domain::supervision::SupervisionOutcome;

use super::{FlowStage, PullUpstreamOutHandler};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
};

type TapFn<T> = Box<dyn FnMut(&T) + Send>;

/// Passes each element to a side-effect procedure without letting its failure fail the stream.
///
/// Under the inherited supervision strategy, `Resume`/`Restart` keep calling the procedure, while
/// `Stop` or a panicking decider detaches only the tap; the main flow always continues.
pub struct WireTapStage<T> {
  f: TapFn<T>,
  attributes: Attributes,
}

impl<T: Send + 'static> WireTapStage<T> {
  /// Creates a `wireTap(f)` operator.
  #[must_use]
  pub fn new(f: impl FnMut(&T) + Send + 'static) -> Self {
    Self { f: Box::new(f), attributes: Attributes::none() }
  }

  /// Adds `attributes` to this operator.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

struct WireTapInHandler<T> {
  f: Option<TapFn<T>>,
  decider: SupervisionDecider,
}

impl<T: Send + 'static> InHandler for WireTapInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    if let Some(f) = self.f.as_mut() {
      // `wireTap(f)` is `wireTap(Sink.foreach(f))`: `Resume`/`Restart` keep the tap, `Stop`
      // detaches only the tap branch and the main flow goes on. A panicking decider fails the tap
      // branch like `Stop`, so it also only detaches the tap.
      if let Err(error) = StreamError::catching(|| f(&elem)) {
        let decider = &self.decider;
        let keep = matches!(
          StreamError::catching(|| decider.resolve_outcome(&error)),
          Ok(SupervisionOutcome::DropAndPull | SupervisionOutcome::ResetAndPull)
        );
        if !keep {
          self.f = None;
        }
      }
    }
    cx.push(OutletId::new(0), elem).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> FlowStage for WireTapStage<T> {
  fn create_logic(self: Box<Self>, in_conn: usize, out_conn: usize, inherited: &Attributes) -> StageLogic {
    let effective = inherited.and(&self.attributes);
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("wireTap");
    logic.set_cancellation_strategy(effective.effective_cancellation_strategy());
    logic.set_in_handler(0, Box::new(WireTapInHandler { f: Some(self.f), decider: effective.supervision_decider() }));
    logic.set_out_handler(0, Box::new(PullUpstreamOutHandler));
    logic
  }
}
