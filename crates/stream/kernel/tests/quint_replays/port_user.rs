// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A stage that does at each of its ports only what a test tells it, and shows what it sees there.

use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// What the stage does next.
pub(crate) enum Act {
  Ask,
  CancelWithoutCause,
  Give(u32),
  Complete,
  Fail(StreamError),
}

/// What the stage has seen. The two sides are independent of each other.
#[derive(Default)]
pub(crate) struct Sight {
  /// The elements that it has got.
  pub(crate) got: usize,
  /// How its input ended: "completed", "failed" or, by itself, "left".
  pub(crate) input_end: Option<&'static str>,
  /// Its output has a demand.
  pub(crate) asked: bool,
  /// How its output ended: "cancelled" or, by itself, "ended".
  pub(crate) output_end: Option<&'static str>,
}

/// The stage and the hand of the test that moves it. It is materialized once.
#[derive(Clone, Default)]
pub(crate) struct PortUser(Arc<Mutex<Sight>>);

impl PortUser {
  pub(crate) fn sight(&self) -> MutexGuard<'_, Sight> {
    self.0.lock().expect("sight")
  }

  /// Does `act` at a port of the stage that `cx` belongs to.
  pub(crate) fn perform(&self, cx: &mut StageContext<'_>, act: Act) -> Result<(), StreamError> {
    match act {
      | Act::Ask => cx.pull(IN).map_err(StreamError::from_protocol)?,
      | Act::CancelWithoutCause => {
        self.sight().input_end = Some("left");
        cx.cancel(IN, None);
      },
      | Act::Give(element) => {
        self.sight().asked = false;
        cx.push(OUT, element).map_err(StreamError::from_protocol)?;
      },
      | Act::Complete => {
        self.sight().output_end = Some("ended");
        cx.complete(OUT);
      },
      | Act::Fail(error) => {
        self.sight().output_end = Some("ended");
        cx.fail(OUT, error);
      },
    }
    Ok(())
  }

  /// A stage without a materializer. The test moves it with [`Self::perform`].
  pub(crate) fn logic(&self, inlets: Vec<usize>, outlets: Vec<usize>) -> StageLogic {
    let (has_inlet, has_outlet) = (!inlets.is_empty(), !outlets.is_empty());
    let mut logic = StageLogic::new(inlets, outlets);
    if has_inlet {
      logic.set_in_handler(0, Box::new(self.clone()));
    }
    if has_outlet {
      logic.set_out_handler(0, Box::new(self.clone()));
    }
    logic
  }
}

impl InHandler for PortUser {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<u32>(IN)?;
    self.sight().got += 1;
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.sight().input_end = Some("completed");
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.sight().input_end = Some("failed");
    Ok(())
  }
}

impl OutHandler for PortUser {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.sight().asked = true;
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.sight().output_end = Some("cancelled");
    Ok(())
  }
}
