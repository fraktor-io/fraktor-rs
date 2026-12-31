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

//! Reusable `Source.maybe` (`MaybeSource.scala:30-95`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::marker::PhantomData;

use super::MaybePromise;
use crate::kernel::{
  error::{AbruptStageTerminationError, StreamError},
  operators::SourceStage,
  shape::OutletId,
  stage::{CreateContext, OutHandler, StageContext, StageLogic},
  sync::{Arc, LockCell},
};

/// A source that emits at most one element supplied through its materialized [`MaybePromise`].
pub struct MaybeSource<T> {
  _element: PhantomData<fn() -> T>,
}

impl<T> Clone for MaybeSource<T> {
  fn clone(&self) -> Self {
    Self { _element: PhantomData }
  }
}

impl<T> Default for MaybeSource<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T> MaybeSource<T> {
  /// Creates a reusable `Source.maybe`.
  #[must_use]
  pub const fn new() -> Self {
    Self { _element: PhantomData }
  }
}

struct MaybeOutHandler<T> {
  pending: Arc<LockCell<Option<T>>>,
  promise: MaybePromise<T>,
}

impl<T: Send + 'static> OutHandler for MaybeOutHandler<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if let Some(element) = self.pending.with(Option::take) {
      cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)?;
      cx.complete_stage();
    }
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.promise.complete_empty_from_stage();
    cx.cancel_stage(cause);
    Ok(())
  }
}

impl<T: Send + 'static> SourceStage for MaybeSource<T> {
  type Mat = MaybePromise<T>;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), vec![out_conn]);
    logic.set_label("maybeSource");
    logic.set_attributes(cx.inherited());
    let pending: Arc<LockCell<Option<T>>> = Arc::new(LockCell::new(None));
    let pending_cb = pending.clone();
    let callback = logic.async_callback(move |stage_cx, outcome: Result<Option<T>, StreamError>| {
      match outcome {
        | Ok(Some(element)) => {
          if stage_cx.is_available_out(OutletId::new(0)) {
            stage_cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)?;
            stage_cx.complete_stage();
          } else if !stage_cx.is_closed_out(OutletId::new(0)) {
            let previous = pending_cb.with(|slot| slot.replace(element));
            StreamError::run_cleanup(move || previous);
          }
        },
        | Ok(None) => {
          stage_cx.complete_stage();
        },
        | Err(error) => {
          stage_cx.fail_stage(error);
        },
      }
      Ok(())
    });
    let promise = MaybePromise::new(callback);
    let stop_promise = promise.clone();
    let stop_pending = pending.clone();
    logic.set_post_stop(move || {
      let leftover = stop_pending.with(Option::take);
      StreamError::run_cleanup(move || leftover);
      stop_promise.abort_from_post_stop(StreamError::from_error(AbruptStageTerminationError::new("maybeSource")));
    });
    logic.set_out_handler(0, Box::new(MaybeOutHandler { pending, promise: promise.clone() }));
    Ok((logic, promise))
  }
}
