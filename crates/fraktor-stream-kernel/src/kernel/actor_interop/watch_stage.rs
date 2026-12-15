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

//! `Flow.watch` (`Watch`, `Ops.scala:1609-1637`).

use alloc::{boxed::Box, vec};
use core::marker::PhantomData;

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, Terminated};
use fraktor_stream_kernel_domain::actor_interop::WatchedStageKind;

use crate::kernel::{
  error::{StreamError, WatchedActorTerminatedError},
  operators::{FlowStage, PullUpstreamOutHandler, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  stage_actor::StageActorReceive,
  traversal::NotUsed,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const LABEL: &str = "Watch";

/// Passes elements through unchanged while `target` is alive and fails the stream with
/// [`WatchedActorTerminatedError`] when `target` terminates before upstream completes
/// (`Flow.watch`, `Ops.scala:1609-1637`).
pub struct WatchStage<T> {
  target: ActorRef,
  _element: PhantomData<fn(T) -> T>,
}

impl<T> Clone for WatchStage<T> {
  fn clone(&self) -> Self {
    Self { target: self.target.clone(), _element: PhantomData }
  }
}

impl<T: Send + 'static> WatchStage<T> {
  /// Creates a reusable `Flow.watch(target)` stage.
  #[must_use]
  pub const fn new(target: ActorRef) -> Self {
    Self { target, _element: PhantomData }
  }
}

struct WatchInHandler<T> {
  _element: PhantomData<fn(T) -> T>,
}

impl<T: Send + 'static> InHandler for WatchInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    cx.push(OUT, element).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> TypedFlowStage for WatchStage<T> {
  type In = T;
  type Out = T;
}

impl<T: Send + 'static> FlowStage for WatchStage<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label(LABEL);
    logic.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    let target = self.target.clone();
    logic.set_pre_start(move |cx| {
      let watched = target.clone();
      cx.get_stage_actor(StageActorReceive::new(move |cx, _sender, message| {
        if message.downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &watched) {
          cx.fail_stage(StreamError::from_error(WatchedActorTerminatedError::for_kind(
            WatchedStageKind::Watch,
            watched.clone(),
          )));
        }
        Ok(())
      }))?;
      if let Some(actor) = cx.stage_actor() {
        actor.watch(&target);
      }
      Ok(())
    });
    logic.set_in_handler(IN.index(), Box::new(WatchInHandler::<T> { _element: PhantomData }));
    logic.set_out_handler(OUT.index(), Box::new(PullUpstreamOutHandler));
    Ok((logic, NotUsed))
  }
}
