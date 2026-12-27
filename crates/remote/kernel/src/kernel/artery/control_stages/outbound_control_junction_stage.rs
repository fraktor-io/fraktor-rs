// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A single queue shared by the inlet and the asynchronous control producer
//! (Control.scala:195-258).

use alloc::boxed::Box;
use core::marker::PhantomData;

use fraktor_actor_kernel::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_kernel_domain::artery_control_stage::{next_outbound_slot, OutboundControlPick};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
};

use super::handles::OutboundControlIngress;
use crate::kernel::{
  control_junction::{JunctionMessage, OutboundControlAction, OutboundControlJunction},
  sync::LockCell,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Injects control traffic before pulling more ordinary messages.
pub struct OutboundControlJunctionStage<M> {
  capacity: usize,
  marker: PhantomData<fn(M)>,
}

impl<M> OutboundControlJunctionStage<M> {
  /// Bounds control offers that arrive without demand. An outstanding inlet push is always
  /// retained.
  #[must_use]
  pub const fn new(capacity: usize) -> Self {
    Self { capacity, marker: PhantomData }
  }
}

struct Junction<M>(Arc<LockCell<OutboundControlJunction<M>>>);

fn emit<M: Send + 'static>(cx: &mut StageContext<'_>, action: OutboundControlAction<M>) -> Result<(), StreamError> {
  if let OutboundControlAction::Emit(message) = action {
    cx.push(OUT, message).map_err(StreamError::from_protocol)?;
  }
  Ok(())
}

impl<M: Send + 'static> InHandler for Junction<M> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let message = cx.grab::<M>(IN)?;
    emit(cx, self.0.with(|junction| junction.on_push(message)))
  }
}

impl<M: Send + 'static> OutHandler for Junction<M> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let queued = self.0.with(|junction| junction.request(1).pop());
    // An inlet push already in flight can join the same queue behind a control.
    let control = queued.as_ref().is_some_and(JunctionMessage::is_control);
    let available = queued.is_some() || cx.is_available_in(IN);
    match (next_outbound_slot(control, available), queued) {
      | (OutboundControlPick::EmitControl | OutboundControlPick::EmitSysMsg, Some(item)) => {
        cx.push(OUT, item).map_err(StreamError::from_protocol)
      },
      | (OutboundControlPick::EmitSysMsg, None) => self.on_push(cx),
      | (OutboundControlPick::Wait, _) if !cx.has_been_pulled(IN) => cx.pull(IN).map_err(StreamError::from_protocol),
      | (OutboundControlPick::Wait, _) => Ok(()),
      | (OutboundControlPick::EmitControl, None) => Err(StreamError::from_message("missing queued control")),
    }
  }
}

impl<M: Send + 'static> FlowStage for OutboundControlJunctionStage<M> {
  type Mat = OutboundControlIngress<M>;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new([input].into(), [output].into());
    logic.set_attributes(cx.inherited());

    logic.set_label("OutboundControlJunction");
    let queue = Arc::new(LockCell::new(SpinLockFactory.new_lock(), OutboundControlJunction::new(self.capacity)));
    let control = queue.clone();
    let ingress = logic
      .async_callback(move |cx, message| emit(cx, control.with(|junction| junction.send_control_message(message))));
    logic.set_in_handler(0, Box::new(Junction(queue.clone())));
    logic.set_out_handler(0, Box::new(Junction(queue.clone())));
    logic.set_post_stop(move || drop(queue.with(OutboundControlJunction::stop)));
    Ok((logic, OutboundControlIngress::new(ingress)))
  }
}

impl<M: Send + 'static> TypedFlowStage for OutboundControlJunctionStage<M> {
  type In = M;
  type Out = JunctionMessage<M>;
}
