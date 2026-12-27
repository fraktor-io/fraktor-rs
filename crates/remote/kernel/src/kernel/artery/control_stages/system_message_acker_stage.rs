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

//! Per-origin cumulative replies (SystemMessageDelivery.scala:342-420).

use alloc::boxed::Box;
use core::marker::PhantomData;

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

use crate::kernel::system_message::{acker::SystemMessageAcker, delivery::DeliveryItem, SystemMessageReply};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type SendControl = dyn Fn(u64, SystemMessageReply) + Send + Sync;

/// Delivers the contiguous prefix from each sender and sends replies on its control stream. A message
/// without a sequence number passes and gets no reply.
pub struct SystemMessageAckerStage<M> {
  local: u64,
  send: Arc<SendControl>,
  marker: PhantomData<fn(M)>,
}

impl<M> SystemMessageAckerStage<M> {
  /// Identifies replies with `local` and routes them to the originating system via `send`.
  #[must_use]
  pub fn new(local: u64, send: impl Fn(u64, SystemMessageReply) + Send + Sync + 'static) -> Self {
    Self { local, send: Arc::from(Box::new(send) as Box<SendControl>), marker: PhantomData }
  }
}

struct Receive<M> {
  acker: SystemMessageAcker,
  local: u64,
  send: Arc<SendControl>,
  marker: PhantomData<fn(M)>,
}

struct Pull;

impl OutHandler for Pull {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

impl<M: Send + 'static> InHandler for Receive<M> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let (origin, item) = cx.grab::<(u64, DeliveryItem<M>)>(IN)?;
    let envelope = match item {
      | DeliveryItem::Sequenced(envelope) => envelope,
      | DeliveryItem::Unsequenced(message) => return cx.push(OUT, message).map_err(StreamError::from_protocol),
    };
    let receipt = self
      .acker
      .receive(origin, envelope.seq_no())
      .ok_or_else(|| StreamError::from_message("system message sequence exhausted"))?;
    (self.send)(origin, SystemMessageReply::new(receipt.reply_kind(), self.local, receipt.reply_seq()));
    if receipt.delivered() {
      cx.push(OUT, envelope.into_payload()).map_err(StreamError::from_protocol)
    } else {
      cx.pull(IN).map_err(StreamError::from_protocol)
    }
  }
}

impl<M: Send + 'static> FlowStage for SystemMessageAckerStage<M> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new([input].into(), [output].into());
    logic.set_attributes(cx.inherited());

    logic.set_label("SystemMessageAcker");
    let receive = Receive::<M> {
      acker: SystemMessageAcker::new(),
      local: self.local,
      send: self.send.clone(),
      marker: PhantomData,
    };
    logic.set_in_handler(0, Box::new(receive));
    logic.set_out_handler(0, Box::new(Pull));
    Ok((logic, NotUsed))
  }
}

impl<M: Send + 'static> TypedFlowStage for SystemMessageAckerStage<M> {
  type In = (u64, DeliveryItem<M>);
  type Out = M;
}
