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

//! A deserialized message before dispatch.
use alloc::{boxed::Box, vec};
use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
};

/// An inbound envelope with resolved actor references.
pub struct HandshakeEnvelope {
  /// Incarnation carried in the wire header.
  pub origin_uid: u64,
  /// Actor to receive acknowledgements.
  pub sender: Option<ActorRef>,
  /// Destination of messages that pass both gates.
  pub recipient: Option<ActorRef>,
  /// Deserialized payload, including protocol messages.
  pub message: Message,
}

struct Demand;

impl OutHandler for Demand {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

pub(super) const IN: InletId = InletId::new(0);
pub(super) const OUT: OutletId = OutletId::new(0);

pub(super) fn filter(
  label: &str,
  input: usize,
  output: usize,
  cx: &CreateContext<'_>,
  handler: impl InHandler + 'static,
) -> StageLogic {
  let mut logic = StageLogic::new(vec![input], vec![output]);
  logic.set_attributes(cx.inherited());
  logic.set_label(label);
  logic.set_in_handler(0, Box::new(handler));
  logic.set_out_handler(0, Box::new(Demand));
  logic
}
