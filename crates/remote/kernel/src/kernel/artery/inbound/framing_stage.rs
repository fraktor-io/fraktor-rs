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

//! The frames of a connection as a stage (`TcpFraming.scala:73-131`).

use alloc::{boxed::Box, format, vec::Vec};

use fraktor_actor_kernel::kernel::{
  bytes::byte_string::ByteString,
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_kernel_domain::framing::{FrameLimits, TcpMagic};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

use super::StreamFrame;
use crate::kernel::{
  framing::{FramingError, FramingPhase, TcpFramingDecoder},
  sync::LockCell,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Cuts the frames from the bytes of one connection. A connection that breaks the format fails.
pub(crate) struct FramingStage {
  magics: Vec<TcpMagic>,
  limits: FrameLimits,
}

impl FramingStage {
  pub(crate) const fn new(magics: Vec<TcpMagic>, limits: FrameLimits) -> Self {
    Self { magics, limits }
  }
}

type Decoder = Arc<LockCell<TcpFramingDecoder>>;

struct Read(Decoder);
struct Emit(Decoder);

enum Next {
  Frame(StreamFrame),
  Bytes,
  End,
}

fn failed(error: FramingError) -> StreamError {
  StreamError::from_message(format!("Framing of an inbound connection failed: {error:?}"))
}

/// Releases the frame that downstream has taken, if there is one, and looks for the next.
fn next(decoder: &mut TcpFramingDecoder) -> Result<Next, FramingError> {
  decoder.consume_frame()?;
  if let Some(frame) = decoder.poll_frame()? {
    let bytes = ByteString::from_array(frame.bytes, 0, frame.bytes.len());
    return Ok(Next::Frame(StreamFrame { stream: frame.stream, bytes }));
  }
  Ok(if decoder.phase() == FramingPhase::Closed { Next::End } else { Next::Bytes })
}

fn advance(decoder: &Decoder, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  match decoder.with(next).map_err(failed)? {
    | Next::Frame(frame) => cx.push(OUT, frame).map_err(StreamError::from_protocol),
    | Next::Bytes => cx.pull(IN).map_err(StreamError::from_protocol),
    | Next::End => {
      cx.complete_stage();
      Ok(())
    },
  }
}

impl InHandler for Read {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let bytes = cx.grab::<ByteString>(IN)?.to_vec();
    self.0.with(|decoder| decoder.offer(&bytes)).map_err(failed)?;
    advance(&self.0, cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let is_closed = self.0.with(|decoder| decoder.end_of_input().map(|()| decoder.phase() == FramingPhase::Closed));
    // Frames that wait for downstream go first.
    if is_closed.map_err(failed)? {
      cx.complete_stage();
    }
    Ok(())
  }
}

impl OutHandler for Emit {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    advance(&self.0, cx)
  }
}

impl FlowStage for FramingStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let decoder = TcpFramingDecoder::new(&self.magics, self.limits);
    let decoder = Arc::new(LockCell::new(SpinLockFactory.new_lock(), decoder));
    let mut logic = StageLogic::new([in_conn].into(), [out_conn].into());
    logic.set_label("TcpFraming");
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(IN.index(), Box::new(Read(Arc::clone(&decoder))));
    logic.set_out_handler(OUT.index(), Box::new(Emit(decoder)));
    Ok((logic, NotUsed))
  }
}

impl TypedFlowStage for FramingStage {
  type In = ByteString;
  type Out = StreamFrame;
}
