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

//! Payload decoding within an inbound lane (Codecs.scala:671-710).

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

use alloc::boxed::Box;

use fraktor_remote_kernel_domain::{envelope_header::FixedHeader, framing::FrameLength};
use fraktor_remote_port::RemoteSerializerPort;

use super::encoder_stage as logic;
use crate::kernel::{
  envelope::{HeaderRef, LaneEnvelope, PooledFrame},
  instrument::{InstrumentedMessage, MetadataEntries, RemoteInstruments, RemoteMessage},
};

/// Rebuilds messages inside one lane, returning the frame even when a callback unwinds.
pub struct DeserializerStage<M, S> {
  serializer: S,
  instruments: Box<dyn Fn() -> RemoteInstruments<M> + Send + Sync>,
}

impl<M, S> DeserializerStage<M, S> {
  /// Creates a lane with its own serializer.
  #[must_use]
  pub fn new(serializer: S) -> Self {
    Self { serializer, instruments: Box::new(|| RemoteInstruments::none()) }
  }

  /// Builds receive instruments for each materialization.
  #[must_use]
  pub fn with_instruments(mut self, factory: impl Fn() -> RemoteInstruments<M> + Send + Sync + 'static) -> Self {
    self.instruments = Box::new(factory);
    self
  }
}

fn path(reference: &Option<HeaderRef>) -> Option<&str> {
  match reference {
    | Some(HeaderRef::Literal(path)) => Some(path),
    | _ => None,
  }
}

impl<M, S> FlowStage for DeserializerStage<M, S>
where
  M: Send + 'static,
  S: RemoteSerializerPort<M> + Clone + Send + Sync + 'static,
{
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let serializer = self.serializer.clone();
    let mut instruments = (self.instruments)();
    Ok(logic::stage("Artery.Deserializer", input, output, cx, move |env: LaneEnvelope<PooledFrame>, cx| {
      let start = instruments.start_time();
      let decoded = match &env.header.manifest {
        | HeaderRef::Literal(text) => {
          env.payload().and_then(|payload| serializer.deserialize(env.header.serializer, text, payload))
        },
        | HeaderRef::Compressed(_) => None,
      };
      let output = decoded.map(|message| {
        let instrumented = InstrumentedMessage {
          recipient: path(&env.header.recipient),
          sender: path(&env.header.sender),
          message: RemoteMessage::User(&message),
        };
        if let Some(entries) = &env.header.metadata {
          let start = FrameLength::WIDTH + FixedHeader::WIDTH + 4;
          let rest = env.message.bytes().get(start..).unwrap_or_default();
          instruments.deserialize(&instrumented, MetadataEntries::new(rest, entries.len()));
        }
        instruments.message_received(
          &instrumented,
          env.message.bytes().len() - FrameLength::WIDTH,
          instruments.time_since(start),
        );
        env.with_message(message)
      });
      logic::forward(cx, output)
    }))
  }
}

impl<M, S> TypedFlowStage for DeserializerStage<M, S>
where
  M: Send + 'static,
  S: RemoteSerializerPort<M> + Clone + Send + Sync + 'static,
{
  type In = LaneEnvelope<PooledFrame>;
  type Out = LaneEnvelope<M>;
}
