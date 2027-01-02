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

use core::error::Error;

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::WeakActorSystem, address::AddressDisplay, supervision::ActorError,
};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_remote_domain::{envelope_header::FixedHeader, framing::FrameLength};
use fraktor_remote_port::RemoteSerializerPort;

use super::{codec_failure::CodecFailure, encoder_stage as logic};
use crate::kernel::{
  envelope::{EnvelopeError, HeaderRef, LaneEnvelope, PooledFrame},
  instrument::{InstrumentedMessage, MetadataEntries, RemoteInstruments, RemoteMessage},
  serialization::SerializerFailure,
};

/// Rebuilds messages inside one lane, returning the frame even when a callback unwinds.
///
/// It logs each frame that the serializer cannot read to the event stream, with the error or the panic of the
/// serializer as the cause, and goes on.
pub struct DeserializerStage<M, S> {
  system: WeakActorSystem,
  serializer: S,
  instruments: Box<dyn Fn() -> RemoteInstruments<M> + Send + Sync>,
}

impl<M, S> DeserializerStage<M, S> {
  /// Creates a lane with its own serializer, which reports to the event stream of `system`.
  #[must_use]
  pub fn new(system: WeakActorSystem, serializer: S) -> Self {
    Self { system, serializer, instruments: Box::new(|| RemoteInstruments::none()) }
  }

  /// Builds receive instruments for each materialization.
  #[must_use]
  pub fn with_instruments(mut self, factory: impl Fn() -> RemoteInstruments<M> + Send + Sync + 'static) -> Self {
    self.instruments = Box::new(factory);
    self
  }
}

// Codecs.scala:695-706.
fn report(system: &WeakActorSystem, envelope: &LaneEnvelope<PooledFrame>, error: ActorError) {
  let from = envelope
    .association
    .as_ref()
    .map_or_else(|| String::from("unknown"), |peer| AddressDisplay::new(peer.remote().address()).to_string());
  let manifest = match &envelope.header.manifest {
    | HeaderRef::Literal(text) => text.to_string(),
    | HeaderRef::Compressed(id) => format!("compressed {id}"),
  };
  let serializer = envelope.header.serializer;
  let text =
    format!("Failed to deserialize message from [{from}] with serializer id [{serializer}] and manifest [{manifest}].");
  CodecFailure::new(error).report(system, "Artery.Deserializer", &text);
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
  S: RemoteSerializerPort<M, Error: Error + Send + Sync + 'static> + Clone + Send + Sync + 'static,
{
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let system = self.system.clone();
    let serializer = self.serializer.clone();
    let mut instruments = (self.instruments)();
    Ok(logic::stage("Artery.Deserializer", input, output, cx, move |env: LaneEnvelope<PooledFrame>, cx| {
      let start = instruments.start_time();
      let mut read = |manifest: &str, payload: &[u8]| {
        // The message may panic in its `Drop` too, and an instrument may panic while it is there.
        let message = DropOneByOne(Some(serializer.deserialize(env.header.serializer, manifest, payload)?));
        let Some(user) = message.as_ref() else { return Ok(message) };
        let instrumented = InstrumentedMessage {
          recipient: path(&env.header.recipient),
          sender: path(&env.header.sender),
          message: RemoteMessage::User(user),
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
        Ok(message)
      };
      let decoded = match (&env.header.manifest, env.payload()) {
        | (HeaderRef::Compressed(_), _) => Err(ActorError::from(EnvelopeError::UnknownManifest)),
        | (_, None) => Err(ActorError::from(EnvelopeError::TruncatedSection)),
        | (HeaderRef::Literal(manifest), Some(payload)) => {
          SerializerFailure::<S::Error>::catching(|| read(manifest, payload)).map_err(SerializerFailure::into_error)
        },
      };
      let output = match decoded {
        | Ok(message) => message.into_inner().map(|message| env.with_message(message)),
        | Err(error) => {
          report(&system, &env, error);
          None
        },
      };
      logic::forward(cx, output)
    }))
  }
}

impl<M, S> TypedFlowStage for DeserializerStage<M, S>
where
  M: Send + 'static,
  S: RemoteSerializerPort<M, Error: Error + Send + Sync + 'static> + Clone + Send + Sync + 'static,
{
  type In = LaneEnvelope<PooledFrame>;
  type Out = LaneEnvelope<M>;
}
