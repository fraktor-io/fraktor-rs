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

//! Outbound serialization (Codecs.scala:126-217).

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

use super::{encode_failure_log::EncodeFailureLog, send_log::SendLog};
use alloc::boxed::Box;
use core::{any::Any, error::Error};
use fraktor_actor_kernel::kernel::{actor::actor_system::WeakActorSystem, message::Message, sync::Arc};
use fraktor_remote_domain::{
  artery_codec_stage::{on_encode_failure, EncodeFailureAction},
  envelope_header::FixedHeader,
  framing::FrameLength,
};
use fraktor_remote_port::RemoteSerializerPort;

use crate::kernel::{
  connection::{EncodeFailure, EnvelopeEncoder},
  envelope::{CodecAssociation, EnvelopeBufferPool, PooledFrame, ReusableOutboundEnvelope},
  instrument::{InstrumentedMessage, RemoteInstruments, RemoteMessage},
  serialization::{artery::SystemMessageDeliveryEnvelope, ArteryMessageSerializer, SerializerIdentities},
};

/// Serializes outbound envelopes into pooled, length-prefixed Artery frames.
///
/// It logs to the event stream why a message got no frame, with the error or the panic of the serializer as the
/// cause, and goes on. It also publishes an oversized message as `Dropped`. A system message without a frame
/// fails the stage. It logs the text of a sent message only [on request](Self::with_debug_log_send).
pub struct EncoderStage<M, S> {
  system: WeakActorSystem,
  origin_uid: u64,
  pool: Arc<EnvelopeBufferPool>,
  serializer: S,
  instruments: Box<dyn Fn() -> RemoteInstruments<M> + Send + Sync>,
  association: Arc<dyn Fn() -> Option<CodecAssociation> + Send + Sync>,
  debug_log_send: bool,
}

impl<M, S> EncoderStage<M, S> {
  /// Creates an encoder without compression or instrumentation.
  ///
  /// The serialization of `system` says which identifier marks a control message.
  #[must_use]
  pub fn new(system: WeakActorSystem, origin_uid: u64, pool: Arc<EnvelopeBufferPool>, serializer: S) -> Self {
    Self {
      system,
      origin_uid,
      pool,
      serializer,
      instruments: Box::new(|| RemoteInstruments::none()),
      association: Arc::new(|| None),
      debug_log_send: false,
    }
  }

  /// Looks up the current tables for each outbound user message.
  #[must_use]
  pub fn with_association(
    mut self,
    association: impl Fn() -> Option<CodecAssociation> + Send + Sync + 'static,
  ) -> Self {
    self.association = Arc::new(association);
    self
  }

  /// Builds instruments for each materialization.
  #[must_use]
  pub fn with_instruments(mut self, factory: impl Fn() -> RemoteInstruments<M> + Send + Sync + 'static) -> Self {
    self.instruments = Box::new(factory);
    self
  }

  /// Logs each sent message at debug level when `debug_log_send` is true, which is `log-sent-messages`
  /// (Codecs.scala:69).
  ///
  /// Whether debug logging is on is read once, when the stage starts. Without it, nothing asks a message for
  /// its text (Codecs.scala:120-124,166-171).
  #[must_use]
  pub const fn with_debug_log_send(mut self, debug_log_send: bool) -> Self {
    self.debug_log_send = debug_log_send;
    self
  }
}

impl<M, S> FlowStage for EncoderStage<M, S>
where
  M: Send + Sync + 'static,
  S: RemoteSerializerPort<M, Error: Error + Send + Sync + 'static> + Clone + Send + Sync + 'static,
{
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let encoder =
      EnvelopeEncoder { origin_uid: self.origin_uid, limit: self.pool.payload_limit().min(i32::MAX as usize) };
    let serializers = SerializerIdentities::of(&self.system)?;
    let pool = Arc::clone(&self.pool);
    let association = Arc::clone(&self.association);
    let serializer = self.serializer.clone();
    let mut instruments = (self.instruments)();
    let failures = EncodeFailureLog(self.system.clone());
    let sent = SendLog::new(&self.system);
    let (starting, debug_log_send) = (sent.clone(), self.debug_log_send);
    let (mut logic, mat) = stage("Artery.Encoder", input, output, cx, move |lease: ReusableOutboundEnvelope<M>, cx| {
      let env = lease.envelope();
      let mut frame = PooledFrame::new(Arc::clone(&pool), pool.acquire());
      let msg = env.message();
      let instrumented =
        InstrumentedMessage { recipient: env.recipient(), sender: env.sender(), message: RemoteMessage::User(msg) };
      let start = instruments.start_time();
      // Known before the serializer runs, so that each of its failures counts (Codecs.scala:176-184).
      let system = carries(msg, Message::is::<SystemMessageDeliveryEnvelope>);
      let artery = carries(msg, ArteryMessageSerializer::is_artery_message);
      let encoded = EncodeFailure::catching(|| {
        let id = serializer.identifier(msg).map_err(EncodeFailure::returned)?;
        let manifest = serializer.manifest(msg).map_err(EncodeFailure::returned)?;
        // The identifier covers a message type that does not show what it carries (Codecs.scala:131-133).
        let control = artery || id == serializers.artery();
        let metadata = instruments.serialize(&instrumented, encoder.limit.saturating_sub(FixedHeader::WIDTH + 4));
        let peer = if control { None } else { association() };
        let header = match peer {
          | Some(peer) => peer.with_compression(|tables| encoder.header(env, Some(tables), id, &manifest, metadata)),
          | None => encoder.header(env, None, id, &manifest, metadata),
        }?;
        encoder.write(&header, &serializer, msg, frame.bytes_mut())?;
        let size = frame.bytes().len() - FrameLength::WIDTH;
        instruments.message_sent(&instrumented, size, instruments.time_since(start));
        sent.sent(env);
        Ok(())
      });
      let Err(failure) = encoded else { return forward(cx, Some(frame)) };
      drop(frame);
      let is_overflow = failure.is_overflow(|error| serializer.is_overflow(error));
      match on_encode_failure(system, is_overflow) {
        | EncodeFailureAction::FailStage => return Err(failures.system(msg, failure.into_error())),
        | EncodeFailureAction::DropOversized => failures.oversized(lease.into_envelope(), encoder.limit),
        | EncodeFailureAction::LogAndContinue => failures.user(msg, failure.into_error()),
      }
      forward::<PooledFrame>(cx, None)
    });
    logic.set_pre_start(move |_| {
      starting.start(debug_log_send);
      Ok(())
    });
    Ok((logic, mat))
  }
}

impl<M, S> TypedFlowStage for EncoderStage<M, S>
where
  M: Send + Sync + 'static,
  S: RemoteSerializerPort<M, Error: Error + Send + Sync + 'static> + Clone + Send + Sync + 'static,
{
  type In = ReusableOutboundEnvelope<M>;
  type Out = PooledFrame;
}

fn carries<M: Any>(message: &M, check: impl FnOnce(&Message) -> bool) -> bool {
  (message as &dyn Any).downcast_ref::<Message>().is_some_and(check)
}

const IN: InletId = InletId::new(0);
pub(super) const OUT: OutletId = OutletId::new(0);

struct Read<F>(F);
struct Pull;

impl<F: FnMut(&mut StageContext<'_>) -> Result<(), StreamError> + Send> InHandler for Read<F> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.0)(cx)
  }
}

impl OutHandler for Pull {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

pub(super) fn stage<T: Send + 'static>(
  name: &str,
  input: usize,
  output: usize,
  cx: &CreateContext<'_>,
  mut receive: impl FnMut(T, &mut StageContext<'_>) -> Result<(), StreamError> + Send + 'static,
) -> (StageLogic, NotUsed) {
  let mut logic = StageLogic::new([input].into(), [output].into());
  logic.set_label(name);
  logic.set_attributes(cx.inherited());
  logic.set_in_handler(
    0,
    Box::new(Read(move |cx: &mut StageContext<'_>| {
      let value = cx.grab::<T>(IN)?;
      receive(value, cx)
    })),
  );
  logic.set_out_handler(0, Box::new(Pull));
  (logic, NotUsed)
}

pub(super) fn forward<T: Send + 'static>(cx: &mut StageContext<'_>, value: Option<T>) -> Result<(), StreamError> {
  match value {
    | Some(element) => cx.push(OUT, element),
    | None => cx.pull(IN),
  }
  .map_err(StreamError::from_protocol)
}
