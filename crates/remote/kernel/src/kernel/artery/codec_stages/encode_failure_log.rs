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

//! What the encoder reports about a message without a frame (Codecs.scala:176-210).

use core::any::{type_name, Any};

use alloc::{format, string::ToString};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    logging::{LogClass, LogPublisher},
    supervision::ActorError,
    Dropped,
  },
  message::Message,
  sync::Arc,
};
use fraktor_stream_kernel::kernel::error::StreamError;

use super::{codec_failure::CodecFailure, oversized_payload::OversizedPayload};
use crate::kernel::{envelope::OutboundEnvelope, serialization::ActorRefResolveCache};

/// Publishes to the event stream of the actor system. A system that is gone gets no report.
pub(super) struct EncodeFailureLog(pub(super) WeakActorSystem);

impl EncodeFailureLog {
  /// Reports a system message. The stage then fails with what this returns (Codecs.scala:179-184).
  pub(super) fn system<M: Any>(&self, message: &M, error: ActorError) -> StreamError {
    let failure = CodecFailure::new(error);
    failure.report(&self.0, LOG_SOURCE, &format!("Failed to serialize system message [{}].", message_name(message)));
    StreamError::from_error(failure)
  }

  /// Reports any other message. The stage goes on (Codecs.scala:207-209).
  pub(super) fn user<M: Any>(&self, message: &M, error: ActorError) {
    let text = format!("Failed to serialize message [{}].", message_name(message));
    CodecFailure::new(error).report(&self.0, LOG_SOURCE, &text);
  }

  /// Reports an oversized message, and publishes it as `Dropped`. The stage goes on (Codecs.scala:185-206).
  pub(super) fn oversized<M: Any + Send + Sync>(&self, envelope: OutboundEnvelope<M>, limit: usize) {
    let Some(events) = self.0.event_stream() else { return };
    let name = message_name(envelope.message());
    let recipient = envelope.recipient().unwrap_or("None");
    let reason = format!(
      "Discarding oversized payload sent to {recipient}: max allowed size {limit} bytes. Message type [{name}]."
    );
    LogPublisher::new(&events, LOG_SOURCE, LogClass::new(0)).error(
      Arc::new(OversizedPayload(reason.clone())),
      "Failed to serialize oversized message [{}].",
      &[name],
    );
    let mut references = ActorRefResolveCache::new(self.0.clone());
    let mut resolve = |path: &str| references.resolve(path.to_string());
    let sender = envelope.sender().map(&mut resolve);
    let recipient = envelope.recipient().map_or_else(|| self.0.dead_letters().no_sender(), resolve);
    events.publish(Dropped::new(envelope.into_message(), &reason, sender, recipient));
  }
}

pub(super) const LOG_SOURCE: &str = "Artery.Encoder";

fn message_name<M: Any>(message: &M) -> &'static str {
  (message as &dyn Any).downcast_ref::<Message>().map_or_else(type_name::<M>, Message::payload_type_name)
}
