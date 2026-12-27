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

//! The instrument that logs the sizes of large messages (`RemoteInstrument.scala:109-187`).

use alloc::{borrow::Cow, collections::BTreeMap, format};
use core::{fmt::Display, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_selection::ActorSelectionMessage,
    actor_system::ActorSystem,
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    logging::{LogClass, LogLevel, LogPublisher},
    Dropped, UnhandledMessage,
  },
  message::Message,
  routing::{consistent_hashing::ConsistentHashableEnvelope, Broadcast},
};
use fraktor_remote_kernel_domain::{instrument_metadata::InstrumentId, logging_remote_instrument::PayloadSizeReport};

use super::{InstrumentError, InstrumentedMessage, RemoteInstrument};

const IDENTIFIER: InstrumentId = InstrumentId::new(1).expect("1 is an identifier");

/// Logs at info level the first message of each class that reaches `log-frame-size-exceeding`, and then
/// each one more than 10% larger than the one logged last for its class. It writes no metadata.
///
/// [`RemoteInstruments::create`](super::RemoteInstruments::create) installs it when the setting is on.
/// Each encoder has one of its own, and the maxima with it (`Codecs.scala:101-103`).
pub struct LoggingRemoteInstrument<M> {
  log: LogPublisher,
  log_frame_size_exceeding: i32,
  user_class: fn(&M) -> &'static str,
  /// The size above which a message of the class is logged next.
  maxima: BTreeMap<&'static str, i32>,
}

impl<M> LoggingRemoteInstrument<M> {
  /// Logs on the event stream of `system` the messages of at least `log_frame_size_exceeding` bytes.
  /// `user_class` names the class of a user message, or of the message inside a wrapper.
  ///
  /// As Pekko's `getBytes(...).toInt`, the threshold keeps the lowest 32 bits of a larger number
  /// (`ArterySettings.scala:88-91`).
  #[must_use]
  pub fn new(system: &ActorSystem, log_frame_size_exceeding: usize, user_class: fn(&M) -> &'static str) -> Self {
    Self {
      log: Self::system_log(system, "LoggingRemoteInstrument"),
      log_frame_size_exceeding: log_frame_size_exceeding as i32,
      user_class,
      maxima: BTreeMap::new(),
    }
  }

  /// `Logging(system, classOf[...])` for the class with the simple name `class`.
  pub(super) fn system_log(system: &ActorSystem, class: &str) -> LogPublisher {
    let path = system.guardian().path();
    let source = format!("{class}({}://{})", path.root().address().protocol(), system.name());
    let stream = system.event_stream();
    LogPublisher::with_filter(&stream, &source, LogClass::new(0), stream.logging_filter())
  }
}

impl LoggingRemoteInstrument<Message> {
  /// The type name of `message`, or of the message inside when it is one that Pekko marks with
  /// `WrappedMessage`. Only one wrapper is taken off (`RemoteInstrument.scala:136-139`).
  #[must_use]
  pub fn user_class(message: &Message) -> &'static str {
    let wrapped = message
      .downcast_ref::<ActorSelectionMessage>()
      .map(ActorSelectionMessage::message)
      .or_else(|| message.downcast_ref::<Broadcast>().map(Broadcast::message))
      .or_else(|| message.downcast_ref::<ConsistentHashableEnvelope>().map(ConsistentHashableEnvelope::message))
      .or_else(|| message.downcast_ref::<DeadLetter>().map(DeadLetter::message))
      .or_else(|| message.downcast_ref::<SuppressedDeadLetter>().map(SuppressedDeadLetter::message))
      .or_else(|| message.downcast_ref::<Dropped>().map(Dropped::message))
      .or_else(|| message.downcast_ref::<UnhandledMessage>().map(UnhandledMessage::message));
    wrapped.unwrap_or(message).unwrapped_type_name()
  }
}

impl<M> RemoteInstrument<M> for LoggingRemoteInstrument<M> {
  fn identifier(&self) -> InstrumentId {
    IDENTIFIER
  }

  fn write_metadata(
    &mut self,
    _message: &InstrumentedMessage<'_, M>,
    _write: &mut dyn FnMut(&[u8]),
  ) -> Result<(), InstrumentError> {
    Ok(())
  }

  fn message_sent(
    &mut self,
    message: &InstrumentedMessage<'_, M>,
    size: usize,
    _time: Duration,
  ) -> Result<(), InstrumentError> {
    // A frame is shorter than 2^31 bytes.
    let bytes = size as i32;
    let class = message.message.class_name(self.user_class);
    let known = self.maxima.get(class).copied();
    let (template, maximum) = match PayloadSizeReport::of(self.log_frame_size_exceeding, known, bytes) {
      | PayloadSizeReport::Silent => return Ok(()),
      | PayloadSizeReport::First { maximum } => ("Payload size for [{}] is [{}] bytes. Sent to {}", maximum),
      | PayloadSizeReport::NewMaximum { maximum } => {
        ("New maximum payload size for [{}] is [{}] bytes. Sent to {}.", maximum)
      },
    };
    self.maxima.insert(class, maximum);
    // The text of an `ActorRef`, or of its absence.
    let recipient = message.recipient.map_or(Cow::Borrowed("null"), |path| Cow::Owned(format!("Actor[{path}]")));
    self.log.log::<&dyn Display>(LogLevel::Info, template, &[&class, &size, &recipient]);
    Ok(())
  }

  fn read_metadata(&mut self, _message: &InstrumentedMessage<'_, M>, _frame: &[u8]) -> Result<(), InstrumentError> {
    Ok(())
  }

  fn message_received(
    &mut self,
    _message: &InstrumentedMessage<'_, M>,
    _size: usize,
    _time: Duration,
  ) -> Result<(), InstrumentError> {
    Ok(())
  }
}
