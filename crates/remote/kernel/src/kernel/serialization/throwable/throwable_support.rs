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

//! Writes and reads `ContainerFormats.Throwable` (`ThrowableSupport.scala:30-125`,
//! `ContainerFormats.proto:69-74, 88-93`), and encloses failures in other messages.

use alloc::{format, string::ToString, vec::Vec};
use core::error::Error;

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::WeakActorSystem, supervision::ActorError, Status},
  dispatch::{Failure, RestartCause},
  message::Message,
  pattern::StatusReply,
  serialization::{DeserializeContext, SerializationError, SerializationErrorKind},
};
use fraktor_remote_kernel_domain::throwable::{ReceivedCause, ReceivedClass, ThrowableVerdict};

use super::{
  super::{payload_support::PayloadSupport, wire_fields::WireFields, ThrowableNotSerializableException},
  throwable_class::ThrowableClass,
  ThrowableTypeRegistry,
};
use crate::kernel::control::{ControlPayload, ProtoWriter};

/// The failures of an actor system on the wire.
pub(in crate::kernel::serialization) struct ThrowableSupport<'a> {
  payloads: PayloadSupport<'a>,
  registry: ThrowableTypeRegistry,
}

impl<'a> ThrowableSupport<'a> {
  /// The name of a class that the workspace does not know the name of.
  const ANY_CLASS: &'static str = "java.lang.Throwable";
  /// What Pekko calls a class that has no serializer (`ThrowableSupport.scala:82`).
  const NO_NAME: &'static str = "unknown";

  pub(in crate::kernel::serialization) fn new(system: &'a WeakActorSystem) -> Self {
    let registry = system.read_setup(|setup| setup.get::<ThrowableTypeRegistry>().cloned()).flatten();
    Self { payloads: PayloadSupport::new(system), registry: registry.unwrap_or_default() }
  }

  /// Returns whether `message` is a failure that can be written.
  pub(in crate::kernel::serialization) fn is_throwable(&self, message: &Message) -> bool {
    self.registry.class_of(message).is_some()
  }

  /// Writes `message`, or returns `None` when it is no failure.
  pub(in crate::kernel::serialization) fn encode(
    &self,
    message: &Message,
  ) -> Option<Result<Vec<u8>, SerializationError>> {
    let class = self.registry.class_of(message)?;
    class.view(message).map(|error| self.encode_as(class.name(), error))
  }

  fn encode_as(&self, class_name: &str, error: &(dyn Error + 'static)) -> Result<Vec<u8>, SerializationError> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(class_name.as_bytes());
    writer.bytes::<2>(error.to_string().as_bytes());
    if let Some(cause) = error.source() {
      writer.bytes::<3>(&self.enclose(cause, None)?);
    }
    Ok(writer.finish())
  }

  /// Writes the payload of a failure, whose Rust type is named `type_name` if that is known.
  ///
  /// A failure without a serializer crosses the wire as a [`ThrowableNotSerializableException`]
  /// (`WrappedPayloadSupport.scala:60-85`).
  pub(in crate::kernel::serialization) fn enclose(
    &self,
    error: &(dyn Error + 'static),
    type_name: Option<&str>,
  ) -> Result<Vec<u8>, SerializationError> {
    let known = self.registry.find(|class| class.of_error(error));
    self.enclose_known(known, &error.to_string(), type_name.unwrap_or(Self::ANY_CLASS))
  }

  /// Writes the payload of the cause of a restart or a resume.
  pub(in crate::kernel::serialization) fn enclose_restart(
    &self,
    cause: &RestartCause,
  ) -> Result<Vec<u8>, SerializationError> {
    let known = self.registry.find(|class| class.of_restart(cause));
    self.enclose_known(known, cause.message().unwrap_or_default(), cause.cause_name())
  }

  /// Writes the payload of the cause of `failure`.
  pub(in crate::kernel::serialization) fn enclose_failure(
    &self,
    failure: &Failure,
  ) -> Result<Vec<u8>, SerializationError> {
    let known = self.registry.find(|class| class.of_failure(failure));
    self.enclose_known(known, failure.message().unwrap_or_default(), failure.cause_name())
  }

  fn enclose_known(
    &self,
    known: Option<(Message, &str)>,
    text: &str,
    type_name: &str,
  ) -> Result<Vec<u8>, SerializationError> {
    let class_name = match known {
      | Some((message, _)) if self.payloads.serialization()?.find_serializer_for(&message).is_ok() => {
        return self.payloads.encode(&message);
      },
      | Some((_, class_name)) => class_name,
      | None => type_name,
    };
    self.payloads.encode(&Self::replacement(text, class_name))
  }

  fn replacement(text: &str, class_name: &str) -> Message {
    Message::new(ThrowableNotSerializableException::new(text, class_name))
  }

  /// Reads a failure.
  ///
  /// # Errors
  ///
  /// `NotSerializable` when the bytes are malformed or lack a required field. Every other obstacle
  /// makes the failure a [`ThrowableNotSerializableException`] (`ThrowableSupport.scala:102-109`).
  pub(in crate::kernel::serialization) fn decode(
    &self,
    bytes: &[u8],
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let fields = WireFields::new("Throwable", &payload);
    let class_name = fields.text(1, "className")?;
    let text = fields.optional_text(2)?.unwrap_or_default();
    let has_cause = fields.optional_bytes(3)?.is_some();
    let enclosed = payload.nested(3);
    if has_cause {
      PayloadSupport::check(&enclosed)?;
    }
    for element in fields.repeated_bytes(4)? {
      Self::check_stack_trace_element(element)?;
    }

    let class = self.registry.by_name(&class_name);
    let standing = self.standing(class)?;
    let is_read = has_cause && matches!(standing, ReceivedClass::Bound { .. });
    let cause = is_read.then(|| self.decode_error(&enclosed, cx));
    let arrived = match &cause {
      | None => ReceivedCause::Absent,
      | Some(Err(_)) => ReceivedCause::Unreadable,
      | Some(Ok(_)) => ReceivedCause::Failure,
    };
    let rebuilt = match ThrowableVerdict::of(standing, arrived) {
      | ThrowableVerdict::Rebuilt => class.and_then(|class| class.rebuild(&text)),
      | ThrowableVerdict::RebuiltWithCause => {
        class.zip(cause.and_then(Result::ok)).and_then(|(class, cause)| class.rebuild_with_cause(&text, cause))
      },
      | ThrowableVerdict::ReplacedUnderItsName => None,
      | ThrowableVerdict::ReplacedUnderNoName => Some(Self::replacement(&text, Self::NO_NAME)),
    };
    Ok(rebuilt.unwrap_or_else(|| Self::replacement(&text, &class_name)))
  }

  /// Returns what the configuration says about a class. Every class without a serializer of its own has
  /// the disabled Java serializer in Pekko (`reference.conf:112`).
  fn standing(&self, class: Option<&dyn ThrowableClass>) -> Result<ReceivedClass, SerializationError> {
    let Some(class) = class else {
      return Ok(ReceivedClass::Unknown);
    };
    let serialization = self.payloads.serialization()?;
    let is_bound =
      serialization.types().by_name(class.name()).is_some_and(|ty| serialization.serializer_for(ty).is_ok());
    Ok(if is_bound {
      ReceivedClass::Bound { takes_text: class.takes_text(), takes_cause: class.takes_cause() }
    } else {
      ReceivedClass::Unbound
    })
  }

  fn check_stack_trace_element(bytes: &[u8]) -> Result<(), SerializationError> {
    let element = ControlPayload::Message(bytes);
    let fields = WireFields::new("StackTraceElement", &element);
    for (number, name) in [(1, "className"), (2, "methodName"), (3, "fileName")] {
      fields.bytes(number, name)?;
    }
    fields.int(4, "lineNumber").map(drop)
  }

  /// Reads an enclosed failure.
  pub(in crate::kernel::serialization) fn decode_error(
    &self,
    payload: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<ActorError, SerializationError> {
    self.decode_enclosed(payload, cx, |class, message| class.to_actor_error(message))
  }

  /// Reads an enclosed failure as the cause of a [`Status`].
  pub(in crate::kernel::serialization) fn decode_status(
    &self,
    payload: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Status, SerializationError> {
    self.decode_enclosed(payload, cx, |class, message| class.to_status(message))
  }

  /// Reads an enclosed failure as the error of a [`StatusReply`].
  pub(in crate::kernel::serialization) fn decode_status_reply(
    &self,
    payload: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<StatusReply, SerializationError> {
    self.decode_enclosed(payload, cx, |class, message| class.to_status_reply(message))
  }

  fn decode_enclosed<R>(
    &self,
    payload: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
    convert: impl Fn(&dyn ThrowableClass, &Message) -> Option<R>,
  ) -> Result<R, SerializationError> {
    let message = PayloadSupport::decode(payload, cx)?;
    self.registry.class_of(&message).and_then(|class| convert(class, &message)).ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::ClassCast,
        format!("class [{}] cannot be cast to class [{}]", message.payload_type_name(), Self::ANY_CLASS),
      )
    })
  }
}
