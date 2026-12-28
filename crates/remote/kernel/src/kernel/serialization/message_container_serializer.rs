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

//! `MessageContainerSerializer` (`MessageContainerSerializer.scala:30-96`, `ContainerFormats.proto:23-40`).

use alloc::{format, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_selection::{ActorSelectionMessage, SelectChildPattern, SelectionPathElement},
    actor_system::WeakActorSystem,
  },
  message::Message,
  serialization::{
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_remote_kernel_domain::{envelope_header::WireType, wire_codec::SelectionPatternTag};

use super::{payload_support::PayloadSupport, wire_fields::WireFields};
use crate::kernel::control::{ControlPayload, ProtoWriter};

/// Wire serializer of [`ActorSelectionMessage`] (`serializer id = 6`).
///
/// Mirrors `org.apache.pekko.remote.serialization.MessageContainerSerializer`.
#[derive(Clone)]
pub struct MessageContainerSerializer {
  system: WeakActorSystem,
  identifier: SerializerId,
}

impl MessageContainerSerializer {
  /// Default Pekko wire identifier (`6`).
  pub const DEFAULT_ID: SerializerId = SerializerId::new(6);
  /// Upstream class name used in serialization configuration.
  pub const NAME: &'static str = "org.apache.pekko.remote.serialization.MessageContainerSerializer";

  /// Creates a serializer for the messages of `system`.
  #[must_use]
  pub const fn new(system: WeakActorSystem, identifier: SerializerId) -> Self {
    Self { system, identifier }
  }

  fn encode(&self, selection: &ActorSelectionMessage) -> Result<Vec<u8>, SerializationError> {
    let enclosed = PayloadSupport::new(&self.system).serialize(selection.message())?;
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(enclosed.message());
    writer.varint::<2>(i64::from(enclosed.serializer_id().value()) as u64);
    for element in selection.elements() {
      writer.bytes::<3>(&Self::encode_element(element));
    }
    if !enclosed.manifest().is_empty() {
      writer.bytes::<4>(enclosed.manifest().as_bytes());
    }
    writer.varint::<5>(u64::from(selection.wildcard_fan_out()));
    Ok(writer.finish())
  }

  fn encode_element(element: &SelectionPathElement) -> Vec<u8> {
    let (tag, matcher) = match element {
      | SelectionPathElement::Parent => (SelectionPatternTag::Parent, None),
      | SelectionPathElement::ChildName(name) => (SelectionPatternTag::ChildName, Some(name.as_str())),
      | SelectionPathElement::ChildPattern(pattern) => (SelectionPatternTag::ChildPattern, Some(pattern.as_str())),
    };
    let mut writer = ProtoWriter::new();
    writer.varint::<1>(tag.to_wire());
    if let Some(matcher) = matcher {
      writer.bytes::<2>(matcher.as_bytes());
    }
    writer.finish()
  }

  fn decode(bytes: &[u8], cx: &mut DeserializeContext<'_>) -> Result<ActorSelectionMessage, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let fields = WireFields::new("SelectionEnvelope", &payload);
    let enclosed = fields.bytes(1, "enclosedMessage")?;
    let id = SerializerId::new(fields.int(2, "serializerId")?);
    let manifest = fields.optional_text(4)?.unwrap_or_default();
    let message = cx.deserialize_nested(enclosed, id, &manifest)?;
    let wildcard_fan_out = fields.optional_varint(5)?.is_some_and(|flag| flag != 0);
    Ok(ActorSelectionMessage::new(message, Self::decode_elements(&payload)?, wildcard_fan_out))
  }

  fn decode_elements(payload: &ControlPayload<'_>) -> Result<Vec<SelectionPathElement>, SerializationError> {
    let mut elements = Ok(Vec::new());
    let visited = payload.for_each_field(|field, message| {
      if field.key.field() != 3 || field.key.wire_type() != WireType::LengthDelimited {
        return;
      }
      if let Ok(read) = &mut elements {
        match Self::decode_element(&message[field.value_start..field.value_end]) {
          | Ok(element) => read.push(element),
          | Err(error) => elements = Err(error),
        }
      }
    });
    visited.map_err(|error| WireFields::new("SelectionEnvelope", payload).invalid(&format!("{error:?}")))?;
    elements
  }

  fn decode_element(bytes: &[u8]) -> Result<SelectionPathElement, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let fields = WireFields::new("Selection", &payload);
    let matcher = || -> Result<String, SerializationError> { Ok(fields.optional_text(2)?.unwrap_or_default()) };
    let tag = fields.varint(1, "type")?;
    match SelectionPatternTag::from_wire(tag) {
      | Some(SelectionPatternTag::Parent) => Ok(SelectionPathElement::Parent),
      | Some(SelectionPatternTag::ChildName) => Ok(SelectionPathElement::ChildName(matcher()?)),
      | Some(SelectionPatternTag::ChildPattern) => {
        Ok(SelectionPathElement::ChildPattern(SelectChildPattern::new(matcher()?)))
      },
      | None => Err(fields.invalid(&format!("unknown type [{tag}]"))),
    }
  }
}

impl Serializer for MessageContainerSerializer {
  fn identifier(&self) -> SerializerId {
    self.identifier
  }

  fn class_name(&self) -> &str {
    Self::NAME
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() else {
      return Err(SerializationError::new(
        SerializationErrorKind::IllegalArgument,
        format!("Cannot serialize object of type [{}]", message.payload_type_name()),
      ));
    };
    self.encode(selection)
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Self::decode(bytes, cx).map(Message::new)
  }
}
