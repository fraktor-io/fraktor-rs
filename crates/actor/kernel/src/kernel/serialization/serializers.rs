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

//! Manifest selection when preparing a message for writing.

use alloc::{borrow::Cow, format, string::String};

use crate::kernel::message::Message;

use super::{
  serializer_lookup::DisabledJavaSerializer, SerializableTypes, SerializationError, SerializationErrorKind, Serializer,
};

/// Functions shared by callers of the serialization interfaces.
pub struct Serializers;

impl Serializers {
  /// Returns whether `serializer` stands where Pekko has its `DisabledJavaSerializer`, which refuses every
  /// message.
  ///
  /// Pekko asks this of the serializer of an enclosed failure, and sends a replacement instead
  /// (`WrappedPayloadSupport.scala:69`).
  #[must_use]
  pub fn is_disabled_java(serializer: &dyn Serializer) -> bool {
    DisabledJavaSerializer::is_java(serializer)
  }

  /// Computes the manifest to send with a message.
  ///
  /// A string-manifest serializer supplies its own manifest. A serializer
  /// requesting a type manifest uses the canonical name from `types`.
  ///
  /// # Errors
  ///
  /// Returns the serializer's error or an error if the requested type name is unregistered.
  pub fn manifest_for(
    serializer: &dyn Serializer,
    message: &Message,
    types: &SerializableTypes,
  ) -> Result<Cow<'static, str>, SerializationError> {
    if let Some(serializer) = serializer.as_string_manifest() {
      return serializer.try_manifest(message);
    }
    if !serializer.include_manifest() {
      return Ok(Cow::Borrowed(""));
    }
    types.for_message(message).map(|ty| Cow::Owned(String::from(ty.name()))).ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!("No registered serialization name for [{}]", message.payload_type_name()),
      )
    })
  }
}
