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

//! The serializer interface for an application-defined string manifest.

use alloc::borrow::Cow;

use crate::kernel::message::Message;

use super::{DeserializeContext, SerializationError, Serializer};

/// A serializer that interprets its own manifest strings.
///
/// Implementations return `true` from [`Serializer::include_manifest`] and
/// expose this interface through [`Serializer::as_string_manifest`].
pub trait SerializerWithStringManifest: Serializer {
  /// Returns a borrowed static manifest or an owned, dynamically computed one.
  ///
  /// # Panics
  ///
  /// May panic for a message the serializer does not take, where Pekko's
  /// `manifest` throws. A caller that has to report it uses
  /// [`try_manifest`](Self::try_manifest).
  fn manifest(&self, message: &Message) -> Cow<'static, str>;

  /// Returns the manifest to send with this message, or why there is none.
  ///
  /// A serializer whose [`manifest`](Self::manifest) can fail overrides it.
  ///
  /// # Errors
  ///
  /// The error of a serializer that does not take the message.
  fn try_manifest(&self, message: &Message) -> Result<Cow<'static, str>, SerializationError> {
    Ok(self.manifest(message))
  }

  /// Deserializes a payload with the manifest supplied by the sender.
  ///
  /// # Errors
  ///
  /// Returns a serialization error if the manifest or payload cannot be decoded.
  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError>;
}
