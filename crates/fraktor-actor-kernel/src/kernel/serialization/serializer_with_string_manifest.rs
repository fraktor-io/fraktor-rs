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

use alloc::string::String;

use crate::kernel::message::Message;

use super::{DeserializeContext, SerializationError, Serializer};

/// A serializer that interprets its own manifest strings.
///
/// Implementations return `true` from [`Serializer::include_manifest`] and
/// expose this interface through [`Serializer::as_string_manifest`].
pub trait SerializerWithStringManifest: Serializer {
  /// Returns the manifest to send with this message.
  fn manifest(&self, message: &Message) -> String;

  /// Deserializes a payload with the manifest supplied by the sender.
  #[expect(clippy::wrong_self_convention, reason = "matches the Pekko SerializerWithStringManifest operation")]
  fn from_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError>;
}
