// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The interface of a serializer whose operations complete later.

use alloc::{boxed::Box, string::String, vec::Vec};
use core::{future::Future, pin::Pin};

use super::SerializationError;
use crate::kernel::message::Message;

/// Serializes and deserializes through futures, as Pekko's `AsyncSerializer` does.
///
/// Pekko uses it only for persistence journals that support async
/// serializers. A serializer exposes it through
/// [`Serializer::as_async`](super::Serializer::as_async).
pub trait AsyncSerializer: Send + Sync + 'static {
  /// Serializes a message into bytes once the returned future completes.
  ///
  /// The serializer must not change the bytes after the future completes.
  fn to_binary_async(
    &self,
    message: &Message,
  ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SerializationError>> + Send>>;

  /// Deserializes bytes, given the manifest, once the returned future completes.
  #[expect(clippy::wrong_self_convention, reason = "matches the Pekko AsyncSerializer operation")]
  fn from_binary_async(
    &self,
    bytes: Vec<u8>,
    manifest: String,
  ) -> Pin<Box<dyn Future<Output = Result<Message, SerializationError>> + Send>>;
}
