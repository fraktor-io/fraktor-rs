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

//! Serialization of user messages for the envelope (`EnvelopeBufferPool.scala:425-434`).

use alloc::borrow::Cow;

/// Serializes and deserializes the user messages the kernel carries.
pub trait RemoteSerializerPort<M> {
  /// Why a message could not be serialized or deserialized.
  type Error;

  /// The identifier of the serializer that takes `message`, written into the envelope header.
  ///
  /// # Errors
  ///
  /// The error of the lookup when no serializer takes `message`. The message is then not sent, as
  /// when [`serialize`](Self::serialize) fails (`MessageSerializer.scala:87, 93`).
  fn identifier(&self, message: &M) -> Result<u32, Self::Error>;

  /// The manifest of `message`, written as a literal of the envelope header.
  ///
  /// A serializer builds it for each message (`MessageSerializer.scala:94`), so it can be owned.
  ///
  /// # Errors
  ///
  /// The serializer's error when it has no manifest for `message`. The message is then not sent.
  fn manifest<'a>(&'a self, message: &'a M) -> Result<Cow<'a, str>, Self::Error>;

  /// Hands the serialized bytes of `message` to `write`.
  ///
  /// # Errors
  ///
  /// The serializer's error when `message` cannot be serialized; the bytes written so far are
  /// discarded and the message is not sent (`Codecs.scala:157,175-209`).
  fn serialize(&self, message: &M, write: &mut dyn FnMut(&[u8])) -> Result<(), Self::Error>;

  /// Whether `error` says that a message did not fit the buffer of the serializer.
  ///
  /// The message then counts as oversized, as one whose bytes exceed the frame. Pekko recognizes the
  /// `BufferOverflowException` that such a serializer throws (`Codecs.scala:185`). A serializer without
  /// a buffer of its own never reports one.
  fn is_overflow(&self, _error: &Self::Error) -> bool {
    false
  }

  /// Rebuilds a message from its serializer, manifest, and bytes.
  ///
  /// The arguments come from the network, also from a peer that has not completed its handshake or is
  /// quarantined, so an implementation returns an error for any input it cannot read. A panic costs
  /// the message as an error does, as Pekko catches what its serializers throw
  /// (`Codecs.scala:693-705`). A host that cannot unwind does not survive it.
  ///
  /// # Errors
  ///
  /// The serializer's error when it cannot read the message. The message is then dropped, and a stage
  /// that deserializes logs the error as the cause (`Codecs.scala:695-706`).
  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Result<M, Self::Error>;
}
