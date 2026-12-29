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

//! Categories of serialization failure.

/// The category of an error returned by a serializer or buffer operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SerializationErrorKind {
  /// No serializer or usable type information is available for the message.
  NotSerializable,
  /// A value or argument is incompatible with the serializer.
  IllegalArgument,
  /// A value is not of the type that the serializer casts it to, where Pekko
  /// throws `ClassCastException`.
  ClassCast,
  /// The serializer requires a value and received null.
  NullPointer,
  /// Java object serialization is disabled.
  JavaSerializationDisabled,
  /// The requested write exceeds the buffer's remaining capacity.
  BufferOverflow,
  /// The requested read exceeds the buffer's remaining data.
  BufferUnderflow,
  /// The input array lacks bytes required by a fixed-width serializer.
  ArrayUnderflow,
  /// The serializer cannot perform the operation in its current state.
  IllegalState,
  /// A serializer-specific failure.
  Other,
}
