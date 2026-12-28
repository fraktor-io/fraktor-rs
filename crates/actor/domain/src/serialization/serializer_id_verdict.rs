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

//! Whether an identifier can be assigned to a serializer.

/// The outcome of assigning a wire identifier to a serializer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SerializerIdVerdict {
  /// The identifier was free and must be assigned to the serializer.
  Insert,
  /// Another alias already assigned the identifier to this instance.
  AlreadySame,
  /// A different instance owns the identifier.
  Conflict,
}

impl SerializerIdVerdict {
  /// Judges the result of looking up an identifier and comparing the existing instance.
  ///
  /// Mirrors the identity check in Pekko's `Serialization.serializerByIdentity`.
  pub const fn decide(same_instance: Option<bool>) -> Self {
    match same_instance {
      | None => Self::Insert,
      | Some(true) => Self::AlreadySame,
      | Some(false) => Self::Conflict,
    }
  }
}
