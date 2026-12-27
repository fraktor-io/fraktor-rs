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

//! The members a string-manifest async serializer supplies.

use alloc::borrow::Cow;

use super::{AsyncSerializer, SerializerId};
use crate::kernel::message::Message;

/// The abstract members of Pekko's `AsyncSerializerWithStringManifest`.
///
/// A type implementing it supplies its identifier, its name and its manifest
/// beside the async operations. [`AsyncDelegatingSerializer`](super::AsyncDelegatingSerializer)
/// adds the synchronous calls, which Pekko declares `final`.
pub trait AsyncSerializerWithStringManifest: AsyncSerializer {
  /// Returns the identifier used to select this serializer when reading.
  fn identifier(&self) -> SerializerId;

  /// Returns the name used for diagnostics, Pekko's `getClass.getName`.
  fn class_name(&self) -> &str;

  /// Returns a borrowed static manifest or an owned, dynamically computed one.
  fn manifest(&self, message: &Message) -> Cow<'static, str>;
}
