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

//! Access to the application value of a transport envelope.

use alloc::boxed::Box;
use core::any::Any;

use super::Message;

/// A transport that hands its message to the serializer by value.
///
/// Typed messages need only be `Send`. The registered type restores the
/// `Sync` bound before the serializer can share the value as a `Message`.
#[doc(hidden)]
pub trait MessageTransport {
  /// Takes the application value once, removing any type-erasure box.
  fn take_payload(&self) -> Option<Box<dyn Any + Send>>;

  /// Wraps the decoded value for the receiving actor, if it fits the protocol.
  fn rewrap(&self, decoded: Message) -> Option<Message>;
}
