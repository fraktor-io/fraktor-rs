// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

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
