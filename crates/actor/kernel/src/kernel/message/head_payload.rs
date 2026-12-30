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

//! A payload that was addressed to the head of a router before it was read back.

use alloc::boxed::Box;
use core::any::{Any, TypeId};
use core::fmt;

use super::{Message, MessageKind, MessageTransport, Payload};
use crate::kernel::routing::consistent_hashing::ConsistentHashKey;
#[cfg(target_has_atomic = "ptr")]
use crate::kernel::sync::Arc;

/// What the check of a management message read back when it is no management message itself.
///
/// It answers as the message inside, so nobody sees it. Only the router asks it where it goes:
/// `RoutedActorCell.sendMessage` classifies the message before the cell of the head reads it back
/// (`routing/RoutedActorCell.scala:145-150`).
pub(super) struct HeadPayload(pub(super) Message);

impl Payload for HeadPayload {
  fn is_for_routing_head(&self) -> bool {
    true
  }

  fn payload_type_id(&self) -> TypeId {
    self.0.payload.payload_type_id()
  }

  fn transport(&self) -> Option<&dyn MessageTransport> {
    self.0.payload.transport()
  }

  fn kind(&self) -> MessageKind {
    self.0.payload.kind()
  }

  fn marker_type_id(&self) -> TypeId {
    self.0.payload.marker_type_id()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    self.0.payload.receive_timeout_type_id()
  }

  fn type_name(&self) -> &'static str {
    self.0.payload.type_name()
  }

  fn unwrapped_type_name(&self) -> &'static str {
    self.0.payload.unwrapped_type_name()
  }

  fn as_any(&self) -> Option<&dyn Any> {
    self.0.payload.as_any()
  }

  fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
    self.0.payload_mut().and_then(Payload::as_any_mut)
  }

  #[cfg(target_has_atomic = "ptr")]
  fn into_erased(self: Arc<Self>) -> Result<Box<dyn Any + Send + Sync>, Arc<dyn Payload>> {
    if Arc::strong_count(&self.0.payload) != 1 {
      return Err(self);
    }
    match Arc::try_unwrap(self) {
      | Ok(Self(inner)) => inner.payload.into_erased().map_err(|payload| Arc::new(Self(Message { payload })) as _),
      | Err(shared) => Err(shared),
    }
  }

  fn take_into(&mut self, slot: &mut dyn Any) -> bool {
    self.0.payload_mut().is_some_and(|payload| payload.take_into(slot))
  }

  fn take_erased(&mut self) -> Option<Box<dyn Any + Send + Sync>> {
    self.0.payload_mut().and_then(Payload::take_erased)
  }

  fn fmt_display(&self, formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
    self.0.payload.fmt_display(formatter)
  }

  fn has_display(&self) -> bool {
    self.0.payload.has_display()
  }

  fn consistent_hash_key(&self) -> Option<ConsistentHashKey> {
    self.0.payload.consistent_hash_key()
  }
}
