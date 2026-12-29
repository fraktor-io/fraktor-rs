// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! A typed send across an erased actor reference.

use alloc::boxed::Box;
use core::any::{type_name, Any};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;

use crate::internal::{adapter::carried::CarriedMessage, context::erased::ErasedContextView};

/// A message and the Rust type name that `dyn Any` cannot recover after boxing.
pub struct ErasedMessage {
  payload: Box<dyn Any + Send>,
  name: &'static str,
}

impl ErasedMessage {
  /// Captures the message type before erasing it.
  pub fn new<T: Send + 'static>(message: T) -> Self {
    Self { payload: ErasedContextView::<T>::erase_message(message), name: type_name::<T>() }
  }

  /// Takes the payload for a reference that handles its messages directly.
  pub fn into_box(self) -> Box<dyn Any + Send> {
    self.payload
  }

  pub(crate) fn deliver(self, target: &ClassicActorRef) {
    target.tell(CarriedMessage::erased(self.payload, self.name).into_message(), target.no_sender());
  }
}
