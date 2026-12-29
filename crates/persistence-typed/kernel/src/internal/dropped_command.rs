// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! A command that the full stash of the effector drops.

use core::any::TypeId;

use fraktor_actor_kernel::kernel::message::MessageEnvelope;
use spin::Mutex;

/// Carries a command to the event stream, where logs and markers name the type of the command.
///
/// The lock makes a command that is only `Send` fit for the event stream.
pub(crate) struct DroppedCommand<M>(Mutex<M>);

impl<M> DroppedCommand<M> {
  pub(crate) const fn new(command: M) -> Self {
    Self(Mutex::new(command))
  }
}

impl<M: Send + 'static> MessageEnvelope for DroppedCommand<M> {
  type Message = M;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<M>()
  }
}
