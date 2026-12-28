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
