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

//! The behaviour of a stage actor (`StageActorRef.Receive`, `GraphStage.scala:320-322`).

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};

use crate::kernel::{error::StreamError, stage::StageContext};

type ReceiveFn = Box<dyn FnMut(&mut StageContext<'_>, ActorRef, Message) -> Result<(), StreamError> + Send>;

/// The function a stage actor runs, inside the interpreter, for each `(sender, message)`.
pub struct StageActorReceive {
  receive: ReceiveFn,
}

impl StageActorReceive {
  /// Wraps `receive`, which runs with the stage's context like a handler.
  #[must_use]
  pub fn new(
    receive: impl FnMut(&mut StageContext<'_>, ActorRef, Message) -> Result<(), StreamError> + Send + 'static,
  ) -> Self {
    Self { receive: Box::new(receive) }
  }

  pub(crate) fn call(
    &mut self,
    cx: &mut StageContext<'_>,
    sender: ActorRef,
    message: Message,
  ) -> Result<(), StreamError> {
    (self.receive)(cx, sender, message)
  }
}
