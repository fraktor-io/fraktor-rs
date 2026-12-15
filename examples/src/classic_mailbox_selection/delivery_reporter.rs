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

//! A child that reports each number it receives.

use std::sync::mpsc::Sender;

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext},
  message::Message,
};

/// Sends every `u32` it receives to `delivered`.
pub struct DeliveryReporter {
  delivered: Sender<u32>,
}

impl DeliveryReporter {
  /// Creates a child that reports to `delivered`.
  #[must_use]
  pub const fn new(delivered: Sender<u32>) -> Self {
    Self { delivered }
  }
}

impl Actor for DeliveryReporter {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<u32>() {
      | Some(&number) => {
        self.delivered.send(number).map_err(|err| ActorError::message(format!("delivery receiver gone: {err}")))?;
      },
      | None => ctx.unhandled(message),
    }
    Ok(())
  }
}
