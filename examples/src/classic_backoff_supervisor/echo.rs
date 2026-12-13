// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Supervised child actor that echoes messages and fails on [`MyException`].

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext},
  message::Message,
};

use super::MyException;

/// Echoes incoming messages back to the sender and fails when given [`MyException`].
#[derive(Default)]
pub struct Echo;

impl Actor for Echo {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<MyException>() {
      return Err(ActorError::from(MyException));
    }
    let sender = ctx.sender();
    ctx.tell(&sender, message);
    Ok(())
  }
}
