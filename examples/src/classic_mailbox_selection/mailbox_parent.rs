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

//! A parent that creates one child on the default mailbox and one on a named mailbox.

use std::sync::mpsc::Sender;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};

use super::{DeliveryReporter, NAMED_MAILBOX};

/// The message that makes the parent send `1`, `2` and `3` to each child.
pub const SEND_NUMBERS: &str = "send-numbers";

/// Creates its two children in `pre_start`. On [`SEND_NUMBERS`] it sends each
/// child three numbers in one turn, before either child runs.
pub struct MailboxParent {
  default_delivery: Sender<u32>,
  configured_delivery: Sender<u32>,
  children: Vec<ActorRef>,
}

impl MailboxParent {
  /// Creates a parent whose children report to the two senders.
  #[must_use]
  pub const fn new(default_delivery: Sender<u32>, configured_delivery: Sender<u32>) -> Self {
    Self { default_delivery, configured_delivery, children: Vec::new() }
  }
}

impl Actor for MailboxParent {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let default_delivery = self.default_delivery.clone();
    let configured_delivery = self.configured_delivery.clone();
    let recipes = [
      (Props::new(move || DeliveryReporter::new(default_delivery.clone())), "default-mailbox-child"),
      (
        Props::new(move || DeliveryReporter::new(configured_delivery.clone())).with_mailbox(NAMED_MAILBOX),
        "from-config-mailbox-child",
      ),
    ];
    for (props, name) in recipes {
      let child = ctx.actor_of(props, name).map_err(|err| ActorError::message(format!("{name}: {err:?}")))?;
      self.children.push(child);
    }
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() != Some(&SEND_NUMBERS) {
      ctx.unhandled(message);
      return Ok(());
    }
    for number in 1_u32..=3 {
      for child in &self.children {
        child.tell(number, ctx.self_ref());
      }
    }
    Ok(())
  }
}
