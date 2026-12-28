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

//! The kernel subscriber that stands for one typed subscriber.

use alloc::vec::Vec;
use core::convert::Infallible;

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext as ClassicActorContext, Props as ClassicProps, Terminated},
  message::Message,
};

use crate::{
  actor_ref::ActorRef,
  eventstream::{EventConversions, Subscription},
};

/// Tells a bridge to drop its subscriptions after the events queued before it.
pub(crate) struct ClearSubscriptions;

/// Receives the events of the kernel stream for one typed subscriber and
/// hands each one over in the subscriber's message type.
///
/// Pekko subscribes the typed actor's classic reference itself. A typed
/// actor of the port only accepts what its typed references send, so the
/// bridge does the sending. Subscriptions, conversions and clearing reach
/// the bridge through its mailbox, in the order the stream's commands
/// arrived, so each event meets the subscriptions in force when it was
/// published. The kernel stream delivers each event once per subscriber, so
/// a subscriber of two overlapping types still receives an event once, as in
/// Pekko.
pub(crate) struct EventStreamBridge {
  subscriber: ActorRef<Infallible>,
  conversions: EventConversions,
  subscriptions: Vec<Subscription>,
}

impl EventStreamBridge {
  pub(crate) fn props(subscriber: ActorRef<Infallible>) -> ClassicProps {
    ClassicProps::new(move || Self {
      subscriber: subscriber.clone(),
      conversions: EventConversions::default(),
      subscriptions: Vec::new(),
    })
  }

  /// Hands `payload` to the first subscription that accepts it.
  fn deliver(&self, message: &Message) {
    let (conversions, subscriptions) = (&self.conversions, &self.subscriptions);
    message.inspect_payload(|payload| {
      conversions.with_event(payload, &mut |event| {
        for subscription in subscriptions {
          if subscription.deliver(event, conversions) {
            break;
          }
        }
      });
    });
  }
}

impl Actor for EventStreamBridge {
  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    if let Some(subscriber) = self.subscriber.classic_ref() {
      context.watch(&subscriber)?;
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(subscription) = message.downcast_ref::<Subscription>() {
      if !self.subscriptions.iter().any(|known| known.topic() == subscription.topic()) {
        self.subscriptions.push(subscription.clone());
      }
    } else if let Some(conversions) = message.downcast_ref::<EventConversions>() {
      self.conversions = conversions.clone();
    } else if message.is::<ClearSubscriptions>() {
      self.subscriptions.clear();
    } else if message
      .downcast_ref::<Terminated>()
      .is_some_and(|terminated| self.subscriber.classic_ref().as_ref() == Some(terminated.target()))
    {
      context.stop(&context.self_ref());
    } else {
      self.deliver(&message);
    }
    Ok(())
  }
}
