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

//! The `/system` actor implementing `org.apache.pekko.event.EventStreamUnsubscriber`.

use alloc::format;
use alloc::string::String;

use super::{Register, UnregisterIfNoMoreSubscribedChannels};
use crate::kernel::actor::logging::Debug;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Terminated};
use crate::kernel::event::event_stream::{publish_unsubscribing_from_all_channels, DEBUG_LOG_CLASS, LOG_SOURCE};
use crate::kernel::event::EventStreamBusWeak;
use crate::kernel::message::Message;

/// The log source reported by [`EventStreamUnsubscriber`] debug events,
/// matching `Logging.simpleName(classOf[EventStreamUnsubscriber])`
/// (`event/EventStreamUnsubscriber.scala:44,56,63,92`).
pub(crate) const UNSUBSCRIBER_LOG_SOURCE: &str = "EventStreamUnsubscriber";

/// Watches actors subscribed to an [`EventStream`](crate::kernel::event::EventStream)
/// and removes their subscriptions when they terminate.
///
/// Mirrors `org.apache.pekko.event.EventStreamUnsubscriber`
/// (`event/EventStreamUnsubscriber.scala:35-66`). Runs as an ordinary actor
/// below `/system` on `pekko.actor.internal-dispatcher`. Holds only a weak
/// reference to the subscription table so the unsubscriber never keeps a
/// dropped stream alive (#2446).
pub(crate) struct EventStreamUnsubscriber {
  bus: EventStreamBusWeak,
  debug: bool,
}

impl EventStreamUnsubscriber {
  /// Creates an unsubscriber actor observing the subscription table `bus`.
  pub(crate) fn new(bus: EventStreamBusWeak, debug: bool) -> Self {
    Self { bus, debug }
  }

  fn publish_debug(&self, text: &str) {
    self.bus.publish(Debug::new(String::from(UNSUBSCRIBER_LOG_SOURCE), DEBUG_LOG_CLASS, text));
  }

  fn handle_register(&self, context: &mut ActorContext<'_>, register: &Register) -> Result<(), ActorError> {
    let actor = register.actor();
    if self.debug {
      let text = format!("watching {actor} in order to unsubscribe from EventStream when it terminates");
      self.publish_debug(&text);
    }
    context.watch(actor)?;
    Ok(())
  }

  fn handle_unregister(&self, context: &mut ActorContext<'_>, unregister: &UnregisterIfNoMoreSubscribedChannels) {
    let actor = unregister.actor();
    if self.bus.upgrade().is_some_and(|bus| bus.has_subscriptions(actor)) {
      return;
    }
    if self.debug {
      let text = format!("unwatching {actor}, since has no subscriptions");
      self.publish_debug(&text);
    }
    context.unwatch(actor);
  }

  fn handle_terminated(&self, context: &mut ActorContext<'_>, terminated: &Terminated) {
    let target = terminated.target().clone();
    if self.debug {
      let text = format!("unsubscribe {target} from {LOG_SOURCE}, because it was terminated");
      self.publish_debug(&text);
    }
    let Some(bus) = self.bus.upgrade() else {
      return;
    };
    bus.unsubscribe_all(&target);
    // Mirrors `EventStream.unsubscribe(subscriber)` (`EventStream.scala:84-90`):
    // send `UnregisterIfNoMoreSubscribedChannels` from no sender before
    // publishing the debug event so a failing debug recipient cannot prevent
    // the unwatch.
    let me = context.self_ref();
    me.tell(UnregisterIfNoMoreSubscribedChannels::new(target.clone()), me.no_sender());
    if self.debug {
      publish_unsubscribing_from_all_channels(&bus, &target);
    }
  }
}

impl Actor for EventStreamUnsubscriber {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(register) = message.downcast_ref::<Register>() {
      self.handle_register(context, register)?;
    } else if let Some(unregister) = message.downcast_ref::<UnregisterIfNoMoreSubscribedChannels>() {
      self.handle_unregister(context, unregister);
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.handle_terminated(context, terminated);
    } else {
      context.unhandled(message);
    }
    Ok(())
  }
}
